//! Watchers use gossip announcements to select and replace parents.
//!
//! One [`TreeNode`] task owns the watcher's tree state. It consumes decoded
//! control messages from the gossip pump. Disconnected watchers react to
//! announcements immediately. Every [`ANNOUNCE_INTERVAL`] a watcher
//! expires candidates, re-evaluates its parent, and announces itself. When
//! the upstream task ends, a watcher prefers its grandparent if known.
//! A pinned watcher always reconnects to the specified parent.

use std::collections::{HashMap, HashSet};
use std::future;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use iroh::{Endpoint, EndpointAddr, EndpointId};
use iroh_gossip::api::GossipSender;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time;
use tracing::{info, warn};

use indra_core::STREAM_ALPN;
use indra_core::control::{self, ControlMessage};
use indra_core::stream::Subscribe;
use indra_core::tree::{CandidateTable, ORPHAN_DEPTH};

use crate::data_plane::{Distributor, PreparedUpstream, Upstream, VideoProgress};
use crate::network::NetworkPaths;
use crate::web::LiveState;

/// How often nodes announce themselves and re-evaluate their parent.
pub const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(5);
/// Drop a candidate if it does not re-announce within this window.
pub(crate) const CANDIDATE_TTL: Duration = Duration::from_secs(15);
const MIN_RETRY: Duration = Duration::from_millis(150);
const MAX_RETRY: Duration = Duration::from_secs(2);
const OFFER_INTERVAL: Duration = Duration::from_secs(1);
const RECOVERY_CHECK: Duration = Duration::from_millis(200);
const BACKUP_AFTER: Duration = Duration::from_secs(2);
const DIAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Events delivered by the gossip pump to the watcher.
pub(crate) enum TreeEvent {
    Message(ControlMessage),
    NeighborUp,
}

/// Produces a different nonce for each control-plane heartbeat.
///
/// The boot-specific seed prevents a persistent endpoint from replaying the
/// same nonce sequence after a restart while peers may still have old gossip
/// message hashes cached.
#[derive(Debug)]
pub(crate) struct HeartbeatNonce {
    next: u64,
}

impl HeartbeatNonce {
    pub(crate) fn new(endpoint_id: &EndpointId) -> Self {
        let startup_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos() as u64);
        let mut endpoint_prefix = [0; 8];
        endpoint_prefix.copy_from_slice(&endpoint_id.as_bytes()[..8]);
        let endpoint_seed = u64::from_le_bytes(endpoint_prefix);
        let process_seed = u64::from(std::process::id()).rotate_left(32);
        Self::from_seed(startup_time ^ endpoint_seed ^ process_seed)
    }

    fn from_seed(seed: u64) -> Self {
        Self { next: seed }
    }

    pub(crate) fn take(&mut self) -> u64 {
        let nonce = self.next;
        self.next = self.next.wrapping_add(1);
        nonce
    }
}

/// Broadcast a control message on the gossip topic. Log failures.
pub async fn broadcast_control(sender: &GossipSender, message: &ControlMessage) {
    match control::encode(message) {
        Ok(bytes) => {
            if let Err(err) = sender.broadcast(Bytes::from(bytes)).await {
                warn!("gossip broadcast failed: {err}");
            }
        }
        Err(err) => warn!("failed to encode control message: {err}"),
    }
}

/// Depth is resolved only after rechecking a completed subscription.
struct Parent<S> {
    id: EndpointId,
    depth: Option<u32>,
    upstream: S,
}

struct Forwarding {
    task: JoinHandle<Result<()>>,
    progress: VideoProgress,
}

impl Drop for Forwarding {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Parent<Forwarding> {
    fn stalled(&self) -> bool {
        self.upstream.progress.stalled()
    }

    async fn ended(slot: &mut Option<Self>) -> Result<()> {
        let Some(parent) = slot else {
            return future::pending().await;
        };
        (&mut parent.upstream.task)
            .await
            .context("parent task failed")?
    }
}

impl Parent<PreparedUpstream> {
    /// All fallible work must finish before retiring the old publisher.
    async fn activate(self, previous: Option<Parent<Forwarding>>) -> Parent<Forwarding> {
        if let Some(mut old) = previous {
            old.upstream.task.abort();
            let _ = (&mut old.upstream.task).await;
        }
        let (task, progress) = self.upstream.start();
        Parent {
            id: self.id,
            depth: self.depth,
            upstream: Forwarding { task, progress },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SubscriptionKind {
    /// The original host ticket or an explicitly pinned parent.
    Ticket,
    /// A peer selected from the candidate table.
    Candidate,
    /// A replacement for a stalled parent. Require video before switching.
    Backup,
}

/// A dial may run alongside the current parent. Its result stays paired
/// with the original target even when another select branch wins.
struct Subscription<S> {
    id: EndpointId,
    kind: SubscriptionKind,
    state: S,
}

struct Dialing {
    started: time::Instant,
    attempt: JoinHandle<Result<Upstream>>,
}

impl Drop for Dialing {
    fn drop(&mut self) {
        self.attempt.abort();
    }
}

impl Subscription<Dialing> {
    fn dial(
        endpoint: Endpoint,
        root: EndpointId,
        target: EndpointAddr,
        kind: SubscriptionKind,
    ) -> Self {
        let id = target.id;
        let started = time::Instant::now();
        let attempt = tokio::spawn(async move {
            let conn = time::timeout(DIAL_TIMEOUT, endpoint.connect(target, STREAM_ALPN))
                .await
                .context("parent dial timed out")??;
            let mut upstream = Upstream::subscribe(conn, Subscribe { root, epoch: 0 }).await?;
            if kind == SubscriptionKind::Backup {
                time::timeout(DIAL_TIMEOUT, upstream.confirm_video())
                    .await
                    .context("backup sent no video")??;
            }
            Ok(upstream)
        });
        Self {
            id,
            kind,
            state: Dialing { started, attempt },
        }
    }

    async fn complete(slot: &mut Option<Self>) -> Subscription<Result<Upstream>> {
        let Some(pending) = slot else {
            return future::pending().await;
        };
        // Leave the handle in the slot until the await completes. A cancelled
        // wait must neither detach the task nor lose the pending subscription.
        let result = (&mut pending.state.attempt)
            .await
            .context("parent task failed")
            .flatten();
        let completed = Subscription {
            id: pending.id,
            kind: pending.kind,
            state: result,
        };
        *slot = None;
        completed
    }
}

/// The watcher's tree state machine.
pub struct TreeNode {
    endpoint: Endpoint,
    sender: GossipSender,
    distributor: Arc<Distributor>,
    table: CandidateTable,
    paths: NetworkPaths,
    self_id: EndpointId,
    root: EndpointId,
    /// Fixed parent from `--parent-ticket`.
    pinned: Option<EndpointAddr>,
    /// Host address from the ticket.
    initial_addr: EndpointAddr,
    parent: Option<Parent<Forwarding>>,
    pending: Option<Subscription<Dialing>>,
    /// Back off ticket retries without delaying newly discovered alternatives.
    retry_at: time::Instant,
    retry_delay: Duration,
    cooldown: HashMap<EndpointId, time::Instant>,
    last_request: Option<time::Instant>,
    last_offer: Option<time::Instant>,
    /// Local playback state initialized by the subscription handshake.
    live: Option<Arc<LiveState>>,
    heartbeat_nonce: HeartbeatNonce,
}

impl TreeNode {
    /// Creates a disconnected watcher. A pinned parent disables automatic selection.
    pub fn new(
        endpoint: Endpoint,
        sender: GossipSender,
        distributor: Arc<Distributor>,
        root: EndpointId,
        initial_addr: EndpointAddr,
        pinned: Option<EndpointAddr>,
        live: impl Into<Option<Arc<LiveState>>>,
    ) -> Self {
        let self_id = endpoint.id();
        let heartbeat_nonce = HeartbeatNonce::new(&self_id);
        Self {
            endpoint,
            sender,
            distributor,
            table: CandidateTable::default(),
            paths: NetworkPaths::default(),
            self_id,
            root,
            pinned,
            initial_addr,
            parent: None,
            pending: None,
            retry_at: time::Instant::now(),
            retry_delay: MIN_RETRY,
            cooldown: HashMap::new(),
            last_request: None,
            last_offer: None,
            live: live.into(),
            heartbeat_nonce,
        }
    }

    /// Uses the endpoint's observed paths to rank parent candidates.
    #[must_use]
    pub fn with_paths(mut self, paths: NetworkPaths) -> Self {
        self.paths = paths;
        self
    }

    /// Maintains the upstream subscription until the gossip event channel closes.
    pub async fn run(mut self, mut events: mpsc::Receiver<TreeEvent>) {
        self.connect_initial();
        let mut tick = time::interval(ANNOUNCE_INTERVAL);
        let mut recovery = time::interval(RECOVERY_CHECK);
        recovery.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                maybe_msg = events.recv() => {
                    match maybe_msg {
                        Some(TreeEvent::Message(msg)) => self.handle_control(msg).await,
                        Some(TreeEvent::NeighborUp) => self.on_neighbor_up().await,
                        None => break,
                    }
                }
                _ = tick.tick() => self.on_tick().await,
                _ = recovery.tick(), if self.pinned.is_none() => self.check_recovery(),
                _ = time::sleep_until(self.retry_at), if self.disconnected() => self.retry(),
                completed = Subscription::complete(&mut self.pending) => {
                    self.finish_subscription(completed).await;
                }
                result = Parent::ended(&mut self.parent) => {
                    if let Err(err) = result {
                        warn!("upstream ended with error: {err:#}");
                    }
                    self.on_upstream_ended().await;
                }
            }
        }
    }

    fn disconnected(&self) -> bool {
        self.parent.is_none() && self.pending.is_none()
    }

    fn retry(&mut self) {
        self.try_alternative();
        if self.pending.is_none() {
            // The root can restart before gossip has discovered it again.
            self.connect_initial();
        }
    }

    fn try_alternative(&mut self) {
        if self.pinned.is_none() {
            self.try_select_and_connect(ORPHAN_DEPTH, None);
        }
    }

    fn defer_retry(&mut self, id: EndpointId) {
        self.retry_at = time::Instant::now() + self.retry_delay;
        self.retry_delay = (self.retry_delay * 2).min(MAX_RETRY);
        self.cooldown.insert(id, self.retry_at);
    }

    fn connect_initial(&mut self) {
        let target = self.pinned.as_ref().unwrap_or(&self.initial_addr).clone();
        self.start_subscription(target, SubscriptionKind::Ticket);
    }

    fn start_subscription(&mut self, target: EndpointAddr, kind: SubscriptionKind) {
        debug_assert!(self.pending.is_none());
        self.pending = Some(Subscription::dial(
            self.endpoint.clone(),
            self.root,
            target,
            kind,
        ));
    }

    fn check_recovery(&mut self) {
        if let Some(pending) = &self.pending {
            if pending.kind == SubscriptionKind::Backup
                && self.parent.as_ref().is_some_and(|p| !p.stalled())
            {
                // The original path resumed. Release the backup's slot now.
                self.pending = None;
                return;
            }
            // A dead dial or stalled handshake must not monopolize a join.
            // Keep waiting if no other eligible peer is known.
            if self.parent.is_none()
                && pending.state.started.elapsed() >= BACKUP_AFTER
                && !pending.state.attempt.is_finished()
                && let Some(id) = self.select_candidate(ORPHAN_DEPTH, None)
                && let Some(old_id) = self.pending.take().map(|pending| pending.id)
            {
                self.defer_retry(old_id);
                self.start_subscription(id.into(), SubscriptionKind::Candidate);
            }
        } else if let Some(parent) = &self.parent
            && parent.stalled()
        {
            // A sibling with a working path is also a viable replacement.
            // Keep receiving on the old path throughout the probe.
            self.try_select_and_connect(
                parent.depth.unwrap_or(ORPHAN_DEPTH).saturating_add(1),
                None,
            );
        }
    }

    fn on_rejected(&mut self, id: EndpointId, err: anyhow::Error) {
        warn!(parent = %id, "parent subscription failed: {err:#}");
        self.table.remove(&id);
    }

    async fn finish_subscription(&mut self, completed: Subscription<Result<Upstream>>) {
        let id = completed.id;
        self.install_subscription(completed).await;
        // Includes cases where the route became invalid during the handshake.
        if self.disconnected() {
            self.defer_retry(id);
            self.try_alternative();
        }
    }

    /// Returns our new depth if the peer is still eligible after the handshake.
    /// The candidate already counts our reservation in its capacity.
    fn depth_via_candidate(&self, id: EndpointId, kind: SubscriptionKind) -> Option<u32> {
        let candidate = self.table.get(&id)?;
        let depth = candidate.depth.checked_add(1)?;
        let keep_parent = self.parent.as_ref().is_some_and(|parent| {
            if kind == SubscriptionKind::Backup {
                !parent.stalled() || parent.depth.is_some_and(|d| candidate.depth > d)
            } else {
                parent.depth.is_some_and(|current| {
                    !self.paths.snapshot().prefers(parent.id, current, candidate)
                })
            }
        });
        if keep_parent
            || self.distributor.child_ids().contains(&id)
            || self.table.creates_cycle(candidate, &self.self_id)
        {
            return None;
        }
        Some(depth)
    }

    async fn install_subscription(&mut self, completed: Subscription<Result<Upstream>>) {
        let Subscription { id, kind, state } = completed;
        let upstream = match state {
            Ok(upstream) => upstream,
            Err(err) => return self.on_rejected(id, err),
        };
        let depth = match kind {
            // A pinned parent's depth may be unknown until its first announcement.
            SubscriptionKind::Ticket if self.pinned.is_some() => {
                self.table.get(&id).and_then(|c| c.depth.checked_add(1))
            }
            SubscriptionKind::Ticket => Some(1),
            SubscriptionKind::Candidate | SubscriptionKind::Backup => {
                let Some(depth) = self.depth_via_candidate(id, kind) else {
                    return;
                };
                Some(depth)
            }
        };
        let upstream = match upstream.prepare(Arc::clone(&self.distributor), self.live.as_deref()) {
            Ok(prepared) => prepared,
            Err(err) => return self.on_rejected(id, err),
        };
        let ready = Parent {
            id,
            depth,
            upstream,
        };
        self.parent = Some(ready.activate(self.parent.take()).await);
        self.retry_delay = MIN_RETRY;
        if kind == SubscriptionKind::Ticket {
            info!(parent = %id, pinned = self.pinned.is_some(), "connected to initial parent");
        } else {
            info!(parent = %id, ?depth, "re-parented");
        }
        self.announce_now().await;
    }

    async fn on_upstream_ended(&mut self) {
        let Some(parent) = self.parent.take() else {
            return;
        };
        let lost = parent.id;
        self.defer_retry(lost);
        info!(%lost, "parent lost");
        let grandparent = self.table.get(&lost).and_then(|c| c.parent);
        self.broadcast(&ControlMessage::ParentDown {
            endpoint_id: self.self_id,
            parent: lost,
        })
        .await;
        self.announce_now().await;
        if self.pinned.is_none() && self.pending.is_none() {
            // Skip candidates at or below our last known depth.
            self.try_select_and_connect(parent.depth.unwrap_or(ORPHAN_DEPTH), grandparent);
        }
    }

    /// Periodic maintenance: expire stale candidates, re-evaluate the parent,
    /// announce ourselves.
    async fn on_tick(&mut self) {
        for id in self.table.expire(CANDIDATE_TTL, Instant::now()) {
            info!(%id, "candidate expired");
        }

        // If the root is missing from the table, make gossip re-dial it.
        // The root can restart and re-join the swarm with no bootstrap peers;
        // then its announces do not reach us.
        if self.table.get(&self.root).is_none()
            && let Err(err) = self.sender.join_peers(vec![self.root]).await
        {
            warn!("gossip join_peers failed: {err}");
        }

        if self.pending.is_none()
            && self.pinned.is_none()
            && let Some(depth) = self.parent.as_ref().and_then(|p| p.depth)
            && depth >= 2
        {
            // Switch only if the new parent is strictly closer to the root.
            self.try_select_and_connect(depth - 1, None);
        }
        self.announce_now().await;
    }

    fn select_candidate(
        &mut self,
        max_depth: u32,
        preferred: Option<EndpointId>,
    ) -> Option<EndpointId> {
        let mut exclude: HashSet<EndpointId> = self.distributor.child_ids().into_iter().collect();
        let now = time::Instant::now();
        self.cooldown.retain(|_, until| *until > now);
        exclude.extend(self.cooldown.keys().copied());
        exclude.extend(self.parent.as_ref().map(|p| p.id));
        exclude.extend(self.pending.as_ref().map(|p| p.id));
        let paths = self.paths.snapshot();
        let id = self.table.select_parent_with_paths(
            &self.self_id,
            max_depth,
            &exclude,
            preferred.as_ref(),
            &paths,
        )?;
        if let Some(parent) = &self.parent
            && !parent.stalled()
            && let Some(depth) = parent.depth
            && !paths.prefers(parent.id, depth, self.table.get(&id)?)
        {
            return None;
        }
        Some(id)
    }

    fn try_select_and_connect(&mut self, max_depth: u32, preferred: Option<EndpointId>) {
        if let Some(id) = self.select_candidate(max_depth, preferred) {
            info!(parent = %id, "selected parent candidate");
            let kind = if self.parent.as_ref().is_some_and(Parent::stalled) {
                SubscriptionKind::Backup
            } else {
                SubscriptionKind::Candidate
            };
            self.start_subscription(id.into(), kind);
        }
    }

    async fn handle_control(&mut self, msg: ControlMessage) {
        match msg {
            ControlMessage::Announce {
                endpoint_id,
                capacity,
                depth,
                parent,
                ..
            } => {
                if endpoint_id == self.self_id {
                    return;
                }
                let new_orphan = depth == ORPHAN_DEPTH
                    && self
                        .table
                        .get(&endpoint_id)
                        .is_none_or(|c| c.depth != ORPHAN_DEPTH);
                self.table
                    .upsert(endpoint_id, capacity, depth, parent, Instant::now());
                // Track the parent's depth so ours stays correct as the tree
                // re-forms above us.
                if let Some(parent) = &mut self.parent
                    && parent.id == endpoint_id
                    && depth < ORPHAN_DEPTH
                {
                    let new_depth = depth + 1;
                    if parent.depth != Some(new_depth) {
                        info!(
                            parent = %endpoint_id,
                            old = ?parent.depth,
                            new = new_depth,
                            "depth updated from parent announce"
                        );
                        parent.depth = Some(new_depth);
                    }
                }
                if depth < ORPHAN_DEPTH && capacity > 0 && self.disconnected() {
                    self.try_alternative();
                } else if new_orphan
                    && self.available_slots() > 0
                    && self
                        .last_offer
                        .is_none_or(|t| t.elapsed() >= OFFER_INTERVAL)
                {
                    // A joining peer may not be our direct gossip neighbor.
                    // Only connected peers reply, so offers never trigger offers.
                    self.last_offer = Some(time::Instant::now());
                    self.announce_now().await;
                }
            }
            ControlMessage::ParentDown {
                endpoint_id,
                parent,
            } => {
                info!(%endpoint_id, %parent, "peer reports parent down");
                self.table.remove(&parent);
            }
        }
    }

    fn available_slots(&self) -> u32 {
        // Do not direct new viewers to a peer that is waiting for media.
        match &self.parent {
            Some(parent)
                if parent.depth.is_some_and(|depth| depth < ORPHAN_DEPTH) && !parent.stalled() =>
            {
                self.distributor.available()
            }
            _ => 0,
        }
    }

    async fn on_neighbor_up(&mut self) {
        if self.parent.is_none()
            && self.pinned.is_none()
            && self
                .last_request
                .is_none_or(|t| t.elapsed() >= OFFER_INTERVAL)
        {
            // The initial heartbeat may predate the first gossip connection.
            self.last_request = Some(time::Instant::now());
            self.announce_now().await;
        } else if self.available_slots() > 0
            && let Ok(message) = control::encode(&self.announcement())
            && let Err(err) = self.sender.broadcast_neighbors(message.into()).await
        {
            warn!("neighbor announcement failed: {err}");
        }
    }

    /// Only advertise the active parent. Parentless nodes announce
    /// [`ORPHAN_DEPTH`] so nobody selects them.
    fn announcement(&mut self) -> ControlMessage {
        let depth = self
            .parent
            .as_ref()
            .and_then(|p| p.depth)
            .unwrap_or(ORPHAN_DEPTH);
        let heartbeat_nonce = self.heartbeat_nonce.take();
        ControlMessage::Announce {
            endpoint_id: self.self_id,
            capacity: self.available_slots(),
            depth,
            parent: self.parent.as_ref().map(|p| p.id),
            heartbeat_nonce,
        }
    }

    async fn announce_now(&mut self) {
        let message = self.announcement();
        self.broadcast(&message).await;
    }

    async fn broadcast(&self, message: &ControlMessage) {
        broadcast_control(&self.sender, message).await;
    }
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;
    use iroh::address_lookup::memory::MemoryLookup;
    use iroh::endpoint::{Connection, SendStream};
    use iroh_gossip::net::Gossip;
    use iroh_gossip::proto::TopicId;

    use indra_core::stream::{Frame, SUBSCRIBE_LEN, Stream, StreamSession};

    use super::*;
    use crate::data_plane;
    use crate::source;

    async fn accept_subscription(server: &Endpoint, root: EndpointId) -> Result<Connection> {
        let conn = server.accept().await.context("endpoint closed")?.await?;
        let mut request = conn.accept_uni().await?;
        let mut buf = [0; SUBSCRIBE_LEN];
        request.read_exact(&mut buf).await?;
        assert_eq!(Subscribe::decode(&buf)?.root, root);
        Ok(conn)
    }

    async fn respond(conn: &Connection, root: EndpointId) -> Result<SendStream> {
        let session = StreamSession {
            root,
            epoch: 42,
            header: None,
        }
        .encode()?;
        let mut send = conn.open_uni().await?;
        send.write_all(&(session.len() as u32).to_be_bytes())
            .await?;
        send.write_all(&session).await?;
        Ok(send)
    }

    async fn complete(node: &mut TreeNode) {
        let completed = Subscription::complete(&mut node.pending).await;
        node.finish_subscription(completed).await;
    }

    fn assert_parent(node: &mut TreeNode, expected: Option<EndpointId>, hops: u32) {
        std::assert_matches!(
            node.announcement(),
            ControlMessage::Announce {parent, depth, ..} if parent == expected && depth == hops
        );
    }

    async fn disconnected_node(root: EndpointId) -> Result<TreeNode> {
        let watcher = data_plane::test_endpoint().await?;
        let gossip = Gossip::builder().spawn(watcher.clone());
        let topic = TopicId::from_bytes(control::control_topic(&root));
        let (sender, _receiver) = gossip.subscribe(topic, vec![]).await?.split();
        Ok(TreeNode::new(
            watcher,
            sender,
            Arc::new(Distributor::new(root, 1)),
            root,
            root.into(),
            None,
            None,
        ))
    }

    fn announce(id: EndpointId, root: EndpointId, capacity: u32) -> ControlMessage {
        ControlMessage::Announce {
            endpoint_id: id,
            capacity,
            depth: 1,
            parent: Some(root),
            heartbeat_nonce: 1,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_wait_preserves_the_pending_subscription() {
        let id = SecretKey::generate().public();
        let mut pending = Some(Subscription {
            id,
            kind: SubscriptionKind::Backup,
            state: Dialing {
                started: time::Instant::now(),
                attempt: tokio::spawn(future::pending()),
            },
        });
        assert!(
            time::timeout(MIN_RETRY, Subscription::complete(&mut pending))
                .await
                .is_err()
        );
        pending.as_ref().unwrap().state.attempt.abort();
        let completed = Subscription::complete(&mut pending).await;
        assert!(pending.is_none());
        assert_eq!(completed.id, id);
        assert_eq!(completed.kind, SubscriptionKind::Backup);
        assert!(completed.state.is_err());
    }

    #[tokio::test]
    async fn announcements_and_rejections_drive_selection_without_a_tick() -> Result<()> {
        let root = SecretKey::generate().public();
        let first = SecretKey::generate().public();
        let second = SecretKey::generate().public();
        let mut node = disconnected_node(root).await?;
        node.handle_control(announce(first, root, 0)).await;
        assert!(node.disconnected());
        node.handle_control(announce(first, root, 1)).await;
        node.handle_control(announce(second, root, 2)).await;
        assert_eq!(node.pending.as_ref().unwrap().id, first);
        node.pending.as_ref().unwrap().state.attempt.abort();
        complete(&mut node).await;
        assert_eq!(node.pending.as_ref().unwrap().id, second);
        node.pending.as_ref().unwrap().state.attempt.abort();
        complete(&mut node).await;
        assert!(node.disconnected());

        // A stale advertisement cannot cancel a failed peer's cooldown.
        node.handle_control(announce(first, root, 1)).await;
        assert!(node.disconnected());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn pinned_retries_back_off_and_ignore_alternatives() -> Result<()> {
        let root = SecretKey::generate().public();
        let pinned = SecretKey::generate().public();
        let mut node = disconnected_node(root).await?;
        node.pinned = Some(pinned.into());
        node.handle_control(announce(SecretKey::generate().public(), root, 1))
            .await;
        assert!(node.disconnected());
        let mut expected = MIN_RETRY;
        for _ in 0..6 {
            node.retry();
            assert_eq!(node.pending.as_ref().unwrap().id, pinned);
            node.pending.as_ref().unwrap().state.attempt.abort();
            complete(&mut node).await;
            assert!(node.disconnected());
            assert_eq!(node.retry_at - time::Instant::now(), expected);
            time::advance(expected).await;
            expected = (expected * 2).min(MAX_RETRY);
        }
        Ok(())
    }

    #[tokio::test]
    async fn stalled_join_rotates_only_when_an_alternative_exists() -> Result<()> {
        let root = SecretKey::generate().public();
        let mut node = disconnected_node(root).await?;
        node.pending = Some(Subscription {
            id: root,
            kind: SubscriptionKind::Ticket,
            state: Dialing {
                started: time::Instant::now() - BACKUP_AFTER,
                attempt: tokio::spawn(future::pending()),
            },
        });
        node.check_recovery();
        assert_eq!(node.pending.as_ref().unwrap().id, root);
        let backup = SecretKey::generate().public();
        node.handle_control(announce(backup, root, 1)).await;
        node.check_recovery();
        assert_eq!(node.pending.as_ref().unwrap().id, backup);
        assert!(node.cooldown.contains_key(&root));
        Ok(())
    }

    #[tokio::test]
    async fn stalled_parent_switch_waits_for_a_video_frame_and_preserves_it() -> Result<()> {
        time::timeout(Duration::from_secs(8), async {
            let host = data_plane::test_endpoint().await?;
            let backup = data_plane::test_endpoint().await?;
            let root = host.id();
            let mut node = disconnected_node(root).await?;
            let lookup = MemoryLookup::new();
            lookup.add_endpoint_info(backup.addr());
            node.endpoint.address_lookup()?.add(lookup);
            let mut frames = node.distributor.subscribe();
            node.start_subscription(host.addr(), SubscriptionKind::Ticket);
            let original = accept_subscription(&host, root).await?;
            let mut original_media = respond(&original, root).await?;
            complete(&mut node).await;
            node.handle_control(announce(backup.id(), root, 1)).await;
            node.check_recovery();
            assert!(node.pending.is_none());

            time::pause();
            time::advance(Duration::from_secs(3)).await;
            time::resume();
            node.check_recovery();
            assert_eq!(
                node.pending.as_ref().unwrap().kind,
                SubscriptionKind::Backup
            );
            let replacement = accept_subscription(&backup, root).await?;
            let _silent = respond(&replacement, root).await?;
            let resumed = Frame {
                seq: 0,
                timestamp_ms: 0,
                stream: Stream::Video,
                payload: source::synthetic_payload(0, 8),
            };
            original_media.write_all(&resumed.encode()).await?;
            assert_eq!(frames.recv().await?, (42, resumed.encode()));
            node.check_recovery();
            assert!(node.pending.is_none());
            assert_parent(&mut node, Some(root), 1);
            replacement.closed().await;

            time::pause();
            time::advance(Duration::from_secs(3)).await;
            time::resume();
            node.check_recovery();
            let replacement = accept_subscription(&backup, root).await?;
            let mut media = respond(&replacement, root).await?;
            let mut frame = Frame {
                seq: 1,
                timestamp_ms: 100,
                stream: Stream::Audio,
                payload: source::synthetic_payload(1, 8),
            };
            media.write_all(&frame.encode()).await?;
            assert!(
                time::timeout(Duration::from_millis(30), complete(&mut node))
                    .await
                    .is_err()
            );
            assert_parent(&mut node, Some(root), 1);
            frame.stream = Stream::Video;
            media.write_all(&frame.encode()).await?;
            complete(&mut node).await;
            assert_parent(&mut node, Some(backup.id()), 2);
            assert_eq!(frames.recv().await?, (42, frame.encode()));
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn switch_keeps_forwarding_until_a_replacement_is_accepted() -> Result<()> {
        time::timeout(Duration::from_secs(10), async {
            let watcher = data_plane::test_endpoint().await?;
            let old = data_plane::test_endpoint().await?;
            let rejected = data_plane::test_endpoint().await?;
            let host = data_plane::test_endpoint().await?;
            let root = host.id();
            let gossip = Gossip::builder().spawn(watcher.clone());
            let topic = TopicId::from_bytes(control::control_topic(&root));
            let (sender, _receiver) = gossip.subscribe(topic, vec![]).await?.split();
            let distributor = Arc::new(Distributor::new(root, 1));
            let mut frames = distributor.subscribe();
            let mut node = TreeNode::new(
                watcher,
                sender,
                distributor,
                root,
                host.addr(),
                None,
                LiveState::new(),
            );

            node.table.upsert(old.id(), 1, 2, None, Instant::now());
            node.start_subscription(old.addr(), SubscriptionKind::Candidate);
            let original = accept_subscription(&old, root).await?;
            assert_parent(&mut node, None, ORPHAN_DEPTH);
            let mut original_stream = respond(&original, root).await?;
            complete(&mut node).await;
            assert_parent(&mut node, Some(old.id()), 3);

            node.table
                .upsert(rejected.id(), 1, 1, Some(root), Instant::now());
            node.start_subscription(rejected.addr(), SubscriptionKind::Candidate);
            let bad = accept_subscription(&rejected, root).await?;
            let frame = |seq| {
                Frame {
                    seq,
                    timestamp_ms: seq * 100,
                    stream: Stream::Video,
                    payload: source::synthetic_payload(seq, 8),
                }
                .encode()
            };
            original_stream.write_all(&frame(0)).await?;
            assert_eq!(frames.recv().await?, (42, frame(0)));
            assert_parent(&mut node, Some(old.id()), 3);
            // The dial succeeded but the candidate returned the wrong root.
            let _response = respond(&bad, rejected.id()).await?;
            complete(&mut node).await;
            assert!(node.table.get(&rejected.id()).is_none());
            assert_parent(&mut node, Some(old.id()), 3);
            original_stream.write_all(&frame(1)).await?;
            assert_eq!(frames.recv().await?, (42, frame(1)));

            // A candidate that became our descendant during the handshake
            // must be discarded even if its subscription is valid.
            let stale = data_plane::test_endpoint().await?;
            node.table
                .upsert(stale.id(), 1, 1, Some(root), Instant::now());
            node.start_subscription(stale.addr(), SubscriptionKind::Candidate);
            let descendant = accept_subscription(&stale, root).await?;
            node.table
                .upsert(stale.id(), 1, 1, Some(node.self_id), Instant::now());
            let _obsolete = respond(&descendant, root).await?;
            complete(&mut node).await;
            assert_parent(&mut node, Some(old.id()), 3);

            node.table.upsert(root, 1, 0, None, Instant::now());
            node.start_subscription(host.addr(), SubscriptionKind::Candidate);
            let replacement = accept_subscription(&host, root).await?;
            let mut replacement_stream = respond(&replacement, root).await?;
            complete(&mut node).await;
            assert_parent(&mut node, Some(root), 1);
            replacement_stream.write_all(&frame(2)).await?;
            assert_eq!(frames.recv().await?, (42, frame(2)));
            original.closed().await;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[test]
    fn heartbeat_nonce_changes_on_each_take() {
        let mut nonces = HeartbeatNonce::from_seed(41);

        assert_ne!(nonces.take(), nonces.take());
    }
}
