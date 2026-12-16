//! Tree membership for watchers: periodic `Announce`s, parent selection
//! from gossip-learned candidates, and healing on parent loss.
//!
//! One [`TreeNode`] task owns the watcher's tree state. It consumes decoded
//! control messages from the gossip pump. Every [`ANNOUNCE_INTERVAL`] it
//! expires candidates, re-evaluates its parent, and announces itself. When
//! the upstream task ends (parent loss), it selects a new parent and
//! prefers the grandparent if known.

use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use bytes::Bytes;
use indra_core::{
    STREAM_ALPN,
    control::{self, ControlMessage},
    stream::Subscribe,
    tree::{CandidateTable, ORPHAN_DEPTH},
};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use iroh_gossip::api::GossipSender;
use tokio::{sync::mpsc, task::JoinHandle};
use tracing::{info, warn};

use crate::{
    data_plane::{Distributor, Upstream},
    web::LiveState,
};

/// How often nodes announce themselves and re-evaluate their parent.
pub const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(5);
/// Drop a candidate if it does not re-announce within this window.
pub(crate) const CANDIDATE_TTL: Duration = Duration::from_secs(15);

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

/// Only a subscribed parent contributes to announcements and topology.
struct Parent {
    id: EndpointId,
    depth: Option<u32>,
    upstream: JoinHandle<Result<()>>,
}

/// A dial and subscription may run alongside an existing parent.
struct PendingParent {
    id: EndpointId,
    initial: bool,
    attempt: JoinHandle<Result<Upstream>>,
}

// Await handles by reference so another select branch cannot cancel the task.
async fn wait_for_task<T>(task: Option<&mut JoinHandle<T>>) -> Result<T> {
    match task {
        Some(handle) => handle.await.context("parent task failed"),
        None => std::future::pending().await,
    }
}

/// The watcher's tree state machine.
pub struct TreeNode {
    endpoint: Endpoint,
    sender: GossipSender,
    distributor: Arc<Distributor>,
    table: CandidateTable,
    self_id: EndpointId,
    root: EndpointId,
    /// Pinned parent from `--parent-ticket`. Disables selection and healing.
    /// Always reconnect to this address.
    pinned: Option<EndpointAddr>,
    /// Initial connect target when not pinned: the host ticket.
    initial_addr: EndpointAddr,
    parent: Option<Parent>,
    pending: Option<PendingParent>,
    /// Local playback state initialized by the subscription handshake.
    live: Arc<LiveState>,
    heartbeat_nonce: HeartbeatNonce,
}

impl Drop for TreeNode {
    fn drop(&mut self) {
        if let Some(pending) = &self.pending {
            pending.attempt.abort();
        }
        if let Some(parent) = &self.parent {
            parent.upstream.abort();
        }
    }
}

impl TreeNode {
    pub fn new(
        endpoint: Endpoint,
        sender: GossipSender,
        distributor: Arc<Distributor>,
        root: EndpointId,
        initial_addr: EndpointAddr,
        pinned: Option<EndpointAddr>,
        live: Arc<LiveState>,
    ) -> Self {
        let self_id = endpoint.id();
        let heartbeat_nonce = HeartbeatNonce::new(&self_id);
        Self {
            endpoint,
            sender,
            distributor,
            table: CandidateTable::default(),
            self_id,
            root,
            pinned,
            initial_addr,
            parent: None,
            pending: None,
            live,
            heartbeat_nonce,
        }
    }

    pub async fn run(mut self, mut events: mpsc::Receiver<ControlMessage>) {
        self.connect_initial();
        let mut tick = tokio::time::interval(ANNOUNCE_INTERVAL);
        loop {
            tokio::select! {
                maybe_msg = events.recv() => {
                    match maybe_msg {
                        Some(msg) => self.handle_control(msg),
                        None => break,
                    }
                }
                _ = tick.tick() => self.on_tick().await,
                result = wait_for_task(self.pending.as_mut().map(|p| &mut p.attempt)) => {
                    self.finish_subscription(result.flatten()).await;
                }
                result = wait_for_task(self.parent.as_mut().map(|p| &mut p.upstream)) => {
                    if let Err(err) = result.flatten() {
                        warn!("upstream ended with error: {err:#}");
                    }
                    self.on_upstream_ended().await;
                }
            }
        }
    }

    fn connect_initial(&mut self) {
        let target = self.pinned.as_ref().unwrap_or(&self.initial_addr).clone();
        self.start_subscription(target, true);
    }

    fn start_subscription(&mut self, target: EndpointAddr, initial: bool) {
        debug_assert!(self.pending.is_none());
        let endpoint = self.endpoint.clone();
        let subscribe = Subscribe {
            root: self.root,
            epoch: 0,
        };
        self.pending = Some(PendingParent {
            id: target.id,
            initial,
            attempt: tokio::spawn(async move {
                let conn = endpoint.connect(target, STREAM_ALPN).await?;
                Upstream::subscribe(conn, subscribe).await
            }),
        });
    }

    fn on_rejected(&mut self, id: EndpointId, err: anyhow::Error) {
        warn!(parent = %id, "parent subscription failed: {err:#}");
        self.table.remove(&id);
    }

    async fn finish_subscription(&mut self, result: Result<Upstream>) {
        let pending = self.pending.take().expect("a subscription just completed");
        let id = pending.id;
        let upstream = match result {
            Ok(upstream) => upstream,
            Err(err) => return self.on_rejected(id, err),
        };
        let depth = if pending.initial {
            // A pinned parent's depth may be unknown until its first announcement.
            if self.pinned.is_some() {
                self.table.get(&id).and_then(|c| c.depth.checked_add(1))
            } else {
                Some(1)
            }
        } else {
            // During a handshake, gossip may change our ancestry or the
            // preferred route. Capacity already includes our reservation.
            let Some(candidate) = self.table.get(&id) else {
                return;
            };
            let Some(depth) = candidate.depth.checked_add(1) else {
                return;
            };
            if self
                .parent
                .as_ref()
                .and_then(|p| p.depth)
                .is_some_and(|current| depth >= current)
                || self.distributor.child_ids().contains(&id)
                || self.table.creates_cycle(candidate, &self.self_id)
            {
                return;
            }
            Some(depth)
        };
        if let Err(err) = upstream.install_playback(&self.live) {
            self.on_rejected(id, err);
            return;
        }

        // All fallible setup is complete. Stop the previous publisher before
        // making the new session visible to the distributor.
        if let Some(old) = self.parent.take() {
            old.upstream.abort();
            let _ = old.upstream.await;
        }
        self.parent = Some(Parent {
            id,
            depth,
            upstream: upstream.start(self.distributor.clone()),
        });
        if pending.initial {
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

        if self.pending.is_none() {
            if let Some(parent) = &self.parent {
                if self.pinned.is_none()
                    && let Some(depth) = parent.depth
                    && depth >= 2
                {
                    // Switch only if the new parent is strictly closer to the root.
                    self.try_select_and_connect(depth - 1, None);
                }
            } else if self.pinned.is_some() {
                self.connect_initial();
            } else {
                self.try_select_and_connect(ORPHAN_DEPTH, None);
            }
        }
        self.announce_now().await;
    }

    fn try_select_and_connect(&mut self, max_depth: u32, preferred: Option<EndpointId>) {
        let mut exclude: HashSet<EndpointId> = self.distributor.child_ids().into_iter().collect();
        exclude.extend(self.parent.as_ref().map(|p| p.id));
        if let Some(id) =
            self.table
                .select_parent(&self.self_id, max_depth, &exclude, preferred.as_ref())
        {
            info!(parent = %id, "selected parent candidate");
            self.start_subscription(id.into(), false);
        }
    }

    fn handle_control(&mut self, msg: ControlMessage) {
        match msg {
            ControlMessage::Announce {
                endpoint_id,
                capacity,
                depth,
                parent,
                heartbeat_nonce: _,
            } => {
                if endpoint_id == self.self_id {
                    return;
                }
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
                        info!(parent = %endpoint_id, old = ?parent.depth, new = new_depth, "depth updated from parent announce");
                        parent.depth = Some(new_depth);
                    }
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
            capacity: self.distributor.available(),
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
    use super::*;
    use crate::data_plane::test_endpoint;
    use indra_core::stream::{Frame, SUBSCRIBE_LEN, Stream, StreamSession};
    use iroh::endpoint::{Connection, SendStream};
    use iroh_gossip::{net::Gossip, proto::TopicId};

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
        let result = wait_for_task(node.pending.as_mut().map(|p| &mut p.attempt)).await;
        node.finish_subscription(result.flatten()).await;
    }

    fn assert_parent(node: &mut TreeNode, expected: Option<EndpointId>, hops: u32) {
        assert!(
            matches!(node.announcement(), ControlMessage::Announce {parent, depth, ..}
            if parent == expected && depth == hops)
        );
    }

    #[tokio::test]
    async fn switch_keeps_forwarding_until_a_replacement_is_accepted() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let watcher = test_endpoint().await?;
            let old = test_endpoint().await?;
            let rejected = test_endpoint().await?;
            let host = test_endpoint().await?;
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
            node.start_subscription(old.addr(), false);
            let original = accept_subscription(&old, root).await?;
            assert_parent(&mut node, None, ORPHAN_DEPTH);
            let mut original_stream = respond(&original, root).await?;
            complete(&mut node).await;
            assert_parent(&mut node, Some(old.id()), 3);

            node.table
                .upsert(rejected.id(), 1, 1, Some(root), Instant::now());
            node.start_subscription(rejected.addr(), false);
            let bad = accept_subscription(&rejected, root).await?;
            let frame = |seq| {
                Frame {
                    seq,
                    timestamp_ms: seq * 100,
                    stream: Stream::Video,
                    payload: crate::source::synthetic_payload(seq, 8),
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
            let stale = test_endpoint().await?;
            node.table
                .upsert(stale.id(), 1, 1, Some(root), Instant::now());
            node.start_subscription(stale.addr(), false);
            let descendant = accept_subscription(&stale, root).await?;
            node.table
                .upsert(stale.id(), 1, 1, Some(node.self_id), Instant::now());
            let _obsolete = respond(&descendant, root).await?;
            complete(&mut node).await;
            assert_parent(&mut node, Some(old.id()), 3);

            node.table.upsert(root, 1, 0, None, Instant::now());
            node.start_subscription(host.addr(), false);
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
