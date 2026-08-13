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
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use indra_core::{
    STREAM_ALPN,
    control::{self, ControlMessage},
    stream::Subscribe,
    tree::{CandidateTable, ORPHAN_DEPTH},
};
use iroh::{Endpoint, EndpointAddr, EndpointId, endpoint::Connection};
use iroh_gossip::api::GossipSender;
use tokio::{sync::mpsc, task::JoinHandle};
use tracing::{info, warn};

use crate::data_plane::{Distributor, PayloadCheck, run_upstream};

/// How often nodes announce themselves and re-evaluate their parent.
pub const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(5);
/// Drop a candidate if it does not re-announce within this window.
const CANDIDATE_TTL: Duration = Duration::from_secs(15);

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
    parent: Option<EndpointId>,
    /// Last known depth. Announced as [`ORPHAN_DEPTH`] while parentless.
    depth: Option<u32>,
    upstream: Option<JoinHandle<()>>,
    /// Payload-verification mode shared with every upstream task. The gossip
    /// pump sets it from `StreamMeta`.
    check: Arc<Mutex<PayloadCheck>>,
    heartbeat_nonce: HeartbeatNonce,
}

impl TreeNode {
    pub fn new(
        endpoint: Endpoint,
        sender: GossipSender,
        distributor: Arc<Distributor>,
        root: EndpointId,
        initial_addr: EndpointAddr,
        pinned: Option<EndpointAddr>,
        check: Arc<Mutex<PayloadCheck>>,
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
            depth: None,
            upstream: None,
            check,
            heartbeat_nonce,
        }
    }

    pub async fn run(mut self, mut events: mpsc::Receiver<ControlMessage>) {
        self.connect_initial().await;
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
                () = async {
                    match self.upstream.as_mut() {
                        Some(handle) => {
                            let _ = handle.await;
                        }
                        None => std::future::pending().await,
                    }
                } => {
                    self.upstream = None;
                    self.on_upstream_ended().await;
                }
            }
        }
    }

    /// Connect to the pinned parent, or to the host ticket if not pinned.
    async fn connect_initial(&mut self) {
        let target = self
            .pinned
            .clone()
            .unwrap_or_else(|| self.initial_addr.clone());
        match self.endpoint.connect(target.clone(), STREAM_ALPN).await {
            Ok(conn) => {
                self.parent = Some(target.id);
                // A pinned parent has no candidate entry, so its depth stays
                // unknown until its first Announce. The host is depth 0, so
                // the unpinned initial guess is 1.
                self.depth = if self.pinned.is_some() { None } else { Some(1) };
                info!(parent = %target.id, pinned = self.pinned.is_some(), "connected to initial parent");
                self.spawn_upstream(conn);
                self.announce_now().await;
            }
            Err(err) => {
                warn!(parent = %target.id, "failed to connect to initial parent: {err:#}");
            }
        }
    }

    fn spawn_upstream(&mut self, conn: Connection) {
        let distributor = self.distributor.clone();
        let check = self.check.clone();
        let subscribe = Subscribe {
            root: self.root,
            epoch: 0,
        };
        self.upstream = Some(tokio::spawn(async move {
            if let Err(err) = run_upstream(conn, subscribe, distributor, check).await {
                warn!("upstream ended with error: {err:#}");
            }
        }));
    }

    /// The upstream task ended, so the parent is gone. Broadcast a
    /// `ParentDown` hint and heal now. If pinned, reconnect on the next tick
    /// instead.
    async fn on_upstream_ended(&mut self) {
        let Some(lost) = self.parent.take() else {
            return;
        };
        info!(%lost, "parent lost");
        let grandparent = self.table.get(&lost).and_then(|c| c.parent);
        self.broadcast(&ControlMessage::ParentDown {
            endpoint_id: self.self_id,
            parent: lost,
        })
        .await;
        self.announce_now().await;
        if self.pinned.is_none() {
            // Healing: skip candidates at or below our last known depth.
            let max_depth = self.depth.unwrap_or(ORPHAN_DEPTH);
            self.try_select_and_connect(max_depth, grandparent, false)
                .await;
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

        if self.pinned.is_some() {
            if self.upstream.is_none() {
                self.connect_initial().await;
            }
        } else if self.parent.is_none() {
            // Orphan: any non-orphan candidate will do.
            self.try_select_and_connect(ORPHAN_DEPTH, None, false).await;
        } else if let Some(depth) = self.depth
            && depth >= 2
        {
            // Opportunistic re-parenting: switch only to a candidate that is
            // strictly closer to the root than the current parent
            // (candidate.depth < depth - 1).
            self.try_select_and_connect(depth - 1, None, true).await;
        }

        self.announce_now().await;
    }

    /// Select a candidate and connect to it. If the dial fails, drop the
    /// candidate from the table; it comes back with its next Announce if it
    /// is alive.
    async fn try_select_and_connect(
        &mut self,
        max_depth: u32,
        preferred: Option<EndpointId>,
        opportunistic: bool,
    ) {
        let mut exclude: HashSet<EndpointId> = self.distributor.child_ids().into_iter().collect();
        exclude.extend(self.parent);
        let Some(candidate_id) =
            self.table
                .select_parent(&self.self_id, max_depth, &exclude, preferred.as_ref())
        else {
            return;
        };
        let candidate_depth = self.table.get(&candidate_id).map(|c| c.depth);
        info!(%candidate_id, ?candidate_depth, opportunistic, "selected parent candidate");

        match self.endpoint.connect(candidate_id, STREAM_ALPN).await {
            Ok(conn) => {
                if let Some(old) = self.upstream.take() {
                    old.abort();
                }
                self.parent = Some(candidate_id);
                self.depth = candidate_depth.map(|d| d + 1);
                info!(parent = %candidate_id, depth = ?self.depth, opportunistic, "re-parented");
                self.spawn_upstream(conn);
                self.announce_now().await;
            }
            Err(err) => {
                warn!(%candidate_id, "failed to connect to candidate: {err:#}");
                self.table.remove(&candidate_id);
            }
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
                if self.parent == Some(endpoint_id) && depth < ORPHAN_DEPTH {
                    let new_depth = depth + 1;
                    if self.depth != Some(new_depth) {
                        info!(parent = %endpoint_id, old = ?self.depth, new = new_depth, "depth updated from parent announce");
                        self.depth = Some(new_depth);
                    }
                }
            }
            ControlMessage::StreamMeta {
                root,
                epoch,
                header,
            } => {
                info!(%root, epoch, header_len = header.len(), "stream meta");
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

    /// Broadcast our current state. Parentless nodes announce
    /// [`ORPHAN_DEPTH`] so nobody selects them.
    async fn announce_now(&mut self) {
        let depth = match self.parent {
            Some(_) => self.depth.unwrap_or(ORPHAN_DEPTH),
            None => ORPHAN_DEPTH,
        };
        let heartbeat_nonce = self.heartbeat_nonce.take();
        self.broadcast(&ControlMessage::Announce {
            endpoint_id: self.self_id,
            capacity: self.distributor.available(),
            depth,
            parent: self.parent,
            heartbeat_nonce,
        })
        .await;
    }

    async fn broadcast(&self, message: &ControlMessage) {
        broadcast_control(&self.sender, message).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_nonce_changes_on_each_take() {
        let mut nonces = HeartbeatNonce::from_seed(41);

        assert_ne!(nonces.take(), nonces.take());
    }
}
