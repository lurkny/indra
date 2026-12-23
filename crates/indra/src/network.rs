//! Observe the paths iroh already maintains. Sampling happens only during
//! parent selection, without extra dials, probes, or messages on the wire.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use iroh::endpoint::{AfterHandshakeOutcome, Connection, EndpointHooks, WeakConnectionHandle};

use indra_core::STREAM_ALPN;
use indra_core::tree::PathMeasurements;

/// Bound the cache even if the watcher stays with its first parent forever.
const MAX_HANDLES: usize = 512;

/// Shares weak connection handles between the handshake hook and the watcher.
#[derive(Clone, Debug, Default)]
pub(crate) struct NetworkPaths {
    handles: Arc<Mutex<VecDeque<WeakConnectionHandle>>>,
}

impl EndpointHooks for NetworkPaths {
    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        if matches!(conn.alpn(), STREAM_ALPN | iroh_gossip::ALPN) {
            let mut handles = self.handles.lock().expect("connection cache lock poisoned");
            if handles.len() == MAX_HANDLES {
                handles.pop_front();
            }
            // A strong handle here would prevent automatic connection cleanup.
            handles.push_back(conn.weak_handle());
        }
        AfterHandshakeOutcome::Accept
    }
}

impl NetworkPaths {
    // Release the cache lock before querying path statistics. New handshakes
    // can then update the cache while the watcher ranks candidates.
    fn active_connections(&self) -> Vec<Connection> {
        let mut handles = self.handles.lock().expect("connection cache lock poisoned");
        let mut active = Vec::new();
        handles.retain(|handle| {
            let Some(conn) = handle
                .upgrade()
                .filter(|conn| conn.close_reason().is_none())
            else {
                return false;
            };
            active.push(conn);
            true
        });
        active
    }

    /// Samples each peer's media path, falling back to its gossip connection.
    pub(crate) fn snapshot(&self) -> PathMeasurements {
        let mut paths = PathMeasurements::default();
        for conn in self.active_connections() {
            let peer = conn.remote_id();
            if conn.alpn() != STREAM_ALPN && paths.contains(&peer) {
                continue;
            }
            if let Some(path) = conn.paths().iter().find(|p| p.is_selected()) {
                let stats = path.stats();
                paths.record(
                    peer,
                    stats.rtt,
                    path.is_relay(),
                    stats.udp_tx.bytes,
                    stats.lost_bytes,
                );
            }
        }
        paths
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use anyhow::Result;
    use iroh::endpoint::presets;
    use iroh::{Endpoint, RelayMode};
    use tokio::time;

    use super::*;

    #[tokio::test]
    async fn observes_active_paths_and_releases_disconnected_peers() -> Result<()> {
        use anyhow::Context;

        time::timeout(Duration::from_secs(5), async {
            let paths = NetworkPaths::default();
            let watcher = Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::Disabled)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .hooks(paths.clone())
                .bind()
                .await?;
            let host = crate::data_plane::test_endpoint().await?;
            let (outgoing, incoming) =
                tokio::join!(watcher.connect(host.addr(), STREAM_ALPN), async {
                    host.accept()
                        .await
                        .context("host closed")?
                        .await
                        .map_err(anyhow::Error::from)
                });
            let upstream = outgoing?;
            let downstream = incoming?;
            while !paths.snapshot().contains(&host.id()) {
                time::sleep(Duration::from_millis(5)).await;
            }
            // The monitor must not hold the upstream connection open.
            drop(upstream);
            downstream.closed().await;
            assert!(!paths.snapshot().contains(&host.id()));
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
