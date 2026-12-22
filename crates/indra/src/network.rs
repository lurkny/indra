//! Observe the paths iroh already maintains. Sampling happens only during
//! parent selection, without extra dials, probes, or messages on the wire.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use indra_core::{STREAM_ALPN, tree::PathMeasurements};
use iroh::endpoint::{AfterHandshakeOutcome, Connection, EndpointHooks, WeakConnectionHandle};

/// Bound the cache even if the watcher stays with its first parent forever.
const MAX_HANDLES: usize = 512;

#[derive(Clone, Debug, Default)]
pub(crate) struct NetworkPaths {
    handles: Arc<Mutex<VecDeque<WeakConnectionHandle>>>,
}

impl EndpointHooks for NetworkPaths {
    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        if matches!(conn.alpn(), STREAM_ALPN | iroh_gossip::ALPN) {
            let mut handles = self.handles.lock().unwrap();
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
    pub(crate) fn snapshot(&self) -> PathMeasurements {
        let mut active = Vec::new();
        self.handles.lock().unwrap().retain(|handle| {
            if let Some(conn) = handle.upgrade()
                && conn.close_reason().is_none()
            {
                active.push(conn);
                return true;
            }
            false
        });

        // Prefer the actual media path. A gossip connection supplies a
        // useful estimate before the first subscription to a peer.
        let mut paths = PathMeasurements::default();
        for conn in active {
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
    use super::*;
    use anyhow::{Context, Result};
    use iroh::{Endpoint, RelayMode, endpoint::presets};
    use std::time::Duration;

    #[tokio::test]
    async fn observes_active_paths_and_releases_disconnected_peers() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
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
                tokio::time::sleep(Duration::from_millis(5)).await;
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
