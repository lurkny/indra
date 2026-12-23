//! Read-only host telemetry. Gossip describes recently reported routes, while
//! the distributor is authoritative for direct registrations and session IDs.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::extract::State;
use axum::response::Html;
use axum::routing;
use axum::{Json, Router};
use bytes::Bytes;
use iroh::EndpointId;
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::time::{self, MissedTickBehavior};
use tracing::warn;

use indra_core::control::ControlMessage;
use indra_core::stream::{self, Stream};
use indra_core::tree::ORPHAN_DEPTH;

use crate::data_plane::Distributor;
use crate::publisher::Phase;
use crate::tree::CANDIDATE_TTL;

const MAX_PEERS: usize = 2048;

/// Shared view of host traffic, publisher state, and recent announcements.
pub struct Dashboard {
    root: EndpointId,
    distributor: Arc<Distributor>,
    source: &'static str,
    publisher: Option<watch::Receiver<Phase>>,
    peers: Mutex<HashMap<EndpointId, Peer>>,
    rates: Mutex<Rates>,
}

#[derive(Clone, Serialize)]
struct Peer {
    id: String,
    parent: Option<String>,
    depth: Option<u32>,
    free: u32,
    #[serde(skip)]
    seen: Instant,
}

impl Peer {
    fn sort_key(&self) -> (u32, &str) {
        (self.depth.unwrap_or(ORPHAN_DEPTH), &self.id)
    }
}

#[derive(Default, Clone, Copy, Serialize)]
struct Rates {
    video_fps: u64,
    audio_fps: u64,
    kbps: u64,
    #[serde(skip)]
    last_video: Option<Instant>,
}

#[derive(Serialize)]
struct Status {
    root: String,
    source: &'static str,
    phase: Phase,
    // Epoch values exceed JavaScript's safe integer range.
    epoch: Option<String>,
    rates: Rates,
    last_video_ms: Option<u128>,
    capacity: u32,
    children: Vec<String>,
    peers: Vec<Peer>,
}

impl Dashboard {
    /// Records an announcement from another node. Old entries expire after the candidate TTL.
    pub fn observe(&self, message: &ControlMessage) {
        let ControlMessage::Announce {
            endpoint_id,
            capacity,
            depth,
            parent,
            ..
        } = *message
        else {
            return;
        };
        if endpoint_id == self.root {
            return;
        }
        let mut peers = self.peers.lock().expect("dashboard peers lock poisoned");
        if peers.len() >= MAX_PEERS && !peers.contains_key(&endpoint_id) {
            peers.retain(|_, p| p.seen.elapsed() < CANDIDATE_TTL);
            if peers.len() >= MAX_PEERS {
                return;
            }
        }
        peers.insert(
            endpoint_id,
            Peer {
                id: endpoint_id.to_string(),
                parent: parent.map(|id| id.to_string()),
                depth: (depth != ORPHAN_DEPTH).then_some(depth),
                free: capacity,
                seen: Instant::now(),
            },
        );
    }

    fn snapshot(&self) -> Status {
        let rates = *self.rates.lock().expect("dashboard rates lock poisoned");
        let last_video_ms = rates.last_video.map(|t| t.elapsed().as_millis());
        let phase = match &self.publisher {
            Some(rx) => *rx.borrow(),
            None => match last_video_ms {
                None => Phase::Waiting,
                Some(ms) if ms > 2000 => Phase::Interrupted,
                _ => Phase::Streaming,
            },
        };
        let mut peers: Vec<_> = self
            .peers
            .lock()
            .expect("dashboard peers lock poisoned")
            .values()
            .filter(|p| p.seen.elapsed() < CANDIDATE_TTL)
            .cloned()
            .collect();
        peers.sort_unstable_by(|a, b| a.sort_key().cmp(&b.sort_key()));
        let mut children: Vec<_> = self
            .distributor
            .child_ids()
            .iter()
            .map(ToString::to_string)
            .collect();
        children.sort_unstable();
        Status {
            root: self.root.to_string(),
            source: self.source,
            phase,
            epoch: self.distributor.epoch().map(|e| e.to_string()),
            rates,
            last_video_ms,
            capacity: self.distributor.capacity(),
            children,
            peers,
        }
    }

    // Sample the existing broadcast tap. A slow dashboard cannot block media.
    async fn sample(&self, mut rx: broadcast::Receiver<(u64, Bytes)>) {
        let mut tick = time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        tick.tick().await;
        let mut started = Instant::now();
        let mut last_video = None;
        let mut video_frames = 0_u64;
        let mut audio_frames = 0_u64;
        let mut payload_bytes = 0_u64;
        loop {
            let item = tokio::select! {
                item = rx.recv() => item,
                _ = tick.tick() => {
                    let seconds = started.elapsed().as_secs_f64();
                    let rates = Rates {
                        video_fps: (video_frames as f64 / seconds).round() as u64,
                        audio_fps: (audio_frames as f64 / seconds).round() as u64,
                        kbps: (payload_bytes as f64 * 0.008 / seconds).round() as u64,
                        last_video,
                    };
                    *self.rates.lock().expect("dashboard rates lock poisoned") = rates;
                    started = Instant::now();
                    video_frames = 0;
                    audio_frames = 0;
                    payload_bytes = 0;
                    continue;
                }
            };
            let wire = match item {
                Ok((_, wire)) => wire,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => break,
            };
            let Ok(header) = stream::parse_header(&wire) else {
                continue;
            };
            payload_bytes += u64::from(header.payload_len.get());
            if header.stream == Stream::Video.as_u8() {
                video_frames += 1;
                last_video = Some(Instant::now());
            } else {
                audio_frames += 1;
            }
        }
    }
}

async fn status(State(dashboard): State<Arc<Dashboard>>) -> Json<Status> {
    Json(dashboard.snapshot())
}

/// Starts the loopback HTTP server and samples the distributor once per second.
pub async fn start(
    port: u16,
    root: EndpointId,
    distributor: Arc<Distributor>,
    source: &'static str,
    publisher: Option<watch::Receiver<Phase>>,
) -> Result<Arc<Dashboard>> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .await
        .context("bind dashboard")?;
    let rx = distributor.subscribe();
    let dashboard = Arc::new(Dashboard {
        root,
        distributor,
        source,
        publisher,
        peers: Mutex::default(),
        rates: Mutex::default(),
    });
    let router = Router::new()
        .route(
            "/",
            routing::get(async || Html(include_str!("dashboard.html"))),
        )
        .route("/api/status", routing::get(status))
        .with_state(Arc::clone(&dashboard));
    println!("dashboard: http://{}/", listener.local_addr()?);
    let monitor = Arc::clone(&dashboard);
    tokio::spawn(async move {
        tokio::select! {
            () = monitor.sample(rx) => {},
            result = axum::serve(listener, router) => {
                if let Err(err) = result {
                    warn!("dashboard stopped: {err}");
                }
            }
        }
    });
    Ok(dashboard)
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;

    use super::*;

    #[test]
    fn topology_replaces_routes_and_expires_stale_announcements() {
        let root = SecretKey::generate().public();
        let id = SecretKey::generate().public();
        let dashboard = Dashboard {
            root,
            distributor: Arc::new(Distributor::new(root, 2)),
            source: "TCP",
            publisher: None,
            peers: Mutex::default(),
            rates: Mutex::default(),
        };
        for (parent, depth) in [(Some(root), 1), (None, ORPHAN_DEPTH)] {
            dashboard.observe(&ControlMessage::Announce {
                endpoint_id: id,
                capacity: 1,
                parent,
                depth,
                heartbeat_nonce: 0,
            });
            let status = dashboard.snapshot();
            assert_eq!(status.peers.len(), 1);
            assert_eq!(status.peers[0].parent, parent.map(|p| p.to_string()));
            assert_eq!(status.peers[0].depth, parent.map(|_| 1));
            assert!(status.children.is_empty());
        }
        dashboard.peers.lock().unwrap().get_mut(&id).unwrap().seen -= CANDIDATE_TTL;
        assert!(dashboard.snapshot().peers.is_empty());
    }
}
