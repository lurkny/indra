//! Read-only host telemetry. Gossip describes recently reported routes, while
//! the distributor is authoritative for direct registrations and session IDs.

use std::{
    collections::HashMap,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use axum::{Json, Router, extract::State, response::Html, routing::get};
use indra_core::{
    control::ControlMessage,
    stream::{Stream, parse_header},
    tree::ORPHAN_DEPTH,
};
use iroh::EndpointId;
use serde::Serialize;
use tokio::{
    net::TcpListener,
    sync::{broadcast, watch},
};

use crate::{data_plane::Distributor, publisher::Phase, tree::CANDIDATE_TTL};

const MAX_PEERS: usize = 2048;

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

#[derive(Default, Clone, Serialize)]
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
        let mut peers = self.peers.lock().unwrap();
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
        let rates = self.rates.lock().unwrap().clone();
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
            .unwrap()
            .values()
            .filter(|p| p.seen.elapsed() < CANDIDATE_TTL)
            .cloned()
            .collect();
        peers.sort_unstable_by(|a, b| {
            (a.depth.unwrap_or(ORPHAN_DEPTH), &a.id).cmp(&(b.depth.unwrap_or(ORPHAN_DEPTH), &b.id))
        });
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
    async fn sample(&self, mut rx: broadcast::Receiver<(u64, bytes::Bytes)>) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        let mut started = Instant::now();
        let mut last_video = None;
        let (mut video, mut audio, mut bytes) = (0u64, 0u64, 0u64);
        loop {
            tokio::select! {
                item = rx.recv() => match item {
                    Ok((_, wire)) => {
                        let Ok(header) = parse_header(&wire) else {continue};
                        bytes += u64::from(header.payload_len.get());
                        if header.stream == Stream::Video.as_u8() {
                            video += 1;
                            last_video = Some(Instant::now());
                        } else {
                            audio += 1;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = tick.tick() => {
                    let seconds = started.elapsed().as_secs_f64();
                    *self.rates.lock().unwrap() = Rates {
                        video_fps: (video as f64 / seconds).round() as u64,
                        audio_fps: (audio as f64 / seconds).round() as u64,
                        kbps: (bytes as f64 * 0.008 / seconds).round() as u64,
                        last_video,
                    };
                    started = Instant::now();
                    (video, audio, bytes) = (0, 0, 0);
                }
            }
        }
    }
}

async fn status(State(dashboard): State<Arc<Dashboard>>) -> Json<Status> {
    Json(dashboard.snapshot())
}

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
        .route("/", get(async || Html(include_str!("dashboard.html"))))
        .route("/api/status", get(status))
        .with_state(dashboard.clone());
    println!("dashboard: http://{}/", listener.local_addr()?);
    let monitor = dashboard.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = monitor.sample(rx) => {},
            result = axum::serve(listener, router) => {
                if let Err(err) = result { tracing::warn!("dashboard stopped: {err}"); }
            }
        }
    });
    Ok(dashboard)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topology_replaces_routes_and_expires_stale_announcements() {
        let root = iroh::SecretKey::generate().public();
        let id = iroh::SecretKey::generate().public();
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
