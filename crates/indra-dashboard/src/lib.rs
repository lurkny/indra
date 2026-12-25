//! Read-only HTTP dashboard for a live broadcast.
//!
//! Feed peer announcements to [`Dashboard::observe`] and drive [`Dashboard::sample`]
//! with frame sizes. The host supplies a snapshot of direct registrations and
//! the publisher state each time a client requests `/api/status`.

#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::response::{Html, IntoResponse};
use axum::routing;
use axum::{Json, Router};
use serde::Serialize;
use tokio::time::{self, Instant, MissedTickBehavior};
use tokio_stream::{Stream, StreamExt};

const MAX_PEERS: usize = 2048;

/// Health of an external encoder, as shown by the monitor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublisherPhase {
    /// No encoder has connected yet.
    Waiting,
    /// The transport handshake is in progress.
    Negotiating,
    /// The encoder has connected and the host needs codec settings.
    AwaitingConfig,
    /// The host is receiving configured video.
    Streaming,
    /// The encoder disconnected or stopped delivering video.
    Interrupted,
}

/// Authoritative host data read on demand. Peer announcements cannot override it.
#[derive(Default)]
pub struct HostStatus {
    /// External publisher state. For local sources, leave this unset to infer
    /// the phase from the time since the last video frame.
    pub phase: Option<PublisherPhase>,
    /// Active stream identifier, serialized as a decimal string for JavaScript.
    pub epoch: Option<u64>,
    /// Current child limit, including occupied slots.
    pub capacity: u32,
    /// Identifiers of directly registered children.
    pub children: Vec<String>,
}

/// One encoded frame's payload length in bytes, excluding transport overhead.
pub enum FrameSample {
    /// A video access unit.
    Video(u32),
    /// An audio frame.
    Audio(u32),
}

/// Telemetry shared by the frame sampler, topology observer and HTTP handlers.
pub struct Dashboard {
    root: String,
    source: String,
    peer_ttl: Duration,
    peers: Mutex<HashMap<String, (Instant, Peer)>>,
    rates: Mutex<Rates>,
}

#[derive(Clone, Serialize)]
struct Peer {
    id: String,
    parent: Option<String>,
    depth: Option<u32>,
    free: u32,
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
struct Status<'a> {
    root: &'a str,
    source: &'a str,
    phase: PublisherPhase,
    epoch: Option<String>,
    rates: Rates,
    last_video_ms: Option<u128>,
    capacity: u32,
    children: Vec<String>,
    peers: Vec<Peer>,
}

impl Dashboard {
    /// Creates an empty monitor. Peer reports expire after `peer_ttl`.
    pub fn new(root: String, source: impl Into<String>, peer_ttl: Duration) -> Self {
        Self {
            root,
            source: source.into(),
            peer_ttl,
            peers: Mutex::default(),
            rates: Mutex::default(),
        }
    }

    /// Records a reported route. A disconnected peer has no depth.
    pub fn observe(&self, id: String, parent: Option<String>, depth: Option<u32>, free: u32) {
        if id == self.root {
            return;
        }
        let mut peers = self.peers.lock().expect("dashboard peers lock poisoned");
        if peers.len() >= MAX_PEERS && !peers.contains_key(&id) {
            peers.retain(|_, (seen, _)| seen.elapsed() < self.peer_ttl);
            if peers.len() >= MAX_PEERS {
                return;
            }
        }
        let peer = Peer {
            id: id.clone(),
            parent,
            depth,
            free,
        };
        peers.insert(id, (Instant::now(), peer));
    }

    fn snapshot(&self, mut host: HostStatus) -> Status<'_> {
        let rates = *self.rates.lock().expect("dashboard rates lock poisoned");
        let last_video_ms = rates.last_video.map(|t| t.elapsed().as_millis());
        let phase = host.phase.unwrap_or(match last_video_ms {
            None => PublisherPhase::Waiting,
            Some(ms) if ms > 2000 => PublisherPhase::Interrupted,
            _ => PublisherPhase::Streaming,
        });
        let mut peers: Vec<_> = self
            .peers
            .lock()
            .expect("dashboard peers lock poisoned")
            .values()
            .filter(|(seen, _)| seen.elapsed() < self.peer_ttl)
            .map(|(_, peer)| peer.clone())
            .collect();
        peers.sort_unstable_by(|a, b| {
            a.depth
                .unwrap_or(u32::MAX)
                .cmp(&b.depth.unwrap_or(u32::MAX))
                .then_with(|| a.id.cmp(&b.id))
        });
        host.children.sort_unstable();
        Status {
            root: &self.root,
            source: &self.source,
            phase,
            epoch: host.epoch.map(|epoch| epoch.to_string()),
            rates,
            last_video_ms,
            capacity: host.capacity,
            children: host.children,
            peers,
        }
    }

    /// Serves the embedded page at `/` and live JSON at `/api/status`.
    /// The callback reads current host data once per status request.
    pub fn router(
        self: Arc<Self>,
        host: impl Fn() -> HostStatus + Send + Sync + 'static,
    ) -> Router {
        let page = include_str!("dashboard.html")
            .replace("INDRA_PEER_TTL", &self.peer_ttl.as_secs_f64().to_string());
        let host = Arc::new(host);
        Router::new()
            .route("/", routing::get(Html(Bytes::from(page))))
            .route(
                "/api/status",
                routing::get(async move || Json(self.snapshot(host())).into_response()),
            )
    }

    /// Publishes rates once per second until the input ends. Frames never
    /// need to carry their payloads into the dashboard.
    pub async fn sample(&self, frames: impl Stream<Item = FrameSample>) {
        tokio::pin!(frames);
        let mut tick = time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        tick.tick().await;
        let mut started = Instant::now();
        let mut last_video = None;
        let mut video_frames = 0_u64;
        let mut audio_frames = 0_u64;
        let mut payload_bytes = 0_u64;
        loop {
            tokio::select! {
                frame = frames.next() => match frame {
                    Some(FrameSample::Video(len)) => {
                        video_frames += 1;
                        last_video = Some(Instant::now());
                        payload_bytes += u64::from(len);
                    }
                    Some(FrameSample::Audio(len)) => {
                        audio_frames += 1;
                        payload_bytes += u64::from(len);
                    }
                    None => return,
                },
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
                }
            }
        }
    }
}
