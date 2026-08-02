//! Local playback: remuxes the data plane into low-latency HLS (fMP4) and
//! serves it over HTTP on 127.0.0.1, plus a minimal player page.
//!
//! The segmenter taps the node's [`Distributor`] broadcast, so a watcher
//! remuxes exactly the frames it forwards. AUs are cut into ~1 s segments
//! (at least `fps` AUs, cut at the next keyframe so every segment starts
//! with an IDR and is independently decodable), kept in a small sliding
//! window; late HTTP clients join at the live edge. AUs received before the
//! first keyframe are dropped.
//!
//! Timestamp policy: decode timestamps are a local monotonic counter
//! (arrival order), so they stay monotonic across re-parents by
//! construction. Forward seq gaps advance DTS to preserve real timing
//! through loss; small backward seq jumps (re-parent overlap) are
//! de-duplicated; large ones are logged as rebaselines and accepted.

use std::{
    collections::VecDeque,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;
use indra_core::stream::{Frame, StreamHeader};
use tokio::{net::TcpListener, sync::broadcast};
use tracing::{info, warn};

use crate::{
    annexb::{au_contains_idr, parse_sps_dimensions},
    data_plane::Distributor,
    fmp4::{self, TIMESCALE},
};

/// Default HTTP port for the playback server.
pub const DEFAULT_PORT: u16 = 8800;

/// Segments kept in the sliding window / playlist.
const WINDOW: usize = 6;

const PLAYER_HTML: &str = include_str!("player.html");

/// Shared remux state: latest codec config, the init segment built from it,
/// and the sliding window of media segments.
pub struct LiveState {
    inner: Mutex<LiveInner>,
}

#[derive(Default)]
struct LiveInner {
    header: Option<StreamHeader>,
    init: Option<Bytes>,
    /// DTS assigned to the next AU.
    next_dts: u64,
    /// DTS of the first AU in the pending segment.
    segment_base_dts: u64,
    last_seq: Option<u64>,
    /// Pending: AVCC AUs collected for the not-yet-cut segment.
    pending: Vec<Bytes>,
    next_segment: u32,
    /// (segment number, bytes, duration in seconds) per windowed segment.
    segments: VecDeque<(u32, Bytes, f32)>,
}

impl LiveState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(LiveInner::default()),
        })
    }

    /// Stores the codec config from `StreamMeta` and builds the init
    /// segment. Until this is called, HTTP handlers answer 503.
    pub fn set_header(&self, header: StreamHeader) {
        let dims = parse_sps_dimensions(&header.sps).unwrap_or_else(|| {
            warn!("could not parse SPS dimensions, defaulting to 0x0");
            (0, 0)
        });
        let init = fmp4::init_segment(&header.sps, &header.pps, dims.0, dims.1);
        let mut inner = self.inner.lock().unwrap();
        info!(width = dims.0, height = dims.1, fps = header.fps, "codec config received");
        inner.init = Some(init);
        inner.header = Some(header);
    }

    /// Buffers one AU (already AVCC-converted) and cuts a segment when at
    /// least `fps` AUs are buffered and a keyframe arrives — every segment
    /// then starts with an IDR and decodes independently. AUs before the
    /// first keyframe are dropped. Called by the segmenter task.
    fn push_au(&self, avcc: Bytes, seq: u64, is_idr: bool) {
        let mut inner = self.inner.lock().unwrap();
        let Some(header) = &inner.header else {
            return; // no codec config yet: drop frames
        };
        let fps = u64::from(header.fps.max(1));
        let frame_duration = TIMESCALE / header.fps.max(1);

        if inner.segments.is_empty() && inner.pending.is_empty() && !is_idr {
            return; // join at the first keyframe
        }

        if let Some(last) = inner.last_seq {
            if seq <= last {
                if last - seq > 2 * fps {
                    info!(last, seq, "re-parent rebaseline: backward seq jump");
                } else {
                    return; // duplicate from re-parent overlap
                }
            } else if seq > last + 1 {
                // Preserve real timing through frame loss.
                inner.next_dts += (seq - last - 1) * u64::from(frame_duration);
            }
        }
        inner.last_seq = Some(seq);

        if inner.pending.len() as u64 >= fps && is_idr {
            cut_segment(&mut inner);
        }

        if inner.pending.is_empty() {
            inner.segment_base_dts = inner.next_dts;
        }
        inner.next_dts += u64::from(frame_duration);
        inner.pending.push(avcc);
    }

    fn playlist(&self) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        inner.header.as_ref()?;
        let (first, _, _) = inner.segments.front()?;
        let target_duration = inner
            .segments
            .iter()
            .map(|(_, _, secs)| secs.ceil() as u32)
            .max()
            .unwrap_or(1)
            .max(1);
        let mut out = format!(
            "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{target_duration}\n#EXT-X-MEDIA-SEQUENCE:{first}\n#EXT-X-MAP:URI=\"/init.mp4\"\n"
        );
        for (n, _, secs) in &inner.segments {
            out.push_str(&format!("#EXTINF:{secs:.3},\n/seg/{n}.m4s\n"));
        }
        Some(out)
    }

    fn init_segment(&self) -> Option<Bytes> {
        self.inner.lock().unwrap().init.clone()
    }

    fn segment(&self, n: u32) -> Option<Bytes> {
        self.inner
            .lock()
            .unwrap()
            .segments
            .iter()
            .find(|(id, _, _)| *id == n)
            .map(|(_, bytes, _)| bytes.clone())
    }
}

/// Cuts the pending AUs into a media segment and slides the window.
fn cut_segment(inner: &mut LiveInner) {
    let fps = inner.header.as_ref().map_or(30, |h| h.fps.max(1));
    let frame_duration = TIMESCALE / fps;
    let samples = std::mem::take(&mut inner.pending);
    let duration_secs = samples.len() as f32 / fps as f32;
    let n = inner.next_segment;
    inner.next_segment += 1;
    let segment = fmp4::media_segment(n, inner.segment_base_dts, frame_duration, &samples);
    inner.segments.push_back((n, segment, duration_secs));
    while inner.segments.len() > WINDOW {
        inner.segments.pop_front();
    }
}

/// Converts data-plane frames into segments. Subscribes to the node's
/// [`Distributor`], so it remuxes exactly what this node forwards.
pub async fn run_segmenter(state: Arc<LiveState>, distributor: Arc<Distributor>) {
    let mut rx = distributor.subscribe();
    loop {
        match rx.recv().await {
            Ok(wire) => {
                let frame = match Frame::decode(wire) {
                    Ok(frame) => frame,
                    Err(err) => {
                        warn!("segmenter: undecodable frame: {err}");
                        continue;
                    }
                };
                let is_idr = au_contains_idr(&frame.payload);
                let mut avcc = Vec::with_capacity(frame.payload.len());
                fmp4::annexb_to_avcc(&frame.payload, &mut avcc);
                state.push_au(Bytes::from(avcc), frame.seq, is_idr);
            }
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(skipped, "segmenter lagged behind the data plane");
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}

/// Serves the player page, playlist, init segment, and media segments on
/// 127.0.0.1. If `port` is taken, falls back to an ephemeral port. Opens the
/// player page in a browser unless `no_open`. Runs until the task is
/// aborted or the server fails.
pub async fn serve(state: Arc<LiveState>, port: u16, no_open: bool) -> Result<()> {
    let app = Router::new()
        .route("/", get(player))
        .route("/stream.m3u8", get(playlist))
        .route("/init.mp4", get(init))
        .route("/seg/{name}", get(segment))
        .with_state(state);

    let listener = match TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
        Ok(listener) => listener,
        Err(err) => {
            warn!(port, "playback port unavailable ({err}), using an ephemeral port");
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?
        }
    };
    let addr = listener.local_addr()?;
    info!(%addr, "playback server listening");
    let url = format!("http://{addr}/");
    println!("playback: {url}");
    if !no_open {
        open_browser(&url);
    }
    axum::serve(listener, app).await.context("playback server")
}

/// Opens `url` in the system browser (best effort, cross-platform).
fn open_browser(url: &str) {
    match open::that(url) {
        Ok(_) => info!(url, "opened player page in browser"),
        Err(err) => warn!("could not open browser ({err}); open {url} manually"),
    }
}

async fn player() -> Html<&'static str> {
    Html(PLAYER_HTML)
}

async fn playlist(State(state): State<Arc<LiveState>>) -> Response {
    match state.playlist() {
        Some(body) => (
            [
                (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            body,
        )
            .into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn init(State(state): State<Arc<LiveState>>) -> Response {
    match state.init_segment() {
        Some(bytes) => ([(header::CONTENT_TYPE, "video/mp4")], bytes).into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn segment(State(state): State<Arc<LiveState>>, Path(name): Path<String>) -> Response {
    // Route is /seg/{name}; the HLS URIs carry a .m4s suffix.
    let n: Option<u32> = name.strip_suffix(".m4s").and_then(|n| n.parse().ok());
    match n.and_then(|n| state.segment(n)) {
        Some(bytes) => ([(header::CONTENT_TYPE, "video/mp4")], bytes).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use indra_core::stream::Codec;

    const SPS: &[u8] = &[
        0x67, 0x64, 0x00, 0x0d, 0xac, 0xb2, 0x02, 0x83, 0xf6, 0x02, 0x20, 0x00, 0x00, 0x03, 0x00,
        0x20, 0x00, 0x00, 0x07, 0x91, 0xe2, 0x85, 0x49,
    ];
    const PPS: &[u8] = &[0x68, 0xeb, 0xc3, 0xcb, 0x22, 0xc0];

    fn state_with_header(fps: u32) -> Arc<LiveState> {
        let state = LiveState::new();
        state.set_header(StreamHeader {
            codec: Codec::H264,
            sps: SPS.to_vec(),
            pps: PPS.to_vec(),
            fps,
        });
        state
    }

    fn au(byte: u8) -> Bytes {
        Bytes::from(vec![0, 0, 0, 2, 0x41, byte])
    }

    #[test]
    fn segments_cut_at_keyframes_and_window_slides() {
        let state = state_with_header(2);
        // AUs before the first keyframe are dropped: no output yet.
        state.push_au(au(0), 0, false);
        state.push_au(au(1), 1, false);
        assert!(state.playlist().is_none());

        // From seq 2 on, every 4th AU is an IDR. With fps=2, cuts happen at
        // each IDR once pending >= 2 → segments of 4 AUs starting with IDR.
        for i in 2..26u64 {
            state.push_au(au(i as u8), i, i % 4 == 2);
        }
        // IDRs at 2,6,10,14,18,22 → segments [2-5],[6-9],[10-13],[14-17],
        // [18-21] = 5 complete segments, [22-25] pending.
        let inner = state.inner.lock().unwrap();
        assert_eq!(inner.segments.len(), 5);
        assert_eq!(inner.pending.len(), 4);
        // Each segment holds 4 AUs = 2 s at fps 2.
        assert!(inner.segments.iter().all(|(_, _, secs)| *secs == 2.0));
        drop(inner);

        let playlist = state.playlist().unwrap();
        assert!(playlist.contains("#EXT-X-MAP:URI=\"/init.mp4\""));
        assert!(playlist.contains("#EXT-X-TARGETDURATION:2\n"));
        assert!(playlist.contains("#EXT-X-MEDIA-SEQUENCE:0\n"));
        assert!(playlist.contains("#EXTINF:2.000,\n/seg/4.m4s\n"));
        assert!(state.segment(4).is_some());
        assert!(state.init_segment().is_some());
    }

    #[test]
    fn window_drops_oldest_segments() {
        let state = state_with_header(1);
        // fps=1: cut at every IDR → AU n closes segment n-1; after 10 AUs
        // segments 0..=8 exist (AU 9 pending), window keeps the last 6.
        for i in 0..10u64 {
            state.push_au(au(i as u8), i, true);
        }
        let playlist = state.playlist().unwrap();
        assert!(playlist.contains("#EXT-X-MEDIA-SEQUENCE:3\n"));
        assert!(!playlist.contains("/seg/2.m4s"));
        assert!(playlist.contains("/seg/8.m4s"));
        assert!(state.segment(2).is_none());
        assert!(state.segment(8).is_some());
    }

    #[test]
    fn duplicate_seqs_skipped_gap_advances_dts() {
        let state = state_with_header(2);
        state.push_au(au(1), 0, true); // first keyframe, dts 0
        state.push_au(au(1), 0, false); // duplicate: skipped
        state.push_au(au(2), 3, true); // gap of 2 (seq 1,2 missing)
        state.push_au(au(3), 4, true); // IDR with full pending → cut
        let inner = state.inner.lock().unwrap();
        // One segment of 2 AUs (dup skipped).
        assert_eq!(inner.segments.len(), 1);
        // dts: AU 0 at 0, AU 3 at 3 * frame_duration (gap-advanced), AU 4
        // (next segment) at 4 * frame_duration.
        let frame_duration = u64::from(TIMESCALE / 2);
        assert_eq!(inner.next_dts, 5 * frame_duration);
    }

    #[test]
    fn no_output_before_codec_config() {
        let state = LiveState::new();
        state.push_au(au(1), 0, true);
        assert!(state.playlist().is_none());
        assert!(state.init_segment().is_none());
    }
}
