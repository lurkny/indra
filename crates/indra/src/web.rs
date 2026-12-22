//! Local playback: remuxes the data plane into fragmented MP4 and
//! serves it over HTTP on 127.0.0.1, with a minimal player page.
//!
//! The segmenter taps the node's [`Distributor`] broadcast, so a watcher
//! remuxes the same frames it forwards. Video AUs are cut into ~1 s
//! segments at IDR boundaries. In low-latency mode, each segment consists
//! of short fragments that are available before the next IDR arrives.
//! Audio samples ride along in a second traf. Late HTTP clients join at
//! the live edge. Video before the first keyframe and audio before the
//! first segment start are dropped.
//!
//! Video timing follows the source clock. AAC uses its sample rate as its
//! timescale so each frame lasts exactly 1024 ticks. Both tracks share the
//! first IDR's timestamp as their origin. Loss or a clock reset starts a new
//! HLS discontinuity and waits for another IDR.

mod llhls;

use std::{
    collections::VecDeque,
    convert::Infallible,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use axum::{
    Router,
    body::Body,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;
use indra_core::stream::{Frame, Stream, StreamHeader};
use n0_future::{StreamExt, stream};
use tokio::{
    net::TcpListener,
    sync::{broadcast, watch},
};
use tracing::{info, warn};

use crate::{
    annexb::parse_sps_dimensions,
    data_plane::Distributor,
    fmp4::{self, AudioTrackInfo, TIMESCALE, TrackSamples},
};

pub const DEFAULT_PORT: u16 = 8800;

/// Segments kept in the sliding playlist window.
const WINDOW: usize = 6;
const PART_MS: u64 = 100;
/// Disconnect a local client that falls behind by this many fragments.
const LIVE_QUEUE: usize = 8;
const MAX_PENDING_BYTES: usize = 32 * 1024 * 1024;
const MAX_PENDING_SECONDS: u64 = 10;

const PLAYER_HTML: &str = include_str!("player.html");

/// Shared remux state: codec config, init segment, sliding segment window.
pub struct LiveState {
    inner: Mutex<LiveInner>,
    low_latency: bool,
    updated: watch::Sender<()>,
}

struct VideoConfig {
    header: StreamHeader,
    init: Bytes,
}

impl VideoConfig {
    fn new(header: &StreamHeader) -> Result<Self> {
        header.validate()?;
        crate::annexb::warn_if_browser_incompatible(&header.sps);
        let dims = parse_sps_dimensions(&header.sps).context("invalid SPS dimensions")?;
        anyhow::ensure!(
            dims.0 > 0 && dims.1 > 0 && dims.0 <= u16::MAX.into() && dims.1 <= u16::MAX.into(),
            "unsupported video dimensions"
        );
        let audio = header.audio.as_ref().map(|a| AudioTrackInfo {
            asc: &a.asc,
            sample_rate: a.sample_rate,
            channels: a.channels,
        });
        let init = fmp4::init_segment(&header.sps, &header.pps, dims.0, dims.1, audio)?;
        Ok(Self {
            header: header.clone(),
            init,
        })
    }
}

#[derive(Default)]
enum Playback {
    #[default]
    Unconfigured,
    Synthetic,
    WaitingForKeyframe(VideoConfig),
    Active {
        config: VideoConfig,
        origin_ms: u64,
    },
}

impl Playback {
    fn config(&self) -> Option<&VideoConfig> {
        match self {
            Self::WaitingForKeyframe(config) | Self::Active { config, .. } => Some(config),
            Self::Unconfigured | Self::Synthetic => None,
        }
    }

    fn origin_ms(&self) -> Option<u64> {
        match self {
            Self::Active { origin_ms, .. } => Some(*origin_ms),
            _ => None,
        }
    }

    fn start_at_keyframe(&mut self, ts_ms: u64) {
        *self = match std::mem::take(self) {
            Self::WaitingForKeyframe(config) => Self::Active {
                config,
                origin_ms: ts_ms,
            },
            other => other,
        };
    }
}

#[derive(Default)]
struct LiveInner {
    epoch: u64,
    discontinuities: u64,
    playback: Playback,
    /// Bounds cover the whole segment, including any published parts.
    pending_bytes: usize,
    video_count: u64,
    audio_count: u64,
    segment_start: Option<u64>,
    pending: PendingPart,
    next_fragment: u32,
    parts: Vec<Part>,
    live: Option<broadcast::Sender<Bytes>>,
    /// Next audio DTS in native sample-rate ticks (1024 per AAC frame).
    audio_next_dts: u64,
    /// Last seq per stream (wire format v2: seq is per stream).
    last_seq: [Option<u64>; 2],
    next_segment: u32,
    segments: VecDeque<Segment>,
}

#[derive(Clone)]
struct Segment {
    id: u32,
    duration: f32,
    parts: Vec<Part>,
}

#[derive(Clone)]
struct Part {
    bytes: Bytes,
    duration: f32,
    independent: bool,
}

impl LiveState {
    #[cfg(test)]
    pub fn new() -> Arc<Self> {
        Self::with_low_latency(false)
    }

    pub fn with_low_latency(low_latency: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(LiveInner::default()),
            low_latency,
            updated: watch::channel(()).0,
        })
    }

    /// Installs validated configuration, resetting playback on an epoch change.
    pub fn set_session(&self, epoch: u64, header: Option<&StreamHeader>) -> Result<()> {
        let playback = match header {
            Some(header) => Playback::WaitingForKeyframe(VideoConfig::new(header)?),
            None => Playback::Synthetic,
        };
        let mut inner = self.inner.lock().expect("playback lock poisoned");
        if inner.epoch == epoch && !matches!(inner.playback, Playback::Unconfigured) {
            anyhow::ensure!(
                inner.playback.config().map(|c| &c.header) == header,
                "codec configuration changed without a new epoch"
            );
            return Ok(());
        }
        inner.reset_timeline();
        inner.epoch = epoch;
        inner.playback = playback;
        self.updated.send_replace(());
        Ok(())
    }

    #[cfg(test)]
    fn set_header(&self, header: StreamHeader) -> Result<()> {
        self.set_session(0, Some(&header))
    }

    fn push_video(&self, avcc: Bytes, seq: u64, is_idr: bool, ts_ms: u64, epoch: u64) {
        let mut inner = self.inner.lock().expect("playback lock poisoned");
        if inner.epoch != epoch {
            return;
        }
        let Some(fps) = inner.playback.config().map(|c| u64::from(c.header.fps)) else {
            return;
        };
        if inner.last_seq[0].is_some_and(|last| seq <= last) {
            return;
        }
        let gap = inner.last_seq[0].is_some_and(|last| last.checked_add(1) != Some(seq));
        let invalid_clock = inner.playback.origin_ms().is_some_and(|origin| {
            let dts = ts_ms.saturating_sub(origin).saturating_mul(90);
            let last = inner.pending.last_video_dts;
            dts <= last || dts - last > MAX_PENDING_SECONDS * u64::from(TIMESCALE)
        });
        let too_large = inner.pending_bytes.saturating_add(avcc.len()) > MAX_PENDING_BYTES
            || inner.video_count >= fps * MAX_PENDING_SECONDS;
        if gap || invalid_clock || too_large {
            warn!(
                gap,
                invalid_clock, too_large, "resetting playback at next keyframe"
            );
            inner.reset_timeline();
            self.updated.send_replace(());
        }
        if is_idr {
            inner.playback.start_at_keyframe(ts_ms);
        }
        let Some(origin) = inner.playback.origin_ms() else {
            return;
        };
        let dts = ts_ms.saturating_sub(origin).saturating_mul(90);
        let segment_start = *inner.segment_start.get_or_insert(dts);
        let end_segment = is_idr && dts - segment_start >= u64::from(TIMESCALE);
        let frames_per_part = (fps * PART_MS).div_ceil(1000);
        let pending = &mut inner.pending;
        // The next timestamp fixes the previous sample's exact duration.
        if let Some((duration, _)) = pending.video.last_mut() {
            *duration = (dts - pending.last_video_dts) as u32;
        }
        let end_part = !pending.video.is_empty()
            && (is_idr
                || pending.video.len() as u64 >= frames_per_part
                || dts - pending.video_start >= PART_MS * 2 * 90);
        if end_segment || self.low_latency && end_part {
            // Only the segmenter submits samples. Let HTTP clients read the
            // previous parts while the writer builds this one outside the lock.
            let discontinuity = inner.discontinuities;
            let sequence = inner.next_fragment;
            let mut pending = std::mem::take(&mut inner.pending);
            drop(inner);
            let part = pending.mux(sequence, dts);
            inner = self.inner.lock().expect("playback lock poisoned");
            if inner.epoch != epoch || inner.discontinuities != discontinuity {
                return;
            }
            inner.pending = pending;
            inner.next_fragment = inner.next_fragment.wrapping_add(1);
            if let Some(sender) = &inner.live {
                let _ = sender.send(part.bytes.clone());
            }
            inner.parts.push(part);
            if end_segment {
                inner.finish_segment(dts, segment_start);
            }
            self.updated.send_replace(());
        }
        if inner.pending.video.is_empty() {
            inner.pending.independent = is_idr;
            inner.pending.video_start = dts;
        }
        inner.pending.last_video_dts = dts;
        inner.video_count += 1;
        inner.last_seq[0] = Some(seq);
        inner.pending_bytes += avcc.len();
        inner.pending.video.push((0, avcc));
    }

    fn push_audio(&self, sample: Bytes, seq: u64, ts_ms: u64, epoch: u64) {
        let mut inner = self.inner.lock().expect("playback lock poisoned");
        if inner.epoch != epoch {
            return;
        }
        let Playback::Active {
            config,
            origin_ms: origin,
        } = &inner.playback
        else {
            return;
        };
        let Some(rate) = config
            .header
            .audio
            .as_ref()
            .map(|a| u64::from(a.sample_rate))
        else {
            return;
        };
        let origin = *origin;
        if ts_ms < origin || inner.last_seq[1].is_some_and(|last| seq <= last) {
            return;
        }
        let source_dts = ts_ms.saturating_sub(origin).saturating_mul(rate) / 1000;
        let gap = inner.last_seq[1].is_some_and(|last| last.checked_add(1) != Some(seq));
        let clock_jump =
            inner.last_seq[1].is_some() && source_dts.abs_diff(inner.audio_next_dts) > rate / 10;
        if gap
            || clock_jump
            || inner.pending_bytes.saturating_add(sample.len()) > MAX_PENDING_BYTES
            || inner.audio_count >= rate * MAX_PENDING_SECONDS / 1024
        {
            inner.reset_timeline();
            self.updated.send_replace(());
            return;
        }
        if inner.last_seq[1].is_none() {
            inner.audio_next_dts = source_dts;
        }
        if inner.pending.audio.is_empty() {
            inner.pending.audio_start = inner.audio_next_dts;
        }
        inner.audio_next_dts += 1024;
        inner.last_seq[1] = Some(seq);
        inner.audio_count += 1;
        inner.pending_bytes += sample.len();
        inner.pending.audio.push((1024, sample));
    }

    fn playlist(&self) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        inner.playback.config()?;
        let first = inner.segments.front()?.id;
        let target_duration = inner
            .segments
            .iter()
            .map(|segment| segment.duration.ceil() as u32)
            .max()
            .unwrap_or(1)
            .max(1);
        let epoch = inner.epoch;
        let discontinuities = inner.discontinuities;
        let mut out = format!(
            "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{target_duration}\n#EXT-X-MEDIA-SEQUENCE:{first}\n#EXT-X-DISCONTINUITY-SEQUENCE:{discontinuities}\n#EXT-X-MAP:URI=\"/init/{epoch}.mp4\"\n"
        );
        for &Segment {
            id: n,
            duration: secs,
            ..
        } in &inner.segments
        {
            out.push_str(&format!("#EXTINF:{secs:.3},\n/seg/{n}.m4s\n"));
        }
        Some(out)
    }

    #[cfg(test)]
    fn init_segment(&self) -> Option<Bytes> {
        self.inner
            .lock()
            .unwrap()
            .playback
            .config()
            .map(|c| c.init.clone())
    }

    fn segment(&self, n: u32) -> Option<Segment> {
        self.inner
            .lock()
            .unwrap()
            .segments
            .iter()
            .find(|segment| segment.id == n)
            .cloned()
    }
}

impl LiveInner {
    fn reset_timeline(&mut self) {
        self.playback = match std::mem::take(&mut self.playback) {
            Playback::Active { config, .. } => {
                self.discontinuities += 1;
                Playback::WaitingForKeyframe(config)
            }
            other => other,
        };
        // Invalidate partial URIs and end any live response on this timeline.
        if !self.parts.is_empty() {
            self.next_segment += 1;
        }
        self.live = None;
        self.parts.clear();
        self.segment_start = None;
        self.video_count = 0;
        self.audio_count = 0;
        self.pending_bytes = 0;
        self.audio_next_dts = 0;
        self.last_seq = [None; 2];
        self.pending = PendingPart::default();
        self.segments.clear();
    }

    fn finish_segment(&mut self, end: u64, start: u64) {
        self.segments.push_back(Segment {
            id: self.next_segment,
            duration: (end - start) as f32 / TIMESCALE as f32,
            parts: std::mem::take(&mut self.parts),
        });
        while self.segments.len() > WINDOW {
            self.segments.pop_front();
        }
        self.next_segment += 1;
        self.segment_start = Some(end);
        self.video_count = 0;
        self.audio_count = 0;
        self.pending_bytes = 0;
    }
}

/// Keep sample descriptors in muxer format and reuse their storage across cuts.
#[derive(Default)]
struct PendingPart {
    video_start: u64,
    last_video_dts: u64,
    audio_start: u64,
    video: Vec<(u32, Bytes)>,
    audio: Vec<(u32, Bytes)>,
    independent: bool,
}

impl PendingPart {
    fn mux(&mut self, sequence: u32, end: u64) -> Part {
        let video = TrackSamples {
            track_id: fmp4::VIDEO_TRACK_ID,
            base_dts: self.video_start,
            samples: &self.video,
        };
        let audio = (!self.audio.is_empty()).then_some(TrackSamples {
            track_id: fmp4::AUDIO_TRACK_ID,
            base_dts: self.audio_start,
            samples: &self.audio,
        });
        let bytes = fmp4::media_fragment(sequence, video, audio, self.independent);
        self.video.clear();
        self.audio.clear();
        Part {
            bytes,
            duration: (end - self.video_start) as f32 / TIMESCALE as f32,
            independent: self.independent,
        }
    }
}

/// Converts data-plane frames into segments. Subscribes to the node's
/// [`Distributor`], so it remuxes exactly what this node forwards.
pub async fn run_segmenter(state: Arc<LiveState>, distributor: Arc<Distributor>) {
    let mut rx = distributor.subscribe();
    let mut avcc = fmp4::AvccBuffer::default();
    loop {
        match rx.recv().await {
            Ok((epoch, wire)) => {
                let frame = match Frame::decode(wire) {
                    Ok(frame) => frame,
                    Err(err) => {
                        warn!("segmenter: undecodable frame: {err}");
                        continue;
                    }
                };
                match frame.stream {
                    Stream::Video => {
                        // One scan converts Annex B to AVCC and reports
                        // IDR-ness (the cut point).
                        let (sample, is_idr) = avcc.convert(&frame.payload);
                        state.push_video(sample, frame.seq, is_idr, frame.timestamp_ms, epoch);
                    }
                    Stream::Audio => {
                        state.push_audio(frame.payload, frame.seq, frame.timestamp_ms, epoch);
                    }
                }
            }
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(skipped, "segmenter lagged behind the data plane");
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}

/// Serves the player page, playlist, init segment, and media segments on
/// 127.0.0.1. Falls back to an ephemeral port if `port` is taken. Opens
/// the player page in a browser unless `no_open`. Runs until aborted or
/// the server fails.
pub async fn serve(state: Arc<LiveState>, port: u16, no_open: bool) -> Result<()> {
    let mut app = Router::new()
        .route("/", get(player))
        .route("/stream.m3u8", get(playlist))
        .route("/init/{name}", get(init))
        .route("/seg/{name}", get(segment));
    if state.low_latency {
        app = app.route("/live.mp4", get(live_mp4)).merge(llhls::routes());
    }
    let app = app.with_state(state);

    let listener = match TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
        Ok(listener) => listener,
        Err(err) => {
            warn!(
                port,
                "playback port unavailable ({err}), using an ephemeral port"
            );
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

/// Opens `url` with the platform browser (best effort).
fn open_browser(url: &str) {
    if let Err(err) = open::that_detached(url) {
        warn!("could not open browser ({err}); open {url} manually");
    }
}

async fn player(State(state): State<Arc<LiveState>>) -> Html<String> {
    Html(PLAYER_HTML.replace("INDRA_LOW_LATENCY", &state.low_latency.to_string()))
}

/// Snapshot and subscribe under one lock so no fragment is missed or sent
/// twice at the replay/live boundary. A fresh HTTP request starts a new MSE
/// timeline after a reset, codec change or client overrun.
async fn live_mp4(State(state): State<Arc<LiveState>>) -> Response {
    let mut inner = state.inner.lock().unwrap();
    let Some(config) = inner.playback.config() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let sps = &config.header.sps;
    let audio = if config.header.audio.is_some() {
        ",mp4a.40.2"
    } else {
        ""
    };
    let mime = format!(
        r#"video/mp4; codecs="avc1.{:02x}{:02x}{:02x}{audio}""#,
        sps[1], sps[2], sps[3]
    );
    let mut start = vec![config.init.clone()];
    if let Some(index) = inner.parts.iter().rposition(|part| part.independent) {
        start.extend(inner.parts[index..].iter().map(|part| part.bytes.clone()));
    }
    let rx = inner
        .live
        .get_or_insert_with(|| broadcast::channel(LIVE_QUEUE).0)
        .subscribe();
    drop(inner);
    let body = stream::unfold((start.into_iter(), rx), |(mut replay, mut rx)| async move {
        if rx.is_closed() || rx.len() > LIVE_QUEUE {
            return None;
        }
        let bytes = match replay.next() {
            Some(bytes) => bytes,
            None => rx.recv().await.ok()?,
        };
        Some((Ok::<_, Infallible>(bytes), (replay, rx)))
    });
    (
        [
            (header::CONTENT_TYPE, mime.as_str()),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Body::from_stream(body),
    )
        .into_response()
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

async fn init(State(state): State<Arc<LiveState>>, Path(name): Path<String>) -> Response {
    let epoch = name
        .strip_suffix(".mp4")
        .and_then(|s| s.parse::<u64>().ok());
    let init = {
        let inner = state.inner.lock().expect("playback lock poisoned");
        if epoch != Some(inner.epoch) {
            return StatusCode::NOT_FOUND.into_response();
        }
        inner.playback.config().map(|c| c.init.clone())
    };
    match init {
        Some(bytes) => ([(header::CONTENT_TYPE, "video/mp4")], bytes).into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn segment(State(state): State<Arc<LiveState>>, Path(name): Path<String>) -> Response {
    // Route is /seg/{name}; the HLS URIs carry a .m4s suffix.
    let n: Option<u32> = name.strip_suffix(".m4s").and_then(|n| n.parse().ok());
    match n.and_then(|n| state.segment(n)) {
        Some(segment) => {
            // Ordinary HLS has one fragment. Low latency uses the same bytes
            // for the live stream, its parts, and the complete HLS segment.
            let body = if segment.parts.len() == 1 {
                Body::from(segment.parts[0].bytes.clone())
            } else {
                Body::from_stream(
                    stream::iter(segment.parts).map(|part| Ok::<_, Infallible>(part.bytes)),
                )
            };
            ([(header::CONTENT_TYPE, "video/mp4")], body).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use indra_core::stream::{AudioConfig, Codec};

    const SPS: &[u8] = &[
        0x67, 0x64, 0x00, 0x0d, 0xac, 0xb2, 0x02, 0x83, 0xf6, 0x02, 0x20, 0x00, 0x00, 0x03, 0x00,
        0x20, 0x00, 0x00, 0x07, 0x91, 0xe2, 0x85, 0x49,
    ];
    const PPS: &[u8] = &[0x68, 0xeb, 0xc3, 0xcb, 0x22, 0xc0];

    pub(super) fn current_header(state: &LiveState) -> StreamHeader {
        let inner = state.inner.lock().unwrap();
        inner.playback.config().unwrap().header.clone()
    }

    pub(super) fn state_with_header(fps: u32) -> Arc<LiveState> {
        let state = LiveState::new();
        state
            .set_header(StreamHeader {
                codec: Codec::H264,
                sps: SPS.to_vec(),
                pps: PPS.to_vec(),
                fps,
                audio: None,
            })
            .unwrap();
        state
    }

    fn state_with_av_header(fps: u32) -> Arc<LiveState> {
        let state = LiveState::new();
        state
            .set_header(StreamHeader {
                codec: Codec::H264,
                sps: SPS.to_vec(),
                pps: PPS.to_vec(),
                fps,
                audio: Some(AudioConfig {
                    asc: vec![0x11, 0x90],
                    sample_rate: 48_000,
                    channels: 2,
                }),
            })
            .unwrap();
        state
    }

    fn au(byte: u8) -> Bytes {
        Bytes::from(vec![0, 0, 0, 2, 0x41, byte])
    }

    /// Timestamp for frame `i` at `fps` (ms); stands in for source PTS.
    fn ts(i: u64, fps: u64) -> u64 {
        i * 1000 / fps
    }

    #[test]
    fn segments_cut_at_keyframes_and_window_slides() {
        let state = state_with_header(2);
        // AUs before the first keyframe are dropped: no output yet.
        state.push_video(au(0), 0, false, ts(0, 2), 0);
        state.push_video(au(1), 1, false, ts(1, 2), 0);
        assert!(state.playlist().is_none());

        // From seq 2 on, every 4th AU is an IDR. With fps=2, each IDR
        // cuts once pending >= 2 → segments of 4 AUs starting with IDR.
        for i in 2..26u64 {
            state.push_video(au(i as u8), i, i % 4 == 2, ts(i, 2), 0);
        }
        // IDRs at 2,6,10,14,18,22 → segments [2-5],[6-9],[10-13],[14-17],
        // [18-21] = 5 complete segments, [22-25] pending.
        let inner = state.inner.lock().unwrap();
        assert_eq!(inner.segments.len(), 5);
        assert_eq!(inner.pending.video.len(), 4);
        // Each segment spans 4 AUs = 2 s at fps 2.
        assert!(inner.segments.iter().all(|seg| seg.duration == 2.0));
        drop(inner);

        let playlist = state.playlist().unwrap();
        assert!(playlist.contains("#EXT-X-MAP:URI=\"/init/0.mp4\""));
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
            state.push_video(au(i as u8), i, true, ts(i, 1), 0);
        }
        let playlist = state.playlist().unwrap();
        assert!(playlist.contains("#EXT-X-MEDIA-SEQUENCE:3\n"));
        assert!(!playlist.contains("/seg/2.m4s"));
        assert!(playlist.contains("/seg/8.m4s"));
        assert!(state.segment(2).is_none());
        assert!(state.segment(8).is_some());
    }

    #[test]
    fn video_loss_starts_a_discontinuity_at_next_idr() {
        let state = state_with_header(2);
        state.push_video(au(1), 0, true, 0, 0);
        state.push_video(au(1), 0, false, 0, 0);
        state.push_video(au(2), 3, false, 1500, 0);
        assert!(state.inner.lock().unwrap().pending.video.is_empty());
        state.push_video(au(3), 4, true, 2000, 0);
        state.push_video(au(4), 5, false, 2500, 0);
        state.push_video(au(5), 6, true, 3000, 0);
        assert!(
            state
                .playlist()
                .unwrap()
                .contains("#EXT-X-DISCONTINUITY-SEQUENCE:1")
        );
        assert_eq!(state.inner.lock().unwrap().segments[0].duration, 1.0);
    }

    #[test]
    fn audio_samples_ride_video_segments() {
        let state = state_with_av_header(2);
        // Audio before the first video AU is dropped.
        state.push_audio(Bytes::from_static(b"a0"), 0, 0, 0);
        // First IDR at t=0, then AUs; audio frames arrive interleaved.
        state.push_video(au(1), 0, true, 0, 0);
        state.push_audio(Bytes::from_static(b"a1"), 1, 100, 0);
        state.push_video(au(2), 1, false, 500, 0);
        state.push_audio(Bytes::from_static(b"a2"), 2, 121, 0);
        state.push_video(au(3), 2, true, 1000, 0); // IDR → cut segment 0
        state.push_audio(Bytes::from_static(b"a3"), 3, 142, 0);

        let inner = state.inner.lock().unwrap();
        assert_eq!(inner.segments.len(), 1);
        // Pre-IDR audio is dropped. The first two accepted samples are
        // included in segment 0; the sample after the cut remains pending.
        assert_eq!(inner.pending.audio.len(), 1);
        assert_eq!(inner.pending.audio[0].1.as_ref(), b"a3");
        drop(inner);

        // The segment must contain two trafs (audio track present).
        let seg = &state.segment(0).unwrap().parts[0].bytes;
        let traf_count = seg.windows(4).filter(|w| *w == b"traf").count();
        assert_eq!(traf_count, 2);
        // The mdat carries audio samples a1 and a2.
        assert!(seg.windows(2).any(|w| w == b"a1"));
        assert!(seg.windows(2).any(|w| w == b"a2"));
        assert!(!seg.windows(2).any(|w| w == b"a0"));
    }

    #[test]
    fn no_output_before_codec_config() {
        let state = LiveState::new();
        state.push_video(au(1), 0, true, 0, 0);
        state.push_audio(Bytes::from_static(b"a"), 0, 0, 0);
        assert!(state.playlist().is_none());
        assert!(state.init_segment().is_none());
    }

    #[tokio::test]
    async fn live_http_replays_from_last_idr_then_streams_one_timeline() {
        let state = LiveState::with_low_latency(true);
        assert_eq!(
            live_mp4(State(state.clone())).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let header = current_header(&state_with_header(10));
        state.set_header(header.clone()).unwrap();
        for i in 0..10 {
            state.push_video(au(i as u8), i, i % 5 == 0, ts(i, 10), 0);
        }
        assert!(state.playlist().is_none());
        let response = live_mp4(State(state.clone())).await;
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            r#"video/mp4; codecs="avc1.64000d""#
        );
        let mut stream = response.into_body().into_data_stream();
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            state.init_segment().unwrap()
        );
        state.set_session(0, Some(&header)).unwrap();
        state.push_video(au(10), 10, true, 1000, 0);
        for index in 5..10 {
            let bytes = stream.next().await.unwrap().unwrap();
            assert_eq!(traf_timings(&bytes), vec![(1, index * 9000, 9000)]);
        }
        // Discard a queued old fragment when the publisher changes.
        state.push_video(au(11), 11, false, 1100, 0);
        state.set_session(1, Some(&header)).unwrap();
        assert!(stream.next().await.is_none());
        let inner = state.inner.lock().unwrap();
        assert!(inner.parts.is_empty());
        assert!(inner.segments.is_empty());
        assert_eq!(inner.next_segment, 2);
    }

    #[tokio::test]
    async fn slow_clients_and_lost_video_end_the_live_response() {
        let state = LiveState::with_low_latency(true);
        state
            .set_header(current_header(&state_with_header(10)))
            .unwrap();
        let mut slow = live_mp4(State(state.clone()))
            .await
            .into_body()
            .into_data_stream();
        for i in 0..=LIVE_QUEUE as u64 + 1 {
            state.push_video(au(i as u8), i, i == 0, ts(i, 10), 0);
        }
        assert!(slow.next().await.is_none());
        let mut fresh = live_mp4(State(state.clone()))
            .await
            .into_body()
            .into_data_stream();
        assert_eq!(
            fresh.next().await.unwrap().unwrap(),
            state.init_segment().unwrap()
        );
        state.push_video(au(42), 42, false, 4200, 0);
        assert!(fresh.next().await.is_none());
        assert!(state.inner.lock().unwrap().parts.is_empty());
    }

    #[tokio::test]
    async fn live_parts_share_bytes_and_timing_with_complete_hls_segment() {
        let state = LiveState::with_low_latency(true);
        state
            .set_header(current_header(&state_with_av_header(30)))
            .unwrap();
        let response = live_mp4(State(state.clone())).await;
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            r#"video/mp4; codecs="avc1.64000d,mp4a.40.2""#
        );
        let mut stream = response.into_body().into_data_stream();
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            state.init_segment().unwrap()
        );
        let mut audio_seq = 0;
        let mut audio_dts = 0;
        let mut parts = Vec::new();
        for i in 0..=30 {
            state.push_video(au(i as u8), i, i % 30 == 0, ts(i, 30), 0);
            if i > 0 && i % 3 == 0 {
                let bytes = stream.next().await.unwrap().unwrap();
                let timings = traf_timings(&bytes);
                assert!(timings.contains(&(1, (i - 3) * 3000, 9000)));
                let audio = timings.iter().find(|(id, _, _)| *id == 2).unwrap();
                assert_eq!(audio.1, audio_dts);
                audio_dts += audio.2;
                assert_eq!(audio_dts, audio_seq * 1024);
                parts.push(bytes);
            }
            while audio_seq * 1024 * 1000 / 48_000 < ts(i + 1, 30) {
                state.push_audio(
                    Bytes::from_static(b"aac"),
                    audio_seq,
                    audio_seq * 1024 * 1000 / 48_000,
                    0,
                );
                audio_seq += 1;
            }
        }
        let full = state.segment(0).unwrap();
        assert_eq!(full.parts.len(), 10);
        for (i, part) in full.parts.iter().enumerate() {
            assert_eq!(part.bytes.as_ptr(), parts[i].as_ptr());
            assert_eq!(part.independent, i == 0);
            assert_eq!(part.duration, 0.1);
        }
        let response = segment(State(state.clone()), Path("0.m4s".to_string())).await;
        let body = axum::body::to_bytes(response.into_body(), MAX_PENDING_BYTES)
            .await
            .unwrap();
        assert_eq!(body, parts.concat());
        assert!(state.playlist().unwrap().contains("#EXTINF:1.000,"));
    }

    // --- timeline determinism (the bufferNudgeOnStall fix) -------------------

    /// Walks a segment's moof and returns (`track_id`, tfdt, duration sum)
    /// per traf.
    fn traf_timings(seg: &[u8]) -> Vec<(u32, u64, u64)> {
        fn boxes(data: &[u8]) -> Vec<([u8; 4], std::ops::Range<usize>)> {
            let mut out = Vec::new();
            let mut pos = 0;
            while pos + 8 <= data.len() {
                let size = u32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
                out.push((
                    data[pos + 4..pos + 8].try_into().unwrap(),
                    pos + 8..pos + size,
                ));
                pos += size;
            }
            out
        }
        fn find<'a>(data: &'a [u8], name: &[u8; 4]) -> Option<&'a [u8]> {
            boxes(data)
                .into_iter()
                .find(|(n, _)| n == name)
                .map(|(_, r)| &data[r])
        }
        let moof = find(seg, b"moof").unwrap();
        boxes(moof)
            .into_iter()
            .filter(|(n, _)| n == b"traf")
            .map(|(_, r)| {
                let traf = &moof[r];
                let tfhd = find(traf, b"tfhd").unwrap();
                let track_id = u32::from_be_bytes(tfhd[4..8].try_into().unwrap());
                let tfdt = find(traf, b"tfdt").unwrap();
                let base = u64::from_be_bytes(tfdt[4..12].try_into().unwrap());
                let trun = find(traf, b"trun").unwrap();
                let count = u32::from_be_bytes(trun[4..8].try_into().unwrap()) as usize;
                let start = if trun[3] & 4 != 0 { 16 } else { 12 };
                let mut sum = 0u64;
                for i in 0..count {
                    let offset = start + i * 8;
                    sum += u64::from(u32::from_be_bytes(
                        trun[offset..offset + 4].try_into().unwrap(),
                    ));
                }
                (track_id, base, sum)
            })
            .collect()
    }

    #[test]
    fn source_timestamps_determine_video_duration() {
        let state = state_with_header(3);
        for (i, timestamp) in [0, 333, 667, 1000, 1333, 1667, 2000]
            .into_iter()
            .enumerate()
        {
            state.push_video(au(i as u8), i as u64, i % 3 == 0, timestamp, 0);
        }
        let first = traf_timings(&state.segment(0).unwrap().parts[0].bytes);
        let second = traf_timings(&state.segment(1).unwrap().parts[0].bytes);
        assert_eq!(first[0], (1, 0, 90_000));
        assert_eq!(second[0], (1, 90_000, 90_000));
    }

    #[test]
    fn audio_44100_clock_is_exact_and_preserves_initial_offset() {
        let state = LiveState::new();
        state
            .set_header(StreamHeader {
                codec: Codec::H264,
                sps: SPS.to_vec(),
                pps: PPS.to_vec(),
                fps: 1,
                audio: Some(AudioConfig {
                    asc: vec![0x12, 0x10],
                    sample_rate: 44_100,
                    channels: 2,
                }),
            })
            .unwrap();
        state.push_video(au(0), 0, true, 0, 0);
        for seq in 0..44_100u64 {
            let ts = 100 + seq * 1024 * 1000 / 44_100;
            let vseq = ts / 1000;
            if state.inner.lock().unwrap().last_seq[0] != Some(vseq) {
                state.push_video(au(0), vseq, true, vseq * 1000, 0);
            }
            state.push_audio(Bytes::from_static(b"aac"), seq, ts, 0);
        }
        assert_eq!(
            state.inner.lock().unwrap().audio_next_dts,
            4410 + 44100 * 1024
        );
        let inner = state.inner.lock().unwrap();
        for segment in &inner.segments {
            let audio = traf_timings(&segment.parts[0].bytes)
                .into_iter()
                .find(|(id, _, _)| *id == 2)
                .unwrap();
            assert_eq!(audio.2 % 1024, 0);
        }
    }

    #[test]
    fn invalid_metadata_is_rejected_without_poisoning_state() {
        let state = state_with_av_header(30);
        let valid = current_header(&state);
        for bad in [
            StreamHeader {
                sps: vec![],
                ..valid.clone()
            },
            StreamHeader {
                fps: 0,
                ..valid.clone()
            },
            StreamHeader {
                audio: Some(AudioConfig {
                    asc: vec![0x11, 0x90],
                    sample_rate: 0,
                    channels: 2,
                }),
                ..valid.clone()
            },
        ] {
            assert!(state.set_session(1, Some(&bad)).is_err());
            assert_eq!(current_header(&state), valid);
        }
    }

    #[test]
    fn same_epoch_reconnect_preserves_playback_and_rejects_type_changes() {
        let state = state_with_header(1);
        let header = current_header(&state);
        state.push_video(au(1), 0, true, 0, 0);
        state.push_video(au(2), 1, true, 1000, 0);
        let playlist = state.playlist().unwrap();
        state.set_session(0, Some(&header)).unwrap();
        assert!(state.set_session(0, None).is_err());
        assert_eq!(state.playlist(), Some(playlist));
        state.set_session(1, None).unwrap();
        assert!(state.init_segment().is_none());
        assert!(state.playlist().is_none());
        assert!(state.set_session(1, Some(&header)).is_err());
        state.set_session(2, Some(&header)).unwrap();
        state.push_video(au(3), 2, false, 2000, 2);
        assert!(matches!(
            state.inner.lock().unwrap().playback,
            Playback::WaitingForKeyframe(_)
        ));
    }

    #[test]
    fn epoch_change_resets_dedupe_and_versions_initialization() {
        let state = state_with_header(1);
        state.push_video(au(0), 500, true, 500_000, 0);
        state.push_video(au(0), 501, true, 501_000, 0);
        let header = current_header(&state);
        state.set_session(2, Some(&header)).unwrap();
        state.push_video(au(0), 502, true, 502_000, 0); // queued old epoch
        assert!(state.inner.lock().unwrap().pending.video.is_empty());
        state.push_video(au(0), 0, true, 0, 2);
        state.push_video(au(0), 1, true, 1000, 2);
        assert!(state.segment(0).is_none());
        let playlist = state.playlist().unwrap();
        assert!(playlist.contains("/init/2.mp4"));
        assert!(playlist.contains("#EXT-X-MEDIA-SEQUENCE:1"));
        assert!(playlist.contains("#EXT-X-DISCONTINUITY-SEQUENCE:1"));
    }

    #[test]
    fn missing_keyframes_cannot_grow_pending_video_forever() {
        for low_latency in [false, true] {
            let state = LiveState::with_low_latency(low_latency);
            state
                .set_header(current_header(&state_with_header(1)))
                .unwrap();
            for seq in 0..100 {
                state.push_video(au(0), seq, seq == 0, seq * 1000, 0);
            }
            let inner = state.inner.lock().unwrap();
            assert!(inner.pending.video.is_empty());
            assert!(inner.parts.is_empty());
        }
    }
}
