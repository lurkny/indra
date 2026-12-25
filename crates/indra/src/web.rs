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

use std::collections::VecDeque;
use std::convert::Infallible;
use std::mem;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{Context, Result};
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing;
use bytes::Bytes;
use n0_future::stream;
use tokio::net::TcpListener;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tracing::{info, warn};

use indra_core::stream::{Frame, Stream, StreamHeader};

use crate::annexb;
use crate::data_plane::Distributor;
use crate::fmp4::{self, AudioTrackInfo, AvccBuffer, TIMESCALE, TrackSamples};

/// Default port for the local HTTP player.
pub const DEFAULT_PORT: u16 = 8800;

/// Segments kept in the sliding playlist window.
const WINDOW: usize = 6;
const PART_MS: u64 = 100;
const VIDEO_TICKS_PER_MS: u64 = TIMESCALE as u64 / 1000;
const AAC_FRAME_TICKS: u32 = 1024;
/// Disconnect a local client that falls behind by this many fragments.
const LIVE_QUEUE: usize = 8;
const MAX_PENDING_BYTES: usize = 32 * 1024 * 1024;
const MAX_PENDING_SECONDS: u64 = 10;

const PLAYER_HTML: &str = include_str!("player.html");

/// Codec settings and media shared by the segmenter and local HTTP clients.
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
    fn try_new(header: &StreamHeader) -> Result<Self> {
        header.validate()?;
        annexb::warn_if_browser_incompatible(&header.sps);
        let (width, height) =
            annexb::parse_sps_dimensions(&header.sps).context("invalid SPS dimensions")?;
        let dimensions = 1..=u32::from(u16::MAX);
        anyhow::ensure!(
            dimensions.contains(&width) && dimensions.contains(&height),
            "unsupported video dimensions"
        );
        let audio = header.audio.as_ref().map(|audio| AudioTrackInfo {
            asc: &audio.asc,
            sample_rate: audio.sample_rate,
            channels: audio.channels,
        });
        let init = fmp4::init_segment(&header.sps, &header.pps, width, height, audio)?;
        Ok(Self {
            header: header.clone(),
            init,
        })
    }

    fn frames_per_part(&self) -> u64 {
        (u64::from(self.header.fps) * PART_MS).div_ceil(1000)
    }

    fn start_at_keyframe(self, origin_ms: u64) -> ActivePlayback {
        ActivePlayback {
            config: self,
            origin_ms,
            segment: SegmentProgress::default(),
            pending: PendingPart::default(),
            audio_next_dts: 0,
            last_seq: [None; 2],
        }
    }

    fn content_type(&self) -> String {
        let sps = &self.header.sps;
        let audio = if self.header.audio.is_some() {
            ",mp4a.40.2"
        } else {
            ""
        };
        format!(
            r#"video/mp4; codecs="avc1.{:02x}{:02x}{:02x}{audio}""#,
            sps[1], sps[2], sps[3]
        )
    }
}

/// The session can change while the segmenter is outside the playback lock.
/// Only the active state owns a clock or accepts samples.
#[derive(Default)]
enum Playback {
    #[default]
    Unconfigured,
    Synthetic,
    WaitingForKeyframe(VideoConfig),
    Active(ActivePlayback),
}

impl Playback {
    fn config(&self) -> Option<&VideoConfig> {
        match self {
            Self::WaitingForKeyframe(config) => Some(config),
            Self::Active(active) => Some(&active.config),
            Self::Unconfigured | Self::Synthetic => None,
        }
    }

    fn on_keyframe(&mut self, ts_ms: u64) {
        *self = match mem::take(self) {
            Self::WaitingForKeyframe(config) => Self::Active(config.start_at_keyframe(ts_ms)),
            other => other,
        };
    }

    fn active_mut(&mut self) -> Option<&mut ActivePlayback> {
        match self {
            Self::Active(active) => Some(active),
            _ => None,
        }
    }
}

struct ActivePlayback {
    config: VideoConfig,
    origin_ms: u64,
    segment: SegmentProgress,
    pending: PendingPart,
    /// Next audio DTS in native sample-rate ticks (1024 per AAC frame).
    audio_next_dts: u64,
    last_seq: [Option<u64>; 2],
}

/// Bounds cover the whole segment, including already published parts.
#[derive(Default)]
struct SegmentProgress {
    start: u64,
    bytes: usize,
    video_count: u64,
    audio_count: u64,
}

enum SampleAction {
    Accept(u64),
    Ignore,
    Reset,
}

impl ActivePlayback {
    fn video_dts(&self, timestamp_ms: u64) -> u64 {
        timestamp_ms
            .saturating_sub(self.origin_ms)
            .saturating_mul(VIDEO_TICKS_PER_MS)
    }

    fn check_sample(&self, stream: Stream, seq: u64, len: usize, ts_ms: u64) -> SampleAction {
        let last = self.last_seq[stream as usize];
        if last.is_some_and(|last| seq <= last) {
            return SampleAction::Ignore;
        }
        let (dts, invalid_clock, at_limit) = match stream {
            Stream::Video => {
                let dts = self.video_dts(ts_ms);
                let previous = self.pending.last_video_dts;
                let fps = u64::from(self.config.header.fps);
                (
                    dts,
                    dts <= previous || dts - previous > MAX_PENDING_SECONDS * u64::from(TIMESCALE),
                    self.segment.video_count >= fps * MAX_PENDING_SECONDS,
                )
            }
            Stream::Audio => {
                let (Some(audio), Some(elapsed)) =
                    (&self.config.header.audio, ts_ms.checked_sub(self.origin_ms))
                else {
                    return SampleAction::Ignore;
                };
                let rate = u64::from(audio.sample_rate);
                let source_dts = elapsed.saturating_mul(rate) / 1000;
                (
                    if last.is_some() {
                        self.audio_next_dts
                    } else {
                        source_dts
                    },
                    last.is_some() && source_dts.abs_diff(self.audio_next_dts) > rate / 10,
                    self.segment.audio_count
                        >= rate * MAX_PENDING_SECONDS / u64::from(AAC_FRAME_TICKS),
                )
            }
        };
        let gap = last.is_some_and(|last| last.checked_add(1) != Some(seq));
        let too_large = at_limit || self.segment.bytes.saturating_add(len) > MAX_PENDING_BYTES;
        if gap || invalid_clock || too_large {
            warn!(
                ?stream,
                gap, invalid_clock, too_large, "resetting playback at next keyframe"
            );
            SampleAction::Reset
        } else {
            SampleAction::Accept(dts)
        }
    }

    fn append_video(&mut self, avcc: Bytes, seq: u64, is_idr: bool, dts: u64) {
        if self.pending.video.is_empty() {
            self.pending.independent = is_idr;
            self.pending.video_start = dts;
        }
        self.pending.last_video_dts = dts;
        self.segment.video_count += 1;
        self.last_seq[Stream::Video as usize] = Some(seq);
        self.segment.bytes += avcc.len();
        self.pending.video.push((0, avcc));
    }

    fn append_audio(&mut self, sample: Bytes, seq: u64, dts: u64) {
        if self.pending.audio.is_empty() {
            self.pending.audio_start = dts;
        }
        self.audio_next_dts = dts + u64::from(AAC_FRAME_TICKS);
        self.last_seq[Stream::Audio as usize] = Some(seq);
        self.segment.audio_count += 1;
        self.segment.bytes += sample.len();
        self.pending.audio.push((AAC_FRAME_TICKS, sample));
    }
}

#[derive(Default)]
struct LiveInner {
    epoch: u64,
    discontinuities: u64,
    playback: Playback,
    next_fragment: u32,
    parts: Vec<Part>,
    live: Option<broadcast::Sender<Bytes>>,
    next_segment: u32,
    segments: VecDeque<Segment>,
}

#[derive(Clone)]
struct Segment {
    id: u32,
    duration: f32,
    parts: Vec<Part>,
}

impl Segment {
    fn append_to_playlist(&self, out: &mut String) {
        use std::fmt::Write as _;

        writeln!(out, "#EXTINF:{:.3},\n/seg/{}.m4s", self.duration, self.id)
            .expect("writing to a String cannot fail");
    }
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

    /// Enables short fragments and the live MP4 endpoint when `low_latency` is set.
    pub fn with_low_latency(low_latency: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(LiveInner::default()),
            low_latency,
            updated: watch::channel(()).0,
        })
    }

    fn lock(&self) -> MutexGuard<'_, LiveInner> {
        self.inner.lock().expect("playback lock poisoned")
    }

    /// Installs validated configuration, resetting playback on an epoch change.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid codec settings or a change within the same epoch.
    pub fn set_session(&self, epoch: u64, header: Option<&StreamHeader>) -> Result<()> {
        let playback = match header {
            Some(header) => Playback::WaitingForKeyframe(VideoConfig::try_new(header)?),
            None => Playback::Synthetic,
        };
        let mut inner = self.lock();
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

    fn push_video(&self, avcc: Bytes, seq: u64, is_idr: bool, ts_ms: u64, epoch: u64) {
        let mut inner = self.lock();
        if inner.epoch != epoch {
            return;
        }
        let dts = match &inner.playback {
            Playback::Active(active) => {
                match active.check_sample(Stream::Video, seq, avcc.len(), ts_ms) {
                    SampleAction::Ignore => return,
                    SampleAction::Reset => {
                        inner.reset_timeline();
                        self.updated.send_replace(());
                        0
                    }
                    SampleAction::Accept(dts) => dts,
                }
            }
            Playback::WaitingForKeyframe(_) => 0,
            Playback::Unconfigured | Playback::Synthetic => return,
        };
        if is_idr {
            inner.playback.on_keyframe(ts_ms);
        }
        let Some(mut active) = inner.playback.active_mut() else {
            return;
        };
        let segment_start = active.segment.start;
        let end_segment = is_idr && dts - segment_start >= u64::from(TIMESCALE);
        let frames_per_part = active.config.frames_per_part();
        let pending = &mut active.pending;
        // The next timestamp fixes the previous sample's exact duration.
        if let Some((duration, _)) = pending.video.last_mut() {
            *duration = (dts - pending.last_video_dts) as u32;
        }
        let end_part = !pending.video.is_empty()
            && (is_idr
                || pending.video.len() as u64 >= frames_per_part
                || dts - pending.video_start >= PART_MS * 2 * VIDEO_TICKS_PER_MS);
        if end_segment || self.low_latency && end_part {
            // Only the segmenter submits samples. Let HTTP clients read the
            // previous parts while the writer builds this one outside the lock.
            let mut pending = mem::take(pending);
            let discontinuity = inner.discontinuities;
            let sequence = inner.next_fragment;
            drop(inner);
            let part = pending.mux(sequence, dts);
            inner = self.lock();
            if inner.epoch != epoch || inner.discontinuities != discontinuity {
                return;
            }
            let Some(current) = inner.publish_part(part, pending, dts, end_segment) else {
                return;
            };
            active = current;
            self.updated.send_replace(());
        }
        active.append_video(avcc, seq, is_idr, dts);
    }

    fn push_audio(&self, sample: Bytes, seq: u64, ts_ms: u64, epoch: u64) {
        let mut inner = self.lock();
        if inner.epoch != epoch {
            return;
        }
        let Some(active) = inner.playback.active_mut() else {
            return;
        };
        match active.check_sample(Stream::Audio, seq, sample.len(), ts_ms) {
            SampleAction::Ignore => {}
            SampleAction::Reset => {
                inner.reset_timeline();
                self.updated.send_replace(());
            }
            SampleAction::Accept(dts) => active.append_audio(sample, seq, dts),
        }
    }

    fn playlist(&self) -> Option<String> {
        let inner = self.lock();
        inner.playback.config()?;
        let first = inner.segments.front()?.id;
        let target_duration = inner.target_duration_secs();
        let epoch = inner.epoch;
        let discontinuities = inner.discontinuities;
        let mut out = format!(
            "#EXTM3U\n\
             #EXT-X-VERSION:7\n\
             #EXT-X-TARGETDURATION:{target_duration}\n\
             #EXT-X-MEDIA-SEQUENCE:{first}\n\
             #EXT-X-DISCONTINUITY-SEQUENCE:{discontinuities}\n\
             #EXT-X-MAP:URI=\"/init/{epoch}.mp4\"\n"
        );
        for segment in &inner.segments {
            segment.append_to_playlist(&mut out);
        }
        Some(out)
    }

    #[cfg(test)]
    fn init_segment(&self) -> Option<Bytes> {
        self.lock()
            .playback
            .config()
            .map(|config| config.init.clone())
    }

    fn segment(&self, id: u32) -> Option<Segment> {
        self.lock().segment(id).cloned()
    }
}

impl LiveInner {
    fn segment(&self, id: u32) -> Option<&Segment> {
        self.segments.iter().find(|segment| segment.id == id)
    }

    /// Both HLS playlists use the longest complete segment, rounded up to whole seconds.
    fn target_duration_secs(&self) -> u64 {
        self.segments
            .iter()
            .map(|segment| segment.duration.ceil() as u64)
            .fold(1, u64::max)
    }

    fn reset_timeline(&mut self) {
        self.playback = match mem::take(&mut self.playback) {
            Playback::Active(active) => {
                self.discontinuities += 1;
                Playback::WaitingForKeyframe(active.config)
            }
            other => other,
        };
        // Invalidate partial URIs and end any live response on this timeline.
        if !self.parts.is_empty() {
            self.next_segment += 1;
        }
        self.live = None;
        self.parts.clear();
        self.segments.clear();
    }

    /// Commit a muxed part and return its now-empty sample buffers to the writer.
    fn publish_part(
        &mut self,
        part: Part,
        pending: PendingPart,
        end: u64,
        end_segment: bool,
    ) -> Option<&mut ActivePlayback> {
        let active = self.playback.active_mut()?;
        active.pending = pending;
        self.next_fragment = self.next_fragment.wrapping_add(1);
        if let Some(sender) = &self.live {
            let _ = sender.send(part.bytes.clone());
        }
        self.parts.push(part);
        if end_segment {
            self.segments.push_back(Segment {
                id: self.next_segment,
                duration: (end - active.segment.start) as f32 / TIMESCALE as f32,
                parts: mem::take(&mut self.parts),
            });
            while self.segments.len() > WINDOW {
                self.segments.pop_front();
            }
            self.next_segment += 1;
            active.segment = SegmentProgress {
                start: end,
                ..Default::default()
            };
        }
        Some(active)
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
    let mut avcc = AvccBuffer::default();
    loop {
        let (epoch, wire) = match rx.recv().await {
            Ok(message) => message,
            Err(RecvError::Lagged(skipped)) => {
                warn!(skipped, "segmenter lagged behind the data plane");
                continue;
            }
            Err(RecvError::Closed) => break,
        };
        let frame = match Frame::decode(wire) {
            Ok(frame) => frame,
            Err(err) => {
                warn!("segmenter: undecodable frame: {err}");
                continue;
            }
        };
        match frame.stream {
            Stream::Video => {
                let (sample, is_idr) = avcc.convert(&frame.payload);
                state.push_video(sample, frame.seq, is_idr, frame.timestamp_ms, epoch);
            }
            Stream::Audio => {
                state.push_audio(frame.payload, frame.seq, frame.timestamp_ms, epoch);
            }
        }
    }
}

/// Serves the player page, playlist, init segment, and media segments on
/// 127.0.0.1. Falls back to an ephemeral port if `port` is taken. Opens
/// the player page in a browser unless `no_open`.
///
/// # Errors
///
/// Returns an error if the listener cannot start, its address is unavailable,
/// or the HTTP server fails.
pub async fn serve(state: Arc<LiveState>, port: u16, no_open: bool) -> Result<()> {
    let mut app = Router::new()
        .route("/", routing::get(player))
        .route("/stream.m3u8", routing::get(playlist))
        .route("/init/{name}", routing::get(init))
        .route("/seg/{name}", routing::get(segment));
    if state.low_latency {
        app = app
            .route("/live.mp4", routing::get(live_mp4))
            .merge(llhls::routes());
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
    let mut inner = state.lock();
    let Some(config) = inner.playback.config() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let mime = config.content_type();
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
        let inner = state.lock();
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
    let id: Option<u32> = name.strip_suffix(".m4s").and_then(|id| id.parse().ok());
    let Some(segment) = id.and_then(|id| state.segment(id)) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // Ordinary HLS has one fragment. In low-latency mode stream the same
    // parts as the live response without copying them into a single buffer.
    let body = if let [part] = segment.parts.as_slice() {
        Body::from(part.bytes.clone())
    } else {
        let chunks = segment
            .parts
            .into_iter()
            .map(|part| Ok::<_, Infallible>(part.bytes));
        Body::from_stream(stream::iter(chunks))
    };
    ([(header::CONTENT_TYPE, "video/mp4")], body).into_response()
}

#[cfg(test)]
mod tests {
    use n0_future::StreamExt as _;

    use indra_core::stream::{AudioConfig, Codec};

    use super::*;
    use crate::annexb::fixtures::{PPS, SPS};

    fn active(inner: &LiveInner) -> &ActivePlayback {
        let Playback::Active(active) = &inner.playback else {
            panic!("expected active playback");
        };
        active
    }

    fn current_header(state: &LiveState) -> StreamHeader {
        let inner = state.lock();
        inner.playback.config().unwrap().header.clone()
    }

    pub(super) fn video_header(fps: u32) -> StreamHeader {
        StreamHeader {
            codec: Codec::H264,
            sps: SPS.to_vec(),
            pps: PPS.to_vec(),
            fps,
            audio: None,
        }
    }

    fn av_header(fps: u32) -> StreamHeader {
        StreamHeader {
            audio: Some(AudioConfig {
                asc: vec![0x11, 0x90],
                sample_rate: 48_000,
                channels: 2,
            }),
            ..video_header(fps)
        }
    }

    fn state_with_header(fps: u32) -> Arc<LiveState> {
        let state = LiveState::new();
        state.set_session(0, Some(&video_header(fps))).unwrap();
        state
    }

    fn state_with_av_header(fps: u32) -> Arc<LiveState> {
        let state = LiveState::new();
        state.set_session(0, Some(&av_header(fps))).unwrap();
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
        let inner = state.lock();
        assert_eq!(inner.segments.len(), 5);
        assert_eq!(active(&inner).pending.video.len(), 4);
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
        assert!(matches!(
            state.lock().playback,
            Playback::WaitingForKeyframe(_)
        ));
        state.push_video(au(3), 4, true, 2000, 0);
        state.push_video(au(4), 5, false, 2500, 0);
        state.push_video(au(5), 6, true, 3000, 0);
        assert!(
            state
                .playlist()
                .unwrap()
                .contains("#EXT-X-DISCONTINUITY-SEQUENCE:1")
        );
        assert_eq!(state.lock().segments[0].duration, 1.0);
    }

    #[test]
    fn audio_gap_discards_the_timeline_until_a_new_keyframe() {
        let state = state_with_av_header(2);
        let sample = Bytes::from_static(b"aac");
        state.push_video(au(0), 10, true, 1000, 0);
        state.push_audio(sample.clone(), 5, 1000, 0);
        state.push_audio(sample.clone(), 5, 1000, 0);
        assert_eq!(active(&state.lock()).pending.audio.len(), 1);

        state.push_audio(sample.clone(), 7, 1042, 0);
        state.push_audio(sample.clone(), 8, 1063, 0);
        state.push_video(au(1), 11, false, 1500, 0);
        assert!(matches!(
            state.lock().playback,
            Playback::WaitingForKeyframe(_)
        ));

        state.push_video(au(2), 0, true, 0, 0);
        state.push_audio(sample, 0, 0, 0);
        let inner = state.lock();
        assert_eq!(inner.discontinuities, 1);
        assert_eq!(active(&inner).last_seq, [Some(0), Some(0)]);
        assert_eq!(active(&inner).audio_next_dts, u64::from(AAC_FRAME_TICKS));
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

        let inner = state.lock();
        assert_eq!(inner.segments.len(), 1);
        // Pre-IDR audio is dropped. The first two accepted samples are
        // included in segment 0; the sample after the cut remains pending.
        assert_eq!(active(&inner).pending.audio.len(), 1);
        assert_eq!(active(&inner).pending.audio[0].1.as_ref(), b"a3");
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
        let header = video_header(10);
        state.set_session(0, Some(&header)).unwrap();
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
        let inner = state.lock();
        assert!(inner.parts.is_empty());
        assert!(inner.segments.is_empty());
        assert_eq!(inner.next_segment, 2);
    }

    #[tokio::test]
    async fn slow_clients_and_lost_video_end_the_live_response() {
        let state = LiveState::with_low_latency(true);
        state.set_session(0, Some(&video_header(10))).unwrap();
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
        assert!(state.lock().parts.is_empty());
    }

    #[tokio::test]
    async fn live_parts_share_bytes_and_timing_with_complete_hls_segment() {
        let state = LiveState::with_low_latency(true);
        state.set_session(0, Some(&av_header(30))).unwrap();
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
        use crate::fmp4::test_boxes::{find_box, top_level_boxes};

        let moof = find_box(seg, b"moof").unwrap();
        top_level_boxes(moof)
            .into_iter()
            .filter(|(n, _)| n == b"traf")
            .map(|(_, r)| {
                let traf = &moof[r];
                let tfhd = find_box(traf, b"tfhd").unwrap();
                let track_id = u32::from_be_bytes(tfhd[4..8].try_into().unwrap());
                let tfdt = find_box(traf, b"tfdt").unwrap();
                let base = u64::from_be_bytes(tfdt[4..12].try_into().unwrap());
                let trun = find_box(traf, b"trun").unwrap();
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
        let header = StreamHeader {
            audio: Some(AudioConfig {
                asc: vec![0x12, 0x10],
                sample_rate: 44_100,
                channels: 2,
            }),
            ..video_header(1)
        };
        state.set_session(0, Some(&header)).unwrap();
        state.push_video(au(0), 0, true, 0, 0);
        for seq in 0..44_100u64 {
            let ts = 100 + seq * 1024 * 1000 / 44_100;
            let vseq = ts / 1000;
            if active(&state.lock()).last_seq[0] != Some(vseq) {
                state.push_video(au(0), vseq, true, vseq * 1000, 0);
            }
            state.push_audio(Bytes::from_static(b"aac"), seq, ts, 0);
        }
        assert_eq!(active(&state.lock()).audio_next_dts, 4410 + 44_100 * 1024);
        let inner = state.lock();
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
            state.lock().playback,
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
        assert!(matches!(
            state.lock().playback,
            Playback::WaitingForKeyframe(_)
        ));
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
            state.set_session(0, Some(&video_header(1))).unwrap();
            for seq in 0..100 {
                state.push_video(au(0), seq, seq == 0, seq * 1000, 0);
            }
            let inner = state.lock();
            assert!(matches!(inner.playback, Playback::WaitingForKeyframe(_)));
            assert!(inner.parts.is_empty());
        }
    }
}
