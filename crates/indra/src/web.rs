//! Local playback: remuxes the data plane into low-latency HLS (fMP4) and
//! serves it over HTTP on 127.0.0.1, with a minimal player page.
//!
//! The segmenter taps the node's [`Distributor`] broadcast, so a watcher
//! remuxes the same frames it forwards. Video AUs are cut into ~1 s
//! segments (at least `fps` AUs, cut at the next keyframe, so each segment
//! starts with an IDR and decodes on its own). Audio samples ride along in
//! a second traf. Late HTTP clients join at the live edge; video before
//! the first keyframe and audio before the first segment start are
//! dropped.
//!
//! Video timing follows the source clock. AAC uses its sample rate as its
//! timescale so each frame lasts exactly 1024 ticks. Both tracks share the
//! first IDR's timestamp as their origin. Loss or a clock reset starts a new
//! HLS discontinuity and waits for another IDR.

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
use indra_core::stream::{Frame, Stream, StreamHeader};
use tokio::{net::TcpListener, sync::broadcast};
use tracing::{info, warn};

use crate::{
    annexb::parse_sps_dimensions,
    data_plane::Distributor,
    fmp4::{self, AudioTrackInfo, TIMESCALE, TrackSamples},
};

pub const DEFAULT_PORT: u16 = 8800;

/// Segments kept in the sliding playlist window.
const WINDOW: usize = 6;
const MAX_PENDING_BYTES: usize = 32 * 1024 * 1024;
const MAX_PENDING_SECONDS: u64 = 10;

const PLAYER_HTML: &str = include_str!("player.html");

/// Shared remux state: codec config, init segment, sliding segment window.
pub struct LiveState {
    inner: Mutex<LiveInner>,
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
    pending_bytes: usize,
    /// Next audio DTS in native sample-rate ticks (1024 per AAC frame).
    audio_next_dts: u64,
    /// Last seq per stream (wire format v2: seq is per stream).
    last_seq: [Option<u64>; 2],
    /// (`dts_ticks`, AVCC payload) of AUs for the not-yet-cut segment.
    pending_video: Vec<(u64, Bytes)>,
    /// (`dts_ticks`, raw AAC frame) buffered for upcoming segments.
    pending_audio: Vec<(u64, Bytes)>,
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
            ts_ms < origin
                || inner.pending_video.last().is_some_and(|(last, _)| {
                    let dts = (ts_ms - origin).saturating_mul(90);
                    dts <= *last || dts - last > MAX_PENDING_SECONDS * u64::from(TIMESCALE)
                })
        });
        let too_large = inner.pending_bytes.saturating_add(avcc.len()) > MAX_PENDING_BYTES
            || inner.pending_video.len() as u64 >= fps * MAX_PENDING_SECONDS;
        if gap || invalid_clock || too_large {
            warn!(
                gap,
                invalid_clock, too_large, "resetting playback at next keyframe"
            );
            inner.reset_timeline();
        }
        if is_idr {
            inner.playback.start_at_keyframe(ts_ms);
        }
        let Some(origin) = inner.playback.origin_ms() else {
            return;
        };
        let dts = ts_ms.saturating_sub(origin).saturating_mul(90);
        if is_idr
            && inner
                .pending_video
                .first()
                .is_some_and(|(start, _)| dts.saturating_sub(*start) >= u64::from(TIMESCALE))
        {
            cut_segment(&mut inner, dts);
        }
        inner.last_seq[0] = Some(seq);
        inner.pending_bytes += avcc.len();
        inner.pending_video.push((dts, avcc));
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
            || inner.pending_audio.len() as u64 >= rate * MAX_PENDING_SECONDS / 1024
        {
            inner.reset_timeline();
            return;
        }
        if inner.last_seq[1].is_none() {
            inner.audio_next_dts = source_dts;
        }
        let dts = inner.audio_next_dts;
        inner.audio_next_dts += 1024;
        inner.last_seq[1] = Some(seq);
        inner.pending_bytes += sample.len();
        inner.pending_audio.push((dts, sample));
    }

    fn playlist(&self) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        inner.playback.config()?;
        let (first, _, _) = inner.segments.front()?;
        let target_duration = inner
            .segments
            .iter()
            .map(|(_, _, secs)| secs.ceil() as u32)
            .max()
            .unwrap_or(1)
            .max(1);
        let epoch = inner.epoch;
        let discontinuities = inner.discontinuities;
        let mut out = format!(
            "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{target_duration}\n#EXT-X-MEDIA-SEQUENCE:{first}\n#EXT-X-DISCONTINUITY-SEQUENCE:{discontinuities}\n#EXT-X-MAP:URI=\"/init/{epoch}.mp4\"\n"
        );
        for (n, _, secs) in &inner.segments {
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

impl LiveInner {
    fn reset_timeline(&mut self) {
        self.playback = match std::mem::take(&mut self.playback) {
            Playback::Active { config, .. } => {
                self.discontinuities += 1;
                Playback::WaitingForKeyframe(config)
            }
            other => other,
        };
        self.pending_bytes = 0;
        self.audio_next_dts = 0;
        self.last_seq = [None; 2];
        self.pending_video.clear();
        self.pending_audio.clear();
        self.segments.clear();
    }
}

/// Cuts the pending video AUs into a media segment covering
/// `[segment start, next_segment_base_ticks)`, with the audio samples in
/// the same range, and slides the window. The video track's tfdt is
/// contiguous by construction: each segment's base is the previous base
/// plus the sum of its sample durations.
fn cut_segment(inner: &mut LiveInner, next_segment_base_ticks: u64) {
    let has_audio = inner
        .playback
        .config()
        .is_some_and(|c| c.header.audio.is_some());
    let pending = std::mem::take(&mut inner.pending_video);
    let Some(&(seg_base_ticks, _)) = pending.first() else {
        return;
    };
    let mut pending = pending.into_iter().peekable();
    let mut video_samples = Vec::new();
    while let Some((dts, payload)) = pending.next() {
        let end = pending
            .peek()
            .map_or(next_segment_base_ticks, |(dts, _)| *dts);
        let Ok(duration) = u32::try_from(end.saturating_sub(dts)) else {
            inner.reset_timeline();
            return;
        };
        if duration == 0 {
            inner.reset_timeline();
            return;
        }
        inner.pending_bytes -= payload.len();
        video_samples.push((duration, payload));
    }
    let audio_base_ticks = inner.pending_audio.first().map_or(0, |(dts, _)| *dts);
    let audio_samples: Vec<(u32, Bytes)> = inner
        .pending_audio
        .drain(..)
        .map(|(_, sample)| {
            inner.pending_bytes -= sample.len();
            (1024, sample)
        })
        .collect();

    let n = inner.next_segment;
    inner.next_segment += 1;
    let audio_track = has_audio.then(|| TrackSamples {
        track_id: fmp4::AUDIO_TRACK_ID,
        base_dts: audio_base_ticks,
        samples: &audio_samples,
    });
    let segment = fmp4::media_segment(
        n,
        TrackSamples {
            track_id: fmp4::VIDEO_TRACK_ID,
            base_dts: seg_base_ticks,
            samples: &video_samples,
        },
        audio_track,
    );
    // EXTINF is the video track's true media duration for the segment.
    let duration_secs = (next_segment_base_ticks.saturating_sub(seg_base_ticks)) as f32
        / f64::from(TIMESCALE) as f32;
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
                        let mut avcc = Vec::with_capacity(frame.payload.len());
                        let (_, is_idr) = fmp4::annexb_to_avcc(&frame.payload, &mut avcc);
                        state.push_video(
                            Bytes::from(avcc),
                            frame.seq,
                            is_idr,
                            frame.timestamp_ms,
                            epoch,
                        );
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
    let app = Router::new()
        .route("/", get(player))
        .route("/stream.m3u8", get(playlist))
        .route("/init/{name}", get(init))
        .route("/seg/{name}", get(segment))
        .with_state(state);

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
        Some(bytes) => ([(header::CONTENT_TYPE, "video/mp4")], bytes).into_response(),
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

    fn current_header(state: &LiveState) -> StreamHeader {
        let inner = state.inner.lock().unwrap();
        inner.playback.config().unwrap().header.clone()
    }

    fn state_with_header(fps: u32) -> Arc<LiveState> {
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
        assert_eq!(inner.pending_video.len(), 4);
        // Each segment spans 4 AUs = 2 s at fps 2.
        assert!(inner.segments.iter().all(|(_, _, secs)| *secs == 2.0));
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
        assert!(state.inner.lock().unwrap().pending_video.is_empty());
        state.push_video(au(3), 4, true, 2000, 0);
        state.push_video(au(4), 5, false, 2500, 0);
        state.push_video(au(5), 6, true, 3000, 0);
        assert!(
            state
                .playlist()
                .unwrap()
                .contains("#EXT-X-DISCONTINUITY-SEQUENCE:1")
        );
        assert_eq!(state.inner.lock().unwrap().segments[0].2, 1.0);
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
        assert_eq!(inner.pending_audio.len(), 1);
        assert_eq!(inner.pending_audio[0].1.as_ref(), b"a3");
        drop(inner);

        // The segment must contain two trafs (audio track present).
        let seg = state.segment(0).unwrap();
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
                let mut sum = 0u64;
                for i in 0..count {
                    sum += u64::from(u32::from_be_bytes(
                        trun[12 + i * 8..16 + i * 8].try_into().unwrap(),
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
        let first = traf_timings(&state.segment(0).unwrap());
        let second = traf_timings(&state.segment(1).unwrap());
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
        for (_, segment, _) in &inner.segments {
            let audio = traf_timings(segment)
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
        assert!(state.inner.lock().unwrap().pending_video.is_empty());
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
        let state = state_with_header(1);
        for seq in 0..100 {
            state.push_video(au(0), seq, seq == 0, seq * 1000, 0);
        }
        assert!(state.inner.lock().unwrap().pending_video.is_empty());
    }
}
