//! Local playback: remuxes the data plane into low-latency HLS (fMP4) and
//! serves it over HTTP on 127.0.0.1, plus a minimal player page.
//!
//! The segmenter taps the node's [`Distributor`] broadcast, so a watcher
//! remuxes exactly the frames it forwards. Video AUs are cut into ~1 s
//! segments (at least `fps` AUs, cut at the next keyframe so every segment
//! starts with an IDR and is independently decodable); audio samples ride
//! along in a second traf. Late HTTP clients join at the live edge; video
//! before the first keyframe and audio before the first segment start are
//! dropped.
//!
//! Timestamp policy: the emitted media timeline is DETERMINISTIC — each
//! track advances by nominal per-sample durations (video: 90000/fps ticks
//! per AU; audio: 1024 samples in 90 kHz), so per-track tfdt is exactly
//! contiguous across segments and EXTINF equals the segment's true media
//! duration. Frame `timestamp_ms` values (source PTS in TS mode, arrival
//! wall-clock in Annex B mode) are only used to LOG source-clock
//! irregularity (x264 dup/drop), never for timing: hls.js builds its
//! expected timeline from EXTINF while MSE lands content per tfdt, and
//! deriving either from arrival jitter makes the two timelines diverge at
//! every segment boundary (the bufferNudgeOnStall loop). Loss handling
//! follows the same rule: holes are closed (and logged) rather than
//! emitted as discontinuities.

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
use tracing::{debug, info, warn};

use crate::{
    annexb::{au_contains_idr, parse_sps_dimensions},
    data_plane::Distributor,
    fmp4::{self, AudioTrackInfo, TIMESCALE, TrackSamples},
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
    /// Next video DTS in 90 kHz ticks (advances by 90000/fps per AU).
    video_next_dts: u64,
    /// Next audio DTS in 90 kHz ticks (advances by 1024 samples per frame).
    audio_next_dts: u64,
    /// Last source timestamps per stream, for irregularity logging only.
    last_ts: [Option<u64>; 2],
    /// Last seq per stream (wire format v2: seq is per stream).
    last_seq: [Option<u64>; 2],
    /// (dts_ticks, AVCC payload) of AUs collected for the not-yet-cut segment.
    pending_video: Vec<(u64, Bytes)>,
    /// (dts_ticks, raw AAC frame) buffered for upcoming segments.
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

    /// Stores the codec config from `StreamMeta` and builds the init
    /// segment. Until this is called, HTTP handlers answer 503. A changed
    /// header rebuilds the init segment in place (proper re-init needs an
    /// epoch bump — future work).
    pub fn set_header(&self, header: StreamHeader) {
        let dims = parse_sps_dimensions(&header.sps).unwrap_or_else(|| {
            warn!("could not parse SPS dimensions, defaulting to 0x0");
            (0, 0)
        });
        let audio = header.audio.as_ref().map(|a| AudioTrackInfo {
            asc: &a.asc,
            sample_rate: a.sample_rate,
            channels: a.channels,
        });
        let init = fmp4::init_segment(&header.sps, &header.pps, dims.0, dims.1, audio);
        let mut inner = self.inner.lock().unwrap();
        info!(
            width = dims.0,
            height = dims.1,
            fps = header.fps,
            audio = header.audio.is_some(),
            "codec config received"
        );
        inner.init = Some(init);
        inner.header = Some(header);
    }

    /// Buffers one video AU (already AVCC-converted) and cuts a segment when
    /// at least `fps` AUs are buffered and a keyframe arrives — every
    /// segment then starts with an IDR and decodes independently. AUs before
    /// the first keyframe are dropped. Called by the segmenter task.
    fn push_video(&self, avcc: Bytes, seq: u64, is_idr: bool, ts_ms: u64) {
        let mut inner = self.inner.lock().unwrap();
        let Some(header) = &inner.header else {
            return; // no codec config yet: drop frames
        };
        let fps = u64::from(header.fps.max(1));

        if inner.segments.is_empty() && inner.pending_video.is_empty() && !is_idr {
            return; // join at the first keyframe
        }

        if dedupe(&mut inner.last_seq[0], seq, 2 * fps, "video") == Dedupe::Duplicate {
            return;
        }

        log_irregular(&mut inner.last_ts[0], ts_ms, 1000 / fps.max(1), "video");

        // Deterministic timeline: nominal ticks per AU, arrival timestamps
        // are never used for timing.
        let nominal_ticks = u64::from(TIMESCALE) / fps;
        let dts = inner.video_next_dts;
        inner.video_next_dts += nominal_ticks;
        if inner.pending_video.len() as u64 >= fps && is_idr {
            cut_segment(&mut inner, dts);
        }
        inner.pending_video.push((dts, avcc));
    }

    /// Buffers one raw AAC frame for upcoming segments. Audio before the
    /// first video AU (i.e. before the first IDR-aligned segment start) is
    /// dropped.
    fn push_audio(&self, sample: Bytes, seq: u64, ts_ms: u64) {
        let mut inner = self.inner.lock().unwrap();
        let Some(header) = inner.header.clone() else {
            return;
        };
        let Some(audio) = &header.audio else {
            return; // video-only stream: drop audio
        };
        let sample_rate = u64::from(audio.sample_rate).max(1);
        if inner.segments.is_empty() && inner.pending_video.is_empty() {
            return; // before the first segment start
        }
        let audio_fps = (sample_rate / 1024).max(1);
        if dedupe(&mut inner.last_seq[1], seq, 2 * audio_fps, "audio") == Dedupe::Duplicate {
            return;
        }

        log_irregular(
            &mut inner.last_ts[1],
            ts_ms,
            1024 * 1000 / sample_rate,
            "audio",
        );

        let nominal_ticks = 1024 * u64::from(TIMESCALE) / sample_rate;
        let dts = inner.audio_next_dts;
        inner.audio_next_dts += nominal_ticks;
        inner.pending_audio.push((dts, sample));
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

#[derive(Debug, PartialEq, Eq)]
enum Dedupe {
    Accept,
    Duplicate,
}

/// Per-stream duplicate/reparent handling on `seq`. Small backward jumps
/// (re-parent overlap) are duplicates; large ones are rebaselines — the
/// emitted timeline stays contiguous either way.
fn dedupe(
    last_seq: &mut Option<u64>,
    seq: u64,
    rebaseline_threshold: u64,
    stream: &'static str,
) -> Dedupe {
    if let Some(last) = *last_seq
        && seq <= last
    {
        if last - seq > rebaseline_threshold {
            info!(stream, last, seq, "re-parent rebaseline: backward seq jump");
        } else {
            return Dedupe::Duplicate;
        }
    }
    *last_seq = Some(seq);
    Dedupe::Accept
}

/// Notes a source clock that deviates strongly from the nominal frame
/// cadence (x264 dup/drop, capture hiccups). Debug level: irrelevant to
/// the emitted timeline, useful when diagnosing the source.
fn log_irregular(last_ts: &mut Option<u64>, ts_ms: u64, nominal_ms: u64, stream: &'static str) {
    if let Some(last) = *last_ts {
        let delta = ts_ms.saturating_sub(last);
        if ts_ms < last || delta > 3 * nominal_ms.max(1) {
            debug!(
                stream,
                last, ts_ms, nominal_ms, "source clock irregular (ignored for timing)"
            );
        }
    }
    *last_ts = Some(ts_ms);
}

/// Cuts the pending video AUs into a media segment covering
/// `[segment start, next_segment_base_ticks)`, with audio samples in the
/// same range, and slides the window. Per construction the video track's
/// tfdt is exactly contiguous: the next segment's base is the previous
/// base plus the sum of its sample durations.
fn cut_segment(inner: &mut LiveInner, next_segment_base_ticks: u64) {
    let Some(header) = inner.header.clone() else {
        return;
    };
    let fps = u64::from(header.fps.max(1));
    let video_nominal_ticks = (u64::from(TIMESCALE) / fps) as u32;

    let pending = std::mem::take(&mut inner.pending_video);
    let Some(&(seg_base_ticks, _)) = pending.first() else {
        return;
    };
    let video_samples: Vec<(u32, Bytes)> = pending
        .iter()
        .map(|(_, payload)| (video_nominal_ticks, payload.clone()))
        .collect();

    // Audio: drain everything buffered since the last cut. Pre-join audio
    // was already dropped at push time, and the audio clock advances
    // nominally per frame, so the audio track's tfdt chain is exactly
    // contiguous across segments — assigning frames by video time range
    // instead would drop late-arriving frames and tear the chain.
    let audio_nominal_ticks = (1024 * u64::from(TIMESCALE)
        / u64::from(header.audio.as_ref().map_or(48_000, |a| a.sample_rate)))
        as u32;
    let audio_base_ticks = inner
        .pending_audio
        .first()
        .map_or(seg_base_ticks, |(dts, _)| *dts);
    let audio_samples: Vec<(u32, Bytes)> = inner
        .pending_audio
        .drain(..)
        .map(|(_, sample)| (audio_nominal_ticks, sample))
        .collect();

    let n = inner.next_segment;
    inner.next_segment += 1;
    let audio_track = header.audio.as_ref().map(|_| TrackSamples {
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
            Ok(wire) => {
                let frame = match Frame::decode(wire) {
                    Ok(frame) => frame,
                    Err(err) => {
                        warn!("segmenter: undecodable frame: {err}");
                        continue;
                    }
                };
                match frame.stream {
                    Stream::Video => {
                        let is_idr = au_contains_idr(&frame.payload);
                        let mut avcc = Vec::with_capacity(frame.payload.len());
                        fmp4::annexb_to_avcc(&frame.payload, &mut avcc);
                        state.push_video(Bytes::from(avcc), frame.seq, is_idr, frame.timestamp_ms);
                    }
                    Stream::Audio => {
                        state.push_audio(frame.payload, frame.seq, frame.timestamp_ms);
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

/// Opens `url` in the system browser (best effort, Linux/xdg-open).
fn open_browser(url: &str) {
    match std::process::Command::new("xdg-open").arg(url).spawn() {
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
    use indra_core::stream::{AudioConfig, Codec};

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
            audio: None,
        });
        state
    }

    fn state_with_av_header(fps: u32) -> Arc<LiveState> {
        let state = LiveState::new();
        state.set_header(StreamHeader {
            codec: Codec::H264,
            sps: SPS.to_vec(),
            pps: PPS.to_vec(),
            fps,
            audio: Some(AudioConfig {
                asc: vec![0x11, 0x90],
                sample_rate: 48_000,
                channels: 2,
            }),
        });
        state
    }

    fn au(byte: u8) -> Bytes {
        Bytes::from(vec![0, 0, 0, 2, 0x41, byte])
    }

    /// Timestamp for frame `i` at `fps` (ms), standing in for source PTS.
    fn ts(i: u64, fps: u64) -> u64 {
        i * 1000 / fps
    }

    #[test]
    fn segments_cut_at_keyframes_and_window_slides() {
        let state = state_with_header(2);
        // AUs before the first keyframe are dropped: no output yet.
        state.push_video(au(0), 0, false, ts(0, 2));
        state.push_video(au(1), 1, false, ts(1, 2));
        assert!(state.playlist().is_none());

        // From seq 2 on, every 4th AU is an IDR. With fps=2, cuts happen at
        // each IDR once pending >= 2 → segments of 4 AUs starting with IDR.
        for i in 2..26u64 {
            state.push_video(au(i as u8), i, i % 4 == 2, ts(i, 2));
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
            state.push_video(au(i as u8), i, true, ts(i, 1));
        }
        let playlist = state.playlist().unwrap();
        assert!(playlist.contains("#EXT-X-MEDIA-SEQUENCE:3\n"));
        assert!(!playlist.contains("/seg/2.m4s"));
        assert!(playlist.contains("/seg/8.m4s"));
        assert!(state.segment(2).is_none());
        assert!(state.segment(8).is_some());
    }

    #[test]
    fn duplicate_seqs_skipped_and_clock_is_nominal() {
        let state = state_with_header(2);
        state.push_video(au(1), 0, true, 0); // first keyframe
        state.push_video(au(1), 0, false, 0); // duplicate: skipped
        state.push_video(au(2), 3, true, 1_500_000); // absurd ts: ignored
        state.push_video(au(3), 4, true, 1_500_001); // IDR with full pending → cut
        let inner = state.inner.lock().unwrap();
        assert_eq!(inner.segments.len(), 1);
        // The clock advances nominally regardless of source timestamps:
        // 3 accepted frames at fps=2 → 3 × 45000 ticks.
        assert_eq!(inner.video_next_dts, 3 * 45_000);
        // Segment 0 covers the first 2 accepted frames → 2 × 0.5 s = 1.0 s.
        assert_eq!(inner.segments[0].2, 1.0);
    }

    #[test]
    fn audio_samples_ride_video_segments() {
        let state = state_with_av_header(2);
        // Audio before the first video AU is dropped.
        state.push_audio(Bytes::from_static(b"a0"), 0, 0);
        // First IDR at t=0, then AUs; audio frames arrive interleaved.
        state.push_video(au(1), 0, true, 0);
        state.push_audio(Bytes::from_static(b"a1"), 1, 500);
        state.push_video(au(2), 1, false, 500);
        state.push_audio(Bytes::from_static(b"a2"), 2, 1000);
        state.push_video(au(3), 2, true, 1000); // IDR → cut segment 0
        state.push_audio(Bytes::from_static(b"a3"), 3, 1500);

        let inner = state.inner.lock().unwrap();
        assert_eq!(inner.segments.len(), 1);
        // a0 dropped (pre-first-AU); with the nominal clock both a1 (dts 0)
        // and a2 (dts 1920) fall inside segment 0's [0, 90000) range; a3
        // (pushed after the cut) stays pending.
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
        state.push_video(au(1), 0, true, 0);
        state.push_audio(Bytes::from_static(b"a"), 0, 0);
        assert!(state.playlist().is_none());
        assert!(state.init_segment().is_none());
    }

    // --- timeline determinism (the bufferNudgeOnStall fix) -------------------

    /// Walks a segment's moof and returns (track_id, tfdt, duration sum)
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

    /// Feeds `count` AUs at `fps` with IDRs every `gop`, using deliberately
    /// irregular timestamps (duplicates and jumps, like x264 dup/drop).
    fn push_jittery(state: &Arc<LiveState>, fps: u64, gop: u64, count: u64) {
        for i in 0..count {
            // Duplicate every 5th timestamp, jump 3× nominal every 7th.
            let ts = match i % 7 {
                0 => i * 1000 / fps * 3,
                _ if i % 5 == 0 => (i - 1) * 1000 / fps,
                _ => i * 1000 / fps,
            };
            state.push_video(au(i as u8), i, i % gop == 0, ts);
        }
    }

    #[test]
    fn jittery_timestamps_produce_stable_extinf_and_contiguous_tfdt() {
        let state = state_with_header(6);
        push_jittery(&state, 6, 6, 25); // gop 6 → 1 s segments
        let playlist = state.playlist().unwrap();
        // Every segment must report the nominal duration (6 frames / 6 fps).
        for line in playlist.lines().filter(|l| l.starts_with("#EXTINF")) {
            assert_eq!(line, "#EXTINF:1.000,", "unstable EXTINF: {line}");
        }
        // tfdt(n+1) == tfdt(n) + duration sum(n), exactly.
        let nums: Vec<u32> = state
            .inner
            .lock()
            .unwrap()
            .segments
            .iter()
            .map(|(n, _, _)| *n)
            .collect();
        let mut prev: Option<(u64, u64)> = None;
        for n in nums {
            let seg = state.segment(n).unwrap();
            let timings = traf_timings(&seg);
            let (_, base, sum) = timings.iter().find(|(id, _, _)| *id == 1).unwrap();
            if let Some((prev_base, prev_sum)) = prev {
                assert_eq!(*base, prev_base + prev_sum, "video tfdt not contiguous");
            }
            prev = Some((*base, *sum));
        }
    }

    #[test]
    fn audio_tfdt_is_contiguous_with_nominal_clock() {
        let state = state_with_av_header(6);
        // 2 video segments (gop 6) with jittery video ts; audio pushed with
        // jittery/duplicated ts too, 5 frames per video frame.
        let mut aseq = 0u64;
        for i in 0..13u64 {
            let ts = if i % 3 == 0 {
                i * 33
            } else {
                (i / 3) * 100 + 7
            };
            state.push_video(au(i as u8), i, i % 6 == 0, ts);
            for _ in 0..5 {
                state.push_audio(Bytes::from_static(b"a"), aseq, aseq * 21);
                aseq += 1;
            }
        }
        let nums: Vec<u32> = {
            let inner = state.inner.lock().unwrap();
            assert!(inner.segments.len() >= 2);
            inner.segments.iter().map(|(n, _, _)| *n).collect()
        };
        let mut prev: Option<(u64, u64)> = None;
        for n in nums.into_iter().take(2) {
            let seg = state.segment(n).unwrap();
            let timings = traf_timings(&seg);
            let (_, base, sum) = timings.iter().find(|(id, _, _)| *id == 2).unwrap();
            if let Some((prev_base, prev_sum)) = prev {
                assert_eq!(*base, prev_base + prev_sum, "audio tfdt not contiguous");
            }
            prev = Some((*base, *sum));
        }
    }
}
