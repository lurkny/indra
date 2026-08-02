//! Shared data-plane machinery used by both roles:
//!
//! - [`Distributor`] serves registered children their frame stream. The host
//!   publishes frames from a [`FrameSource`]; a watcher publishes frames it
//!   received from its own upstream — the serving logic is identical.
//! - [`run_upstream`] is the watcher side: subscribe to a parent and consume
//!   its frame stream, verifying integrity and forwarding 1:1 to children.
//!
//! Wire shape per connection: the child opens one uni stream carrying a
//! fixed-size [`Subscribe`] header; the parent answers with one uni stream
//! carrying [`Frame`]s (header + payload, see `indra_core::stream`) until
//! the connection closes.
//!
//! Allocation budget per frame (see also `indra_core::stream`):
//! - encode (host): 1 allocation (`BytesMut` header+payload, frozen).
//! - receive: chunks are appended to a reusable `BytesMut` accumulator;
//!   peeling a complete frame (`split_to` + `freeze`) and decoding it
//!   (`Bytes::slice` payload) are allocation-free.
//! - forward: `Bytes` refcount bumps only; `write_chunk` hands the frozen
//!   buffer to the QUIC stream without copying.
//!
//! [`FrameSource`]: crate::source::FrameSource

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Instant,
};

use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use indra_core::stream::{FRAME_HEADER_LEN, Frame, SUBSCRIBE_LEN, Subscribe, parse_header};
use iroh::{
    EndpointId,
    endpoint::{Connection, ReadExactError, SendStream},
};
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::source::verify_synthetic_payload;

/// How the receive path should verify frame payloads. The synthetic pattern
/// check only makes sense for the synthetic source; for real video,
/// integrity is the decoder's business.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCheck {
    /// Codec config not seen yet: skip verification (don't flag real video
    /// as corrupt before the first StreamMeta arrives).
    Unknown,
    /// Verify against the synthetic source pattern.
    Synthetic,
    /// No payload verification (real video).
    None,
}

/// Frames buffered per child; children that lag behind this are dropped.
const BROADCAST_CAPACITY: usize = 64;

/// How long an upstream may go without delivering a frame before we treat
/// the parent as lost. Generous relative to the 10 fps source rate.
const UPSTREAM_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Max bytes requested per `read_chunk` call on the upstream stream.
const READ_CHUNK_LEN: usize = 64 * 1024;

/// Fans frames out to registered children without letting slow children stall
/// the rest. Enforces a hard capacity limit: children arriving when full are
/// rejected so they can try another parent.
#[derive(Debug)]
pub struct Distributor {
    tx: broadcast::Sender<Bytes>,
    children: Mutex<HashSet<EndpointId>>,
    max_children: u32,
}

impl Distributor {
    pub fn new(max_children: u32) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            tx,
            children: Mutex::new(HashSet::new()),
            max_children,
        }
    }

    /// Number of currently registered children.
    pub fn child_count(&self) -> usize {
        self.children.lock().unwrap().len()
    }

    /// Number of free child slots.
    pub fn available(&self) -> u32 {
        self.max_children.saturating_sub(self.child_count() as u32)
    }

    /// Ids of the currently registered children.
    pub fn child_ids(&self) -> Vec<EndpointId> {
        self.children.lock().unwrap().iter().copied().collect()
    }

    /// Taps the frame stream: returns a receiver that sees every frame this
    /// node publishes (locally produced or forwarded). Used by the playback
    /// remuxer.
    pub fn subscribe(&self) -> broadcast::Receiver<Bytes> {
        self.tx.subscribe()
    }

    /// Encodes and publishes a locally produced frame.
    pub fn publish(&self, frame: &Frame) {
        self.publish_encoded(frame.encode());
    }

    /// Publishes an already length-prefixed encoded frame (the forwarding
    /// path). Having no children yet is not an error.
    pub fn publish_encoded(&self, encoded: Bytes) {
        let _ = self.tx.send(encoded);
    }

    /// Serves one child connection: reads its [`Subscribe`] header, registers
    /// it, and streams frames until the child disconnects, lags, or the
    /// distributor shuts down.
    pub async fn serve_connection(&self, conn: Connection) -> Result<()> {
        let child = conn.remote_id();
        let mut sub_stream = conn.accept_uni().await.context("accept subscribe stream")?;
        let mut sub_buf = [0u8; SUBSCRIBE_LEN];
        match sub_stream.read_exact(&mut sub_buf).await {
            Ok(()) => {}
            Err(ReadExactError::FinishedEarly(_)) => {
                bail!("child closed subscribe stream before sending a header")
            }
            Err(err) => return Err(err).context("read subscribe header"),
        }
        let subscribe = Subscribe::decode(&sub_buf)?;
        info!(%child, root = %subscribe.root, epoch = subscribe.epoch, "child subscribed");

        if self.available() == 0 {
            warn!(%child, max_children = self.max_children, "rejecting child: at capacity");
            bail!("at capacity ({}/{})", self.child_count(), self.max_children);
        }

        let mut send = conn.open_uni().await.context("open data stream")?;
        let mut rx = self.tx.subscribe();
        self.children.lock().unwrap().insert(child);
        info!(%child, children = self.child_count(), "child registered");

        let result = forward_loop(&mut send, &mut rx, child).await;

        let _ = send.finish();
        self.children.lock().unwrap().remove(&child);
        info!(%child, children = self.child_count(), "child unregistered");
        result
    }
}

/// Writes broadcast frames to one child; a lagging child is dropped rather
/// than allowed to stall the others. `write_chunk` hands the frozen `Bytes`
/// to the stream without copying.
async fn forward_loop(
    send: &mut SendStream,
    rx: &mut broadcast::Receiver<Bytes>,
    child: EndpointId,
) -> Result<()> {
    loop {
        match rx.recv().await {
            Ok(bytes) => send.write_chunk(bytes).await.context("write to child")?,
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(%child, skipped, "dropping slow child");
                return Ok(());
            }
            Err(broadcast::error::RecvError::Closed) => return Ok(()),
        }
    }
}

/// Watcher side: subscribes to the parent's stream on an already-connected
/// [`Connection`], verifies every frame, forwards it 1:1 to our own children,
/// and logs throughput stats. Returns when the upstream ends cleanly; errors
/// when the parent stops delivering frames (idle timeout), which the caller
/// treats as parent loss.
pub async fn run_upstream(
    conn: Connection,
    subscribe: Subscribe,
    distributor: Arc<Distributor>,
    check: Arc<Mutex<PayloadCheck>>,
) -> Result<()> {
    let parent = conn.remote_id();
    let mut send = conn.open_uni().await.context("open subscribe stream")?;
    send.write_all(&subscribe.encode())
        .await
        .context("send subscribe header")?;
    info!(%parent, "subscribed to upstream");

    let mut recv = conn.accept_uni().await.context("accept data stream")?;
    let mut stats = Stats::new(check);
    // Chunks are accumulated here; complete frames are peeled off the front.
    // Reassembly copies each chunk once into the accumulator; everything
    // after that (peel, decode, forward) is allocation-free.
    let mut buf = BytesMut::new();
    loop {
        let chunk = match tokio::time::timeout(
            UPSTREAM_IDLE_TIMEOUT,
            recv.read_chunk(READ_CHUNK_LEN),
        )
        .await
        {
            Err(_) => bail!("upstream idle for {UPSTREAM_IDLE_TIMEOUT:?}"),
            Ok(result) => result.context("read chunk")?,
        };
        let Some(chunk) = chunk else { break };
        buf.extend_from_slice(&chunk);
        while let Some(wire) = try_peel_frame(&mut buf)? {
            // Decode borrows the wire bytes (zero-copy payload); the clone
            // for decoding is a refcount bump, the original is forwarded.
            let frame = Frame::decode(wire.clone())?;
            stats.record(&frame);
            distributor.publish_encoded(wire);
        }
    }
    stats.report_final(parent);
    Ok(())
}

/// Peels one complete frame off the front of `buf`, returning its wire bytes
/// (header + payload). Returns `Ok(None)` when `buf` holds only a partial
/// frame; the partial bytes stay in `buf` for the next chunk.
fn try_peel_frame(buf: &mut BytesMut) -> Result<Option<Bytes>, indra_core::stream::FrameError> {
    if buf.len() < FRAME_HEADER_LEN {
        return Ok(None);
    }
    // parse_header enforces the payload-length cap before we trust it.
    let header = parse_header(buf)?;
    let total = FRAME_HEADER_LEN + header.payload_len.get() as usize;
    if buf.len() < total {
        return Ok(None);
    }
    Ok(Some(buf.split_to(total).freeze()))
}

/// Per-stream counters (wire format v2: seq is per stream).
#[derive(Debug, Default)]
struct StreamStats {
    received: u64,
    gaps: u64,
    expected_seq: Option<u64>,
}

impl StreamStats {
    fn record(&mut self, seq: u64, stream: &'static str) {
        self.received += 1;
        if let Some(expected) = self.expected_seq {
            if seq > expected {
                self.gaps += seq - expected;
                warn!(stream, expected, got = seq, "frame gap");
            } else if seq < expected {
                warn!(stream, expected, got = seq, "duplicate or reordered frame");
            }
        } else {
            // First frame of a (new) upstream: set the continuity baseline
            // here instead of treating the seq jump after a re-parent as a gap.
            info!(stream, first_seq = seq, "frame baseline set");
        }
        self.expected_seq = Some(seq + 1);
    }
}

/// Receive-side stats: continuity, integrity, and throughput. Sequence
/// tracking is per elementary stream (video/audio).
struct Stats {
    video: StreamStats,
    audio: StreamStats,
    corrupt: u64,
    check: Arc<Mutex<PayloadCheck>>,
    window_start: Instant,
    window_frames: u64,
    window_bytes: u64,
}

impl Stats {
    fn new(check: Arc<Mutex<PayloadCheck>>) -> Self {
        Self {
            video: StreamStats::default(),
            audio: StreamStats::default(),
            corrupt: 0,
            check,
            window_start: Instant::now(),
            window_frames: 0,
            window_bytes: 0,
        }
    }

    fn record(&mut self, frame: &Frame) {
        let (stats, name) = match frame.stream {
            indra_core::stream::Stream::Video => (&mut self.video, "video"),
            indra_core::stream::Stream::Audio => (&mut self.audio, "audio"),
        };
        stats.record(frame.seq, name);

        if *self.check.lock().unwrap() == PayloadCheck::Synthetic
            && !verify_synthetic_payload(frame.seq, &frame.payload)
        {
            self.corrupt += 1;
            warn!(seq = frame.seq, "corrupt frame payload");
        }

        // The reporting window is driven by video frames; audio counters
        // ride along in the same log line.
        if matches!(frame.stream, indra_core::stream::Stream::Video) {
            self.window_frames += 1;
        }
        self.window_bytes += frame.payload.len() as u64;
        if self.window_frames >= 100 {
            self.report("upstream stats");
        }
    }

    fn report(&mut self, msg: &'static str) {
        let elapsed = self.window_start.elapsed().as_secs_f64();
        info!(
            video_received = self.video.received,
            video_gaps = self.video.gaps,
            audio_received = self.audio.received,
            audio_gaps = self.audio.gaps,
            corrupt = self.corrupt,
            fps = format_args!("{:.1}", self.window_frames as f64 / elapsed),
            kibps = format_args!("{:.1}", self.window_bytes as f64 / elapsed / 1024.0),
            "{msg}"
        );
        self.window_frames = 0;
        self.window_bytes = 0;
        self.window_start = Instant::now();
    }

    fn report_final(&mut self, parent: EndpointId) {
        if self.window_frames > 0 {
            self.report("upstream stats (final)");
        }
        info!(
            %parent,
            video_received = self.video.received,
            video_gaps = self.video.gaps,
            audio_received = self.audio.received,
            audio_gaps = self.audio.gaps,
            corrupt = self.corrupt,
            "upstream ended"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use indra_core::stream::{FrameError, MAX_FRAME_LEN};

    fn frame_bytes(seq: u64, payload: &[u8]) -> Bytes {
        Frame {
            seq,
            timestamp_ms: 0,
            stream: indra_core::stream::Stream::Video,
            payload: Bytes::copy_from_slice(payload),
        }
        .encode()
    }

    #[test]
    fn peel_waits_for_full_header_and_payload() {
        let wire = frame_bytes(1, b"hello");
        // Partial header: nothing peeled, bytes retained.
        let mut buf = BytesMut::from(&wire[..FRAME_HEADER_LEN - 1]);
        assert_eq!(try_peel_frame(&mut buf).unwrap(), None);
        assert_eq!(buf.len(), FRAME_HEADER_LEN - 1);
        // Complete header but partial payload: still nothing.
        buf.extend_from_slice(&wire[FRAME_HEADER_LEN - 1..wire.len() - 2]);
        assert_eq!(try_peel_frame(&mut buf).unwrap(), None);
        // Rest of the payload: one frame, buffer drained.
        buf.extend_from_slice(&wire[wire.len() - 2..]);
        assert_eq!(
            try_peel_frame(&mut buf).unwrap().as_deref(),
            Some(&wire[..])
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn peel_handles_multiple_frames_per_chunk() {
        let a = frame_bytes(1, b"aaa");
        let b = frame_bytes(2, b"bb");
        let mut buf = BytesMut::from(&a[..]);
        buf.extend_from_slice(&b);
        assert_eq!(try_peel_frame(&mut buf).unwrap().as_deref(), Some(&a[..]));
        assert_eq!(try_peel_frame(&mut buf).unwrap().as_deref(), Some(&b[..]));
        assert_eq!(try_peel_frame(&mut buf).unwrap(), None);
    }

    #[test]
    fn peel_rejects_oversized_payload_len() {
        let mut wire = frame_bytes(1, b"").to_vec();
        wire[16..20].copy_from_slice(&(MAX_FRAME_LEN + 1).to_be_bytes());
        let mut buf = BytesMut::from(&wire[..]);
        assert!(matches!(
            try_peel_frame(&mut buf),
            Err(FrameError::TooLong { .. })
        ));
    }

    #[test]
    fn peeled_frame_decodes_zero_copy() {
        let wire = frame_bytes(7, b"payload-bytes");
        let mut buf = BytesMut::from(&wire[..]);
        let peeled = try_peel_frame(&mut buf).unwrap().unwrap();
        let expected_ptr = peeled.as_ptr().wrapping_add(FRAME_HEADER_LEN);
        let frame = Frame::decode(peeled).unwrap();
        assert_eq!(frame.seq, 7);
        assert_eq!(frame.payload.as_ptr(), expected_ptr);
    }
}
