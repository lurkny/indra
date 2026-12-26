//! Frame distribution for hosts and watchers.
//!
//! - [`Distributor`] serves the frame stream to registered children. The
//!   host publishes frames from a [`FrameSource`].
//! - [`Upstream`] subscribes to a parent, verifies incoming frames and
//!   forwards the original bytes to the watcher's distributor.
//!
//! The child opens a unidirectional stream with a fixed-size [`Subscribe`]
//! header. The parent opens another stream to return a length-prefixed
//! [`StreamSession`] and the [`Frame`]s for that session.
//!
//! The host encodes each frame in one allocation. The watcher accumulates
//! chunks in a reusable [`BytesMut`]. It splits and freezes complete frames
//! so that the decoder and each child's QUIC stream can share the payload.
//!
//! [`FrameSource`]: crate::source::FrameSource

use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use iroh::EndpointId;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time;
use tokio_stream::StreamExt as _;
use tokio_util::codec::{Decoder, Encoder, FramedRead, LengthDelimitedCodec};
use tracing::{info, warn};

use indra_core::stream::{
    self, FRAME_HEADER_LEN, Frame, FrameError, SUBSCRIBE_LEN, Stream, StreamHeader, StreamSession,
    Subscribe,
};

use crate::source;
use crate::web::LiveState;

/// The video decoder checks real video. Only synthetic frames have a known test pattern.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PayloadCheck {
    Synthetic,
    None,
}

/// Frames buffered per child. Drop children that lag behind this.
const BROADCAST_CAPACITY: usize = 64;

/// Keep the hard deadline even when no replacement parent is available.
const UPSTREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

// Allow several round trips on slow paths and extra time for relay changes.
fn network_grace(conn: &Connection) -> Duration {
    conn.paths()
        .iter()
        .find(|p| p.is_selected())
        .map_or(Duration::from_secs(2), |path| {
            let floor = if path.is_relay() { 1500 } else { 500 };
            path.stats()
                .rtt
                .saturating_mul(6)
                .clamp(Duration::from_millis(floor), UPSTREAM_IDLE_TIMEOUT)
        })
}

/// Progress uses the local monotonic clock. Remote timestamps can reset
/// during a broadcast and cannot be compared to the watcher's clock.
#[derive(Clone)]
pub(crate) struct VideoProgress {
    start: time::Instant,
    last_ms: Arc<AtomicU64>,
    grace: Duration,
}

impl VideoProgress {
    fn new(fps: u32, network: Duration) -> Self {
        Self {
            start: time::Instant::now(),
            last_ms: Arc::default(),
            grace: network.max(Duration::from_secs(3) / fps.max(1)),
        }
    }

    fn record(&self) {
        self.last_ms
            .store(self.start.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    /// Returns true when no video has arrived within the local grace period.
    pub fn stalled(&self) -> bool {
        let last = self.start + Duration::from_millis(self.last_ms.load(Ordering::Relaxed));
        last.elapsed() >= self.grace
    }
}

/// Max bytes per `read_chunk` call on the upstream stream.
const READ_CHUNK_LEN: usize = 64 * 1024;

const MAX_METADATA_LEN: usize = 64 * 1024;
/// Leave room for the root, epoch, codec fields and length prefixes.
const SESSION_METADATA_RESERVE: usize = 128;

/// Estimate how many complete copies of the stream fit the configured link.
/// Only new subscriptions are limited. A rate spike must not evict a child.
#[derive(Debug)]
struct UploadBudget {
    kbps: u32,
    epoch: u64,
    start: Instant,
    bytes: u64,
    slots: u32,
}

impl UploadBudget {
    fn new(kbps: u32) -> Self {
        Self {
            kbps,
            epoch: 0,
            start: Instant::now(),
            bytes: 0,
            slots: 1,
        }
    }

    fn sample(&mut self, epoch: u64, bytes: usize, now: Instant) {
        if self.epoch != epoch {
            self.epoch = epoch;
            self.start = now;
            self.bytes = 0;
            self.slots = 1;
        }
        let elapsed = now.duration_since(self.start);
        if elapsed >= Duration::from_secs(2) {
            // Bytes per millisecond * 8 = kbit/s. Leave 15% for overhead.
            let rate = (self.bytes * 8).div_ceil(elapsed.as_millis() as u64).max(1);
            self.slots = (u64::from(self.kbps) * 85 / 100 / rate) as u32;
            self.start = now;
            self.bytes = 0;
        }
        self.bytes += bytes as u64;
    }
}

/// Holds a child slot until forwarding stops or the handshake is cancelled.
struct ChildRegistration<'distributor> {
    distributor: &'distributor Distributor,
    child: EndpointId,
}

impl Drop for ChildRegistration<'_> {
    fn drop(&mut self) {
        if let Ok(mut children) = self.distributor.children.lock() {
            children.remove(&self.child);
        }
    }
}

/// Fans frames out to registered children. Slow children do not stall the
/// rest. Reject children when full so they can try another parent.
#[derive(Debug)]
pub struct Distributor {
    tx: broadcast::Sender<(u64, Bytes)>,
    children: Mutex<HashSet<EndpointId>>,
    max_children: u32,
    upload: Option<Mutex<UploadBudget>>,
    root: EndpointId,
    session: watch::Sender<Option<StreamSession>>,
    // Survives the gap between publisher connections, when session is None.
    last_host_epoch: AtomicU64,
}

impl Distributor {
    /// Creates a distributor with no active session and a fixed child limit.
    pub fn new(root: EndpointId, max_children: u32) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            tx,
            children: Mutex::new(HashSet::new()),
            max_children,
            upload: None,
            root,
            session: watch::channel(None).0,
            last_host_epoch: AtomicU64::new(0),
        }
    }

    /// Limits new subscriptions using the estimated bitrate of one stream.
    #[must_use]
    pub fn with_upload_budget(mut self, kbps: Option<u32>) -> Self {
        self.upload = kbps.map(|rate| Mutex::new(UploadBudget::new(rate)));
        self
    }

    /// Starts a new epoch when the host changes its codec settings or resumes
    /// after [`Self::end_session`]. A synthetic stream has no codec header.
    pub fn set_header(&self, header: Option<StreamHeader>) -> Result<()> {
        if let Some(header) = &header {
            header.validate()?;
            let audio_len = header.audio.as_ref().map_or(0, |audio| audio.asc.len());
            let header_len = header.sps.len() + header.pps.len() + audio_len;
            anyhow::ensure!(
                header_len + SESSION_METADATA_RESERVE <= MAX_METADATA_LEN,
                "codec header too large"
            );
        }
        let boot_epoch = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .context("system clock before Unix epoch")?
                .as_nanos(),
        )
        .context("system clock exceeds epoch range")?;
        self.session.send_if_modified(|slot| {
            if slot.as_ref().is_some_and(|old| old.header == header) {
                return false;
            }
            // Header changes are serialized by the watch channel's write lock.
            let epoch = match self.last_host_epoch.load(Ordering::Relaxed) {
                0 => boot_epoch.max(1),
                previous => previous.wrapping_add(1).max(1),
            };
            self.last_host_epoch.store(epoch, Ordering::Relaxed);
            *slot = Some(StreamSession {
                root: self.root,
                epoch,
                header,
            });
            true
        });
        Ok(())
    }

    /// Stops the current stream and wakes subscribers waiting for an epoch change.
    pub fn end_session(&self) {
        self.session.send_replace(None);
    }

    /// Returns the active epoch, or `None` between publisher sessions.
    pub fn epoch(&self) -> Option<u64> {
        self.session.borrow().as_ref().map(|s| s.epoch)
    }

    /// Returns the current child limit, including occupied slots.
    pub fn capacity(&self) -> u32 {
        self.upload.as_ref().map_or(self.max_children, |budget| {
            let budget = budget.lock().expect("upload budget lock poisoned");
            self.max_children.min(budget.slots)
        })
    }

    fn register(&self, child: EndpointId) -> Result<ChildRegistration<'_>> {
        let mut children = self.children.lock().expect("children lock poisoned");
        anyhow::ensure!(!children.contains(&child), "child already subscribed");
        if children.len() >= self.capacity() as usize {
            info!(%child, "rejecting child: at capacity");
            bail!("at capacity");
        }
        children.insert(child);
        info!(%child, "child registered");
        Ok(ChildRegistration {
            distributor: self,
            child,
        })
    }

    /// Includes children waiting for the publisher to start.
    pub fn child_count(&self) -> usize {
        self.children.lock().expect("children lock poisoned").len()
    }

    /// Returns free slots. Existing children keep their slots if the upload budget decreases.
    pub fn available(&self) -> u32 {
        self.capacity().saturating_sub(self.child_count() as u32)
    }

    /// Takes a snapshot so that callers can inspect children without holding the lock.
    pub fn child_ids(&self) -> Vec<EndpointId> {
        let children = self.children.lock().expect("children lock poisoned");
        children.iter().copied().collect()
    }

    /// Subscribes to local and forwarded frames paired with their epoch.
    pub fn subscribe(&self) -> broadcast::Receiver<(u64, Bytes)> {
        self.tx.subscribe()
    }

    /// Encodes a local frame once for all subscribers.
    ///
    /// # Panics
    ///
    /// Panics if the payload exceeds [`stream::MAX_FRAME_LEN`].
    pub fn publish(&self, frame: &Frame) {
        self.publish_encoded(frame.encode());
    }

    /// Sends an encoded frame to current subscribers, if any.
    fn publish_encoded(&self, encoded: Bytes) {
        if let Some(session) = self.session.borrow().as_ref() {
            if let Some(budget) = &self.upload {
                budget.lock().expect("upload budget lock poisoned").sample(
                    session.epoch,
                    encoded.len(),
                    Instant::now(),
                );
            }
            let _ = self.tx.send((session.epoch, encoded));
        }
    }

    /// Serves a child until it disconnects, falls behind or the session changes.
    pub async fn serve_connection(&self, conn: Connection) -> Result<()> {
        let mut updates = self.session.subscribe();
        let mut subscription = time::timeout(
            UPSTREAM_IDLE_TIMEOUT,
            self.accept_subscription(&conn, &mut updates),
        )
        .await
        .context("subscription handshake timed out")??;

        let result = tokio::select! {
            result = subscription.forward() => result,
            _ = child_unresponsive(&conn) => bail!("child stopped acknowledging media"),
            _ = updates.changed() => Ok(()),
            _ = conn.closed() => Ok(()),
        };
        let _ = subscription.send.finish();
        result
    }

    async fn accept_subscription(
        &self,
        conn: &Connection,
        updates: &mut watch::Receiver<Option<StreamSession>>,
    ) -> Result<ChildSubscription<'_>> {
        let mut request = conn.accept_uni().await.context("accept subscribe stream")?;
        let mut header = [0; SUBSCRIBE_LEN];
        request
            .read_exact(&mut header)
            .await
            .context("read subscribe header")?;
        let subscribe = Subscribe::decode(&header)?;
        anyhow::ensure!(subscribe.root == self.root, "wrong stream root");
        let registration = self.register(conn.remote_id())?;
        // Release the watch guard before encoding metadata or waiting for writes.
        let session = tokio::select! {
            result = updates.wait_for(Option::is_some) =>
                result?.clone().expect("waited for a session"),
            _ = conn.closed() => bail!("child disconnected while waiting for the source"),
        };
        validate_subscription(&subscribe, &session)?;
        let metadata = session.encode()?;
        let mut metadata_frame = BytesMut::with_capacity(4 + metadata.len());
        metadata_codec().encode(Bytes::from(metadata), &mut metadata_frame)?;
        // Subscribe before writing metadata so we retain frames that arrive during the write.
        let frames = self.subscribe();
        let mut send = conn.open_uni().await.context("open data stream")?;
        send.write_chunk(metadata_frame.freeze()).await?;
        Ok(ChildSubscription {
            send,
            frames,
            registration,
            epoch: session.epoch,
        })
    }
}

/// QUIC may buffer writes to an abruptly terminated child for many seconds.
/// Only reclaim its slot if STREAM data went out and no packet came back.
/// An idle publisher by itself must not disconnect healthy children.
async fn child_unresponsive(conn: &Connection) {
    let mut previous = conn.stats();
    let mut pending_since = None;
    loop {
        time::sleep(Duration::from_secs(1)).await;
        let current = conn.stats();
        if current.udp_rx.datagrams != previous.udp_rx.datagrams {
            pending_since = None;
        } else if current.frame_tx.stream > previous.frame_tx.stream {
            pending_since.get_or_insert_with(time::Instant::now);
        }
        if let Some(since) = pending_since
            && since.elapsed() >= network_grace(conn).max(Duration::from_secs(2))
        {
            return;
        }
        previous = current;
    }
}

/// Owns the child's slot and stream for one epoch, including during cancellation.
struct ChildSubscription<'distributor> {
    send: SendStream,
    frames: broadcast::Receiver<(u64, Bytes)>,
    registration: ChildRegistration<'distributor>,
    epoch: u64,
}

impl ChildSubscription<'_> {
    async fn forward(&mut self) -> Result<()> {
        loop {
            match self.frames.recv().await {
                Ok((epoch, bytes)) if epoch == self.epoch => {
                    time::timeout(UPSTREAM_IDLE_TIMEOUT, self.send.write_chunk(bytes))
                        .await
                        .context("child write timed out")?
                        .context("write to child")?;
                }
                Err(RecvError::Lagged(skipped)) => {
                    warn!(child = %self.registration.child, skipped, "dropping slow child");
                    return Ok(());
                }
                Ok(_) | Err(RecvError::Closed) => return Ok(()),
            }
        }
    }
}

/// Both sides of the handshake must agree on the identity and epoch.
fn validate_subscription(request: &Subscribe, session: &StreamSession) -> Result<()> {
    anyhow::ensure!(
        session.root == request.root && session.epoch != 0,
        "invalid stream identity"
    );
    anyhow::ensure!(
        request.epoch == 0 || request.epoch == session.epoch,
        "stale stream epoch"
    );
    Ok(())
}

fn metadata_codec() -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .max_frame_length(MAX_METADATA_LEN)
        .new_codec()
}

#[derive(Debug)]
enum WireFrameError {
    Io(io::Error),
    Frame(FrameError),
}

impl fmt::Display for WireFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => err.fmt(f),
            Self::Frame(err) => err.fmt(f),
        }
    }
}

impl Error for WireFrameError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Frame(err) => Some(err),
        }
    }
}

impl From<io::Error> for WireFrameError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<FrameError> for WireFrameError {
    fn from(err: FrameError) -> Self {
        Self::Frame(err)
    }
}

/// Decodes wire-encoded [`Frame`] slices without copying their payloads.
#[derive(Debug, Default)]
struct WireFrameDecoder;

impl Decoder for WireFrameDecoder {
    type Item = Bytes;
    type Error = WireFrameError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < FRAME_HEADER_LEN {
            return Ok(None);
        }
        // parse_header enforces the payload-length cap before we trust it.
        let header = stream::parse_header(src)?;
        let total = FRAME_HEADER_LEN + header.payload_len.get() as usize;
        if src.len() < total {
            src.reserve(total - src.len());
            return Ok(None);
        }
        Ok(Some(src.split_to(total).freeze()))
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if let Some(frame) = self.decode(buf)? {
            return Ok(Some(frame));
        }
        if buf.is_empty() {
            Ok(None)
        } else {
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "upstream ended within a frame",
            )
            .into())
        }
    }
}

/// A successful subscription. Opening it has no effect on the current
/// distributor or playback, so an existing parent can keep streaming.
#[derive(Debug)]
pub struct Upstream {
    conn: Connection,
    frames: FramedRead<RecvStream, WireFrameDecoder>,
    session: StreamSession,
    confirmed: Option<Bytes>,
}

impl Upstream {
    /// Requests a stream and validates the parent's session before accepting any frames.
    pub async fn subscribe(conn: Connection, subscribe: Subscribe) -> Result<Self> {
        let (frames, session) = time::timeout(UPSTREAM_IDLE_TIMEOUT, async {
            let mut send = conn.open_uni().await.context("open subscribe stream")?;
            send.write_all(&subscribe.encode())
                .await
                .context("send subscribe header")?;
            send.finish()?;
            let recv = conn.accept_uni().await.context("accept data stream")?;
            let mut reader = FramedRead::with_capacity(recv, metadata_codec(), READ_CHUNK_LEN);
            let metadata = reader
                .next()
                .await
                .context("upstream closed before session metadata")?
                .context("read session metadata")?;
            let session = StreamSession::decode(&metadata)?;
            validate_subscription(&subscribe, &session)?;
            Ok::<_, anyhow::Error>((reader.map_decoder(|_| WireFrameDecoder), session))
        })
        .await
        .context("upstream handshake timed out")??;
        Ok(Self {
            conn,
            frames,
            session,
            confirmed: None,
        })
    }

    /// A backup must deliver video before it can replace a stalled parent.
    /// Retain the complete first video frame for forwarding on acceptance.
    pub async fn confirm_video(&mut self) -> Result<()> {
        if self.confirmed.is_some() {
            return Ok(());
        }
        loop {
            let wire = self
                .frames
                .next()
                .await
                .context("upstream closed before delivering video")??;
            if stream::parse_header(&wire)?.stream == Stream::Video.as_u8() {
                self.confirmed = Some(wire);
                return Ok(());
            }
        }
    }

    /// A forward-only parent must also reject incompatible codec changes.
    /// Check the subscription before retiring the old forwarding task.
    pub fn prepare(
        self,
        distributor: Arc<Distributor>,
        live: Option<&LiveState>,
    ) -> Result<PreparedUpstream> {
        if let Some(current) = distributor.session.borrow().as_ref()
            && current.epoch == self.session.epoch
        {
            anyhow::ensure!(
                current == &self.session,
                "session changed without a new epoch"
            );
        }
        if let Some(live) = live {
            live.set_session(self.session.epoch, self.session.header.as_ref())?;
        }
        Ok(PreparedUpstream {
            upstream: self,
            distributor,
        })
    }
}

/// Only a prepared upstream can start forwarding, and only to the distributor
/// whose current session it was checked against.
pub(crate) struct PreparedUpstream {
    upstream: Upstream,
    distributor: Arc<Distributor>,
}

impl PreparedUpstream {
    /// Install the session after the previous upstream has stopped publishing.
    pub fn start(self) -> (JoinHandle<Result<()>>, VideoProgress) {
        let Self {
            upstream,
            distributor,
        } = self;
        let Upstream {
            conn,
            frames,
            session,
            confirmed,
        } = upstream;
        let progress = VideoProgress::new(
            session.header.as_ref().map_or(10, |header| header.fps),
            network_grace(&conn),
        );
        let check = if session.header.is_some() {
            PayloadCheck::None
        } else {
            PayloadCheck::Synthetic
        };
        let epoch = session.epoch;
        distributor.session.send_if_modified(|old| {
            if old.as_ref() == Some(&session) {
                false
            } else {
                *old = Some(session);
                true
            }
        });
        let task = tokio::spawn(run_upstream(
            conn,
            frames,
            distributor,
            epoch,
            check,
            confirmed,
            progress.clone(),
        ));
        (task, progress)
    }
}

fn forward_wire_frame(
    wire: Bytes,
    distributor: &Distributor,
    epoch: u64,
    progress: &VideoProgress,
    stats: &mut Stats,
) -> Result<()> {
    // The decoder and the distributor share the original frame bytes.
    let frame = Frame::decode(wire.clone())?;
    if frame.stream == Stream::Video {
        progress.record();
    }
    stats.record(&frame);
    if distributor.epoch() == Some(epoch) {
        distributor.publish_encoded(wire);
    }
    Ok(())
}

/// Forward frames until the connection ends or the parent goes idle.
async fn run_upstream(
    conn: Connection,
    mut frames: FramedRead<RecvStream, WireFrameDecoder>,
    distributor: Arc<Distributor>,
    epoch: u64,
    check: PayloadCheck,
    confirmed: Option<Bytes>,
    progress: VideoProgress,
) -> Result<()> {
    let mut stats = Stats::new(check);
    if let Some(wire) = confirmed {
        forward_wire_frame(wire, &distributor, epoch, &progress, &mut stats)?;
    }
    loop {
        let next = match time::timeout(UPSTREAM_IDLE_TIMEOUT, frames.next()).await {
            Err(_) => bail!("upstream idle for {UPSTREAM_IDLE_TIMEOUT:?}"),
            Ok(next) => next,
        };
        let Some(result) = next else { break };
        let wire = result.context("read frame")?;
        forward_wire_frame(wire, &distributor, epoch, &progress, &mut stats)?;
    }
    stats.report_final(conn.remote_id());
    Ok(())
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
            // First frame of a (new) upstream: set the baseline here so the
            // seq jump after a re-parent does not count as a gap.
            info!(stream, first_seq = seq, "frame baseline set");
        }
        self.expected_seq = seq.checked_add(1);
    }
}

/// Receive-side stats: continuity, integrity, throughput. Sequence tracking
/// is per elementary stream (video/audio).
struct Stats {
    video: StreamStats,
    audio: StreamStats,
    corrupt: u64,
    check: PayloadCheck,
    window_start: Instant,
    window_frames: u64,
    window_bytes: u64,
}

impl Stats {
    fn new(check: PayloadCheck) -> Self {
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
        match frame.stream {
            Stream::Video => {
                self.video.record(frame.seq, "video");
                // Video drives the reporting interval for both streams.
                self.window_frames += 1;
            }
            Stream::Audio => self.audio.record(frame.seq, "audio"),
        }

        if self.check == PayloadCheck::Synthetic
            && !source::verify_synthetic_payload(frame.seq, &frame.payload)
        {
            self.corrupt += 1;
            warn!(seq = frame.seq, "corrupt frame payload");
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
pub(crate) async fn test_endpoint() -> Result<iroh::Endpoint> {
    Ok(iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")?
        .alpns(vec![indra_core::STREAM_ALPN.to_vec()])
        .bind()
        .await?)
}

#[cfg(test)]
mod tests {
    use indra_core::stream::MAX_FRAME_LEN;

    use super::*;

    fn id(byte: u8) -> EndpointId {
        iroh::SecretKey::from_bytes(&[byte; 32]).public()
    }

    #[tokio::test(start_paused = true)]
    async fn probe_grace_accounts_for_network_and_low_frame_rates() {
        let slow = VideoProgress::new(1, Duration::from_millis(500));
        let fast = VideoProgress::new(30, Duration::from_millis(500));
        let relay = VideoProgress::new(30, Duration::from_millis(1500));
        time::advance(Duration::from_secs(1)).await;
        assert!(fast.stalled());
        assert!(!relay.stalled());
        assert!(!slow.stalled());
        time::advance(Duration::from_secs(2)).await;
        assert!(relay.stalled());
        assert!(slow.stalled());
        slow.clone().record();
        assert!(!slow.stalled());
    }

    #[test]
    fn upload_budget_uses_one_copy_of_the_stream_and_resets_on_epoch_change() {
        let host = Distributor::new(id(0), 3).with_upload_budget(Some(10_000));
        let start = Instant::now();
        let sample = |epoch, bytes, seconds| {
            host.upload.as_ref().unwrap().lock().unwrap().sample(
                epoch,
                bytes,
                start + Duration::from_secs(seconds),
            )
        };
        sample(1, 1_000_000, 0);
        let child = host.register(id(1)).unwrap();
        assert_eq!(host.available(), 0);
        sample(1, 500_000, 2); // 4 Mbit/s per copy.
        assert_eq!(host.available(), 1);
        sample(1, 3_000_000, 4); // 2 Mbit/s, capped by --capacity.
        assert_eq!(host.capacity(), 3);
        sample(1, 1, 6); // 12 Mbit/s. Keep the existing child.
        assert_eq!(host.child_count(), 1);
        assert!(host.register(id(2)).is_err());
        drop(child);
        sample(2, 1, 7);
        assert_eq!(host.available(), 1);
    }

    #[test]
    fn registrations_reject_duplicates_and_release_capacity() {
        let distributor = Distributor::new(id(0), 2);
        let first = distributor.register(id(1)).unwrap();
        assert!(distributor.register(id(1)).is_err());
        let second = distributor.register(id(2)).unwrap();
        assert!(distributor.register(id(3)).is_err());
        drop(first);
        assert_eq!(distributor.child_ids(), vec![id(2)]);
        drop(second);
        assert_eq!(distributor.available(), 2);
    }

    #[tokio::test]
    async fn concurrent_admission_and_cancellation_preserve_capacity() {
        let distributor = Arc::new(Distributor::new(id(0), 1));
        let barrier = Arc::new(tokio::sync::Barrier::new(17));
        let mut tasks = Vec::new();
        for byte in 1..=16 {
            let distributor = Arc::clone(&distributor);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                let registration = distributor.register(id(byte));
                barrier.wait().await;
                std::future::pending::<()>().await;
                drop(registration);
            }));
        }
        barrier.wait().await;
        assert_eq!(distributor.child_count(), 1);
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
        assert_eq!(distributor.available(), 1);
    }

    async fn connections() -> Result<(iroh::Endpoint, iroh::Endpoint, Connection, Connection)> {
        let server = test_endpoint().await?;
        let client = test_endpoint().await?;
        let (client_conn, server_conn) = time::timeout(Duration::from_secs(5), async {
            tokio::try_join!(
                async {
                    client
                        .connect(server.addr(), indra_core::STREAM_ALPN)
                        .await
                        .context("connect test peer")
                },
                async {
                    server
                        .accept()
                        .await
                        .context("accept test peer")?
                        .await
                        .context("complete test handshake")
                },
            )
        })
        .await??;
        Ok((server, client, server_conn, client_conn))
    }

    fn serve_child(host: &Arc<Distributor>, conn: Connection) -> JoinHandle<Result<()>> {
        let host = Arc::clone(host);
        tokio::spawn(async move { host.serve_connection(conn).await })
    }

    #[test]
    fn only_requests_can_use_a_wildcard_epoch() {
        let request = |epoch| Subscribe { root: id(1), epoch };
        let mut session = StreamSession {
            root: id(1),
            epoch: 42,
            header: None,
        };
        assert!(validate_subscription(&request(0), &session).is_ok());
        assert!(validate_subscription(&request(42), &session).is_ok());
        assert!(validate_subscription(&request(41), &session).is_err());
        session.epoch = 0;
        assert!(validate_subscription(&request(0), &session).is_err());
        session.epoch = 42;
        session.root = id(2);
        assert!(validate_subscription(&request(0), &session).is_err());
    }

    #[tokio::test]
    async fn closing_a_waiting_subscription_releases_the_slot() -> Result<()> {
        let (server, client, server_conn, client_conn) = connections().await?;
        let host = Arc::new(Distributor::new(server.id(), 1));
        let serving = serve_child(&host, server_conn);
        let mut send = client_conn.open_uni().await?;
        send.write_all(
            &Subscribe {
                root: server.id(),
                epoch: 0,
            }
            .encode(),
        )
        .await?;
        send.finish()?;
        time::timeout(Duration::from_secs(2), async {
            while host.child_count() == 0 {
                tokio::task::yield_now().await;
            }
            client_conn.close(0u32.into(), b"leaving");
            serving.await
        })
        .await??
        .unwrap_err();
        assert_eq!(host.available(), 1);
        client.close().await;
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn late_subscriber_receives_metadata_and_epoch_change_ends_stream() -> Result<()> {
        let (server, client, server_conn, client_conn) = connections().await?;
        let host = Arc::new(Distributor::new(server.id(), 1));
        host.set_header(None)?;
        let serving = serve_child(&host, server_conn);
        let watcher = Arc::new(Distributor::new(server.id(), 0));
        let mut frames = watcher.subscribe();
        let mut metadata = watcher.session.subscribe();
        let upstream = Upstream::subscribe(
            client_conn,
            Subscribe {
                root: server.id(),
                epoch: 0,
            },
        )
        .await?;
        assert!(watcher.session.borrow().is_none());
        let prepared = upstream.prepare(watcher, Some(&LiveState::new()))?;
        assert!(metadata.borrow().is_none());
        let (upstream, _) = prepared.start();
        let session = time::timeout(Duration::from_secs(2), metadata.wait_for(Option::is_some))
            .await??
            .clone()
            .unwrap();
        assert_eq!(Some(&session), host.session.borrow().as_ref());
        host.publish(&Frame {
            seq: 0,
            timestamp_ms: 0,
            stream: Stream::Video,
            payload: Bytes::from_static(b"sample"),
        });
        let (epoch, wire) = time::timeout(Duration::from_secs(2), frames.recv()).await??;
        assert_eq!(epoch, session.epoch);
        assert_eq!(Frame::decode(wire)?.payload.as_ref(), b"sample");
        host.session
            .send_modify(|session| session.as_mut().unwrap().epoch += 1);
        // Finishing or closing the old connection must unblock healing.
        let _ended = time::timeout(Duration::from_secs(2), upstream).await??;
        serving.await??;
        assert_eq!(host.available(), 1);
        client.close().await;
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn subscriptions_reject_wrong_roots_and_stale_epochs() -> Result<()> {
        for wrong_root in [true, false] {
            let (server, client, server_conn, client_conn) = connections().await?;
            let host = Arc::new(Distributor::new(server.id(), 1));
            host.set_header(None)?;
            let serving = serve_child(&host, server_conn);
            let mut send = client_conn.open_uni().await?;
            send.write_all(
                &Subscribe {
                    root: if wrong_root { id(42) } else { server.id() },
                    epoch: 1,
                }
                .encode(),
            )
            .await?;
            send.finish()?;
            let error = time::timeout(Duration::from_secs(2), serving)
                .await??
                .unwrap_err();
            assert!(error.to_string().contains(if wrong_root {
                "wrong stream root"
            } else {
                "stale stream epoch"
            }));
            assert_eq!(host.available(), 1);
            client.close().await;
            server.close().await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn stalled_upstream_handshake_times_out() -> Result<()> {
        let (server, client, server_conn, client_conn) = connections().await?;
        time::pause();
        let upstream = tokio::spawn(Upstream::subscribe(
            client_conn,
            Subscribe {
                root: server.id(),
                epoch: 0,
            },
        ));
        let mut request = server_conn.accept_uni().await?;
        request.read_exact(&mut [0; SUBSCRIBE_LEN]).await?;
        time::advance(UPSTREAM_IDLE_TIMEOUT + Duration::from_secs(1)).await;
        assert!(
            upstream
                .await?
                .unwrap_err()
                .to_string()
                .contains("upstream handshake timed out")
        );
        time::resume();
        client.close().await;
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn stalled_child_handshake_times_out() -> Result<()> {
        let (server, client, server_conn, _client_conn) = connections().await?;
        let host = Distributor::new(server.id(), 1);
        time::pause();
        assert!(
            host.serve_connection(server_conn)
                .await
                .unwrap_err()
                .to_string()
                .contains("subscription handshake timed out")
        );
        assert_eq!(host.available(), 1);
        time::resume();
        client.close().await;
        server.close().await;
        Ok(())
    }

    fn frame_bytes(seq: u64, payload: &[u8]) -> Bytes {
        Frame {
            seq,
            timestamp_ms: 0,
            stream: Stream::Video,
            payload: Bytes::copy_from_slice(payload),
        }
        .encode()
    }

    #[test]
    fn peel_waits_for_full_header_and_payload() {
        let mut decoder = WireFrameDecoder;
        let wire = frame_bytes(1, b"hello");
        // Partial header: nothing peeled, bytes retained.
        let mut buf = BytesMut::from(&wire[..FRAME_HEADER_LEN - 1]);
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);
        assert_eq!(buf.len(), FRAME_HEADER_LEN - 1);
        assert!(
            decoder
                .decode_eof(&mut buf)
                .unwrap_err()
                .to_string()
                .contains("upstream ended within a frame")
        );
        // Complete header but partial payload: still nothing.
        buf.extend_from_slice(&wire[FRAME_HEADER_LEN - 1..wire.len() - 2]);
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);
        // Rest of the payload: one frame, buffer drained.
        buf.extend_from_slice(&wire[wire.len() - 2..]);
        assert_eq!(
            decoder.decode(&mut buf).unwrap().as_deref(),
            Some(&wire[..])
        );
        assert!(buf.is_empty());
        assert_eq!(decoder.decode_eof(&mut buf).unwrap(), None);
    }

    #[test]
    fn peel_handles_multiple_frames_per_chunk() {
        let mut decoder = WireFrameDecoder;
        let a = frame_bytes(1, b"aaa");
        let b = frame_bytes(2, b"bb");
        let mut buf = BytesMut::from(&a[..]);
        buf.extend_from_slice(&b);
        assert_eq!(decoder.decode(&mut buf).unwrap().as_deref(), Some(&a[..]));
        assert_eq!(decoder.decode(&mut buf).unwrap().as_deref(), Some(&b[..]));
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);
    }

    #[test]
    fn peel_rejects_oversized_payload_len() {
        let mut decoder = WireFrameDecoder;
        let mut wire = frame_bytes(1, b"").to_vec();
        wire[16..20].copy_from_slice(&(MAX_FRAME_LEN + 1).to_be_bytes());
        let mut buf = BytesMut::from(&wire[..]);
        std::assert_matches!(
            decoder.decode(&mut buf),
            Err(WireFrameError::Frame(FrameError::TooLong { .. }))
        );
    }

    #[test]
    fn peeled_frame_decodes_zero_copy() {
        let mut decoder = WireFrameDecoder;
        let wire = frame_bytes(7, b"payload-bytes");
        let mut buf = BytesMut::from(&wire[..]);
        let peeled = decoder.decode(&mut buf).unwrap().unwrap();
        let expected_ptr = peeled.as_ptr().wrapping_add(FRAME_HEADER_LEN);
        let frame = Frame::decode(peeled).unwrap();
        assert_eq!(frame.seq, 7);
        assert_eq!(frame.payload.as_ptr(), expected_ptr);
    }
}
