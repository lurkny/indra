//! indra: p2p live-video distribution over iroh.
//!
//! - `indra host` runs a stream host: persistent identity, gossip control
//!   plane, a media source (synthetic, or H.264 Annex B via `--source`), and
//!   a join ticket.
//! - `indra watch` subscribes to a host (or another watcher via
//!   `--parent-ticket`), consumes its frame stream, re-serves it to its own
//!   children, and remuxes it for browser playback over local HTTP.

mod annexb;
mod data_plane;
mod fmp4;
mod source;
mod tree;
mod ts;
mod web;

use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use bytes::BytesMut;
use clap::{Parser, Subcommand, ValueEnum};
use data_plane::{Distributor, PayloadCheck};
use indra_core::{
    STREAM_ALPN,
    control::{self, ControlMessage},
    stream::{Frame, StreamHeader},
};
use iroh::{
    Endpoint, EndpointId, RelayMode, SecretKey,
    address_lookup::memory::MemoryLookup,
    endpoint::{Connection, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};
use iroh_gossip::{
    api::{Event, GossipReceiver, GossipSender},
    net::{GOSSIP_ALPN, Gossip},
};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use iroh_tickets::endpoint::EndpointTicket;
use source::{FrameSource, SyntheticSource};
use tokio::sync::mpsc;
use tracing::{info, warn};
use web::LiveState;

/// How often the synthetic source emits a frame.
const SOURCE_INTERVAL: Duration = Duration::from_millis(100);
/// Synthetic frame payload size (2 KiB → ~20 KiB/s per stream).
const SOURCE_PAYLOAD_LEN: usize = 2048;

#[derive(Parser)]
#[command(name = "indra", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a stream host.
    Host {
        /// File holding the host's persistent secret key. Created on first run.
        #[arg(long)]
        key_file: PathBuf,
        /// Maximum number of children to serve.
        #[arg(long, default_value_t = 8)]
        capacity: u32,
        /// H.264 Annex B source: a `.h264` file (looped), or `-` to ingest
        /// a live Annex B stream from stdin, e.g.
        ///   ffmpeg -f x11grab -framerate 30 -i :0.0 -c:v libx264 -tune zerolatency -bf 0 -g 30 -f h264 - | indra host --source -
        /// Without this flag, a synthetic test pattern is streamed.
        #[arg(long, verbatim_doc_comment)]
        source: Option<PathBuf>,
        /// Nominal frame rate for `--source` pacing and segment duration.
        #[arg(long, default_value_t = 30)]
        fps: u32,
    },
    /// Watch a stream, given a host ticket.
    Watch {
        /// Ticket printed by `indra host`. Bootstraps gossip and, unless
        /// `--parent-ticket` is given, is also the initial data-plane parent.
        #[arg(long)]
        ticket: String,
        /// Relay usage. `disabled` is useful for LAN-only development.
        #[arg(long, value_enum, default_value_t = RelayModeArg::Default)]
        relay_mode: RelayModeArg,
        /// Ticket of another watcher to subscribe to instead of the host.
        /// Pins the parent, disabling automatic selection and healing.
        #[arg(long)]
        parent_ticket: Option<String>,
        /// Maximum number of children to serve; announced to potential
        /// children as available capacity.
        #[arg(long, default_value_t = 4)]
        capacity: u32,
        /// HTTP port for the local playback server (127.0.0.1 only). If
        /// taken, an ephemeral port is chosen and reported.
        #[arg(long, default_value_t = web::DEFAULT_PORT)]
        port: u16,
        /// Do not open the player page in a browser on startup.
        #[arg(long)]
        no_open: bool,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RelayModeArg {
    Default,
    Disabled,
}

impl From<RelayModeArg> for RelayMode {
    fn from(arg: RelayModeArg) -> Self {
        match arg {
            RelayModeArg::Default => RelayMode::Default,
            RelayModeArg::Disabled => RelayMode::Disabled,
        }
    }
}

/// Server side of the `indra/stream/0` data-plane protocol: registers each
/// incoming connection as a child of the shared [`Distributor`].
#[derive(Debug, Clone)]
struct StreamProtocol {
    distributor: Arc<Distributor>,
}

impl ProtocolHandler for StreamProtocol {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        self.distributor
            .serve_connection(connection)
            .await
            .map_err(|err| AcceptError::from_boxed(err.into()))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();

    match cli.command {
        Command::Host {
            key_file,
            capacity,
            source,
            fps,
        } => host(&key_file, capacity, source.as_deref(), fps).await,
        Command::Watch {
            ticket,
            relay_mode,
            parent_ticket,
            capacity,
            port,
            no_open,
        } => {
            watch(
                &ticket,
                relay_mode,
                parent_ticket.as_deref(),
                capacity,
                port,
                no_open,
            )
            .await
        }
    }
}

async fn host(key_file: &Path, capacity: u32, source_path: Option<&Path>, fps: u32) -> Result<()> {
    let secret_key = load_or_generate_key(key_file)?;
    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(secret_key)
        .address_lookup(MdnsAddressLookup::builder())
        .bind()
        .await
        .context("failed to bind endpoint")?;
    info!(id = %endpoint.id(), "endpoint bound");

    let gossip = Gossip::builder().spawn(endpoint.clone());
    let distributor = Arc::new(Distributor::new(capacity));
    let router = Router::builder(endpoint.clone())
        .accept(GOSSIP_ALPN, gossip.clone())
        .accept(
            STREAM_ALPN,
            StreamProtocol {
                distributor: distributor.clone(),
            },
        )
        .accept(iroh_ping::ALPN, iroh_ping::Ping::new())
        .spawn();

    // Wait until we are connected to a home relay so the ticket below
    // contains usable addressing information.
    endpoint.online().await;
    let ticket = EndpointTicket::new(endpoint.addr());
    println!("host ticket: {ticket}");

    let topic = control::control_topic();
    info!(%topic, "joining control gossip topic");
    let (sender, receiver) = gossip.subscribe(topic, vec![]).await?.split();
    let logger = tokio::spawn(log_gossip_events(receiver));

    // Pick the media source. The codec header travels via a shared slot:
    // prefilled for the file source, filled later for live stdin ingest
    // (SPS/PPS arrive with the first bytes), `None` forever for synthetic
    // (which broadcasts an empty header instead).
    let header_slot = Arc::new(Mutex::new(None));
    let (driver, announce_empty) = match source_path {
        Some(path) if path == Path::new("-") => {
            info!("ingesting live H.264 Annex B stream from stdin");
            (
                tokio::spawn(run_live_source(
                    distributor.clone(),
                    header_slot.clone(),
                    fps,
                )),
                false,
            )
        }
        Some(path) => {
            let source = annexb::AnnexBSource::open(path, fps)
                .with_context(|| format!("failed to open source {}", path.display()))?;
            info!(
                path = %path.display(),
                aus = source.au_count(),
                fps,
                "streaming H.264 Annex B source"
            );
            annexb::warn_if_browser_incompatible(&source.stream_header().sps);
            *header_slot.lock().unwrap() = Some(source.stream_header());
            (tokio::spawn(run_source(source, distributor.clone())), false)
        }
        None => {
            let source = SyntheticSource::new(SOURCE_INTERVAL, SOURCE_PAYLOAD_LEN);
            (tokio::spawn(run_source(source, distributor.clone())), true)
        }
    };
    let announcer = tokio::spawn(host_announce_loop(
        sender,
        endpoint.id(),
        distributor,
        header_slot,
        announce_empty,
    ));

    tokio::signal::ctrl_c().await?;
    info!("shutting down");
    router.shutdown().await.map_err(|e| anyhow!("{e}"))?;
    logger.abort();
    driver.abort();
    announcer.abort();
    Ok(())
}

/// Reads a live stream from stdin and publishes frames as they arrive — no
/// artificial pacing: the producer (live capture, or `ffmpeg -re`) paces in
/// real time. Auto-detects the container: MPEG-TS (0x47 sync recurring
/// every 188 bytes) is demuxed into H.264 video + AAC audio; anything else
/// is treated as raw H.264 Annex B. On EOF publishing stops, but the
/// process keeps serving its children.
async fn run_live_source(
    distributor: Arc<Distributor>,
    header_slot: Arc<Mutex<Option<StreamHeader>>>,
    fps: u32,
) {
    use tokio::io::AsyncReadExt as _;

    let mut stdin = tokio::io::stdin();
    let mut initial = BytesMut::new();
    let mut chunk = [0u8; 64 * 1024];
    // Read ahead until the format can be detected (or EOF).
    while initial.len() < ts::TS_DETECT_LEN * 2 {
        match stdin.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => initial.extend_from_slice(&chunk[..n]),
            Err(err) => {
                warn!("stdin read error: {err}; still serving children");
                return;
            }
        }
    }

    if ts::looks_like_ts(&initial) {
        info!("stdin format auto-detected: MPEG-TS (H.264 + AAC)");
        ts_ingest(&mut stdin, &initial, &distributor, &header_slot, fps).await;
    } else {
        info!("stdin format auto-detected: raw H.264 Annex B");
        annexb_ingest(&mut stdin, &initial, &distributor, &header_slot, fps).await;
    }
}

/// Publishes one frame with a per-stream sequence number, logging every
/// 100th frame per stream.
fn publish_frame(
    distributor: &Arc<Distributor>,
    seqs: &mut [u64; 2],
    stream: indra_core::stream::Stream,
    ts_ms: u64,
    payload: bytes::Bytes,
) {
    let idx = stream.as_u8() as usize;
    let seq = seqs[idx];
    let frame = Frame {
        seq,
        timestamp_ms: ts_ms,
        stream,
        payload,
    };
    if seq.is_multiple_of(100) {
        info!(
            ?stream,
            seq,
            children = distributor.child_count(),
            "live source"
        );
    }
    seqs[idx] += 1;
    distributor.publish(&frame);
}

/// Stores the video codec config in the shared header slot, preserving any
/// audio config already discovered (TS mode).
fn set_video_header(
    header_slot: &Arc<Mutex<Option<StreamHeader>>>,
    sps: Vec<u8>,
    pps: Vec<u8>,
    fps: u32,
    audio: Option<indra_core::stream::AudioConfig>,
) {
    // Note: an SPS/PPS change mid-stream (e.g. resolution switch) updates
    // the header in place. Proper handling needs an epoch bump so watchers
    // re-init their decoders — future work.
    info!("codec config parsed from live stream");
    annexb::warn_if_browser_incompatible(&sps);
    *header_slot.lock().unwrap() = Some(StreamHeader {
        codec: indra_core::stream::Codec::H264,
        sps,
        pps,
        fps,
        audio,
    });
}

/// Raw Annex B ingest (previous `--source -` behavior, unchanged).
async fn annexb_ingest(
    stdin: &mut tokio::io::Stdin,
    initial: &[u8],
    distributor: &Arc<Distributor>,
    header_slot: &Arc<Mutex<Option<StreamHeader>>>,
    fps: u32,
) {
    use tokio::io::AsyncReadExt as _;

    let mut splitter = annexb::AuSplitter::new();
    let mut seqs = [0u64; 2];
    let mut chunk = [0u8; 64 * 1024];

    for au in splitter.feed(initial) {
        publish_frame(
            distributor,
            &mut seqs,
            indra_core::stream::Stream::Video,
            source::now_ms(),
            au,
        );
    }
    if let Some((sps, pps)) = splitter.take_codec_change() {
        set_video_header(header_slot, sps, pps, fps, None);
    }

    loop {
        match stdin.read(&mut chunk).await {
            Ok(0) => {
                for au in splitter.finish() {
                    publish_frame(
                        distributor,
                        &mut seqs,
                        indra_core::stream::Stream::Video,
                        source::now_ms(),
                        au,
                    );
                }
                info!(
                    frames = seqs[0],
                    "source ended (stdin EOF); still serving children"
                );
                return;
            }
            Ok(n) => {
                for au in splitter.feed(&chunk[..n]) {
                    publish_frame(
                        distributor,
                        &mut seqs,
                        indra_core::stream::Stream::Video,
                        source::now_ms(),
                        au,
                    );
                }
                // SPS/PPS can be captured without an AU completing.
                if let Some((sps, pps)) = splitter.take_codec_change() {
                    set_video_header(header_slot, sps, pps, fps, None);
                }
            }
            Err(err) => {
                warn!("stdin read error: {err}; still serving children");
                return;
            }
        }
    }
}

/// MPEG-TS ingest: demuxes to H.264 video + AAC audio. Video PES payloads
/// feed the Annex B AU splitter, audio PES payloads the ADTS splitter.
/// Frame timestamps come from the PES PTS (90 kHz → ms): this is the A/V
/// sync clock. Video AUs complete when the *next* frame's PES arrives, so
/// an AU inherits the previous video PES's PTS (exact for one frame per
/// PES, which is what ffmpeg writes).
async fn ts_ingest(
    stdin: &mut tokio::io::Stdin,
    initial: &[u8],
    distributor: &Arc<Distributor>,
    header_slot: &Arc<Mutex<Option<StreamHeader>>>,
    fps: u32,
) {
    use tokio::io::AsyncReadExt as _;

    let mut demux = ts::TsDemuxer::new();
    let mut video = annexb::AuSplitter::new();
    let mut audio = ts::AdtsSplitter::new();
    let mut seqs = [0u64; 2];
    let mut chunk = [0u8; 64 * 1024];

    let mut cur_pts: Option<u64> = None;
    let mut prev_pts: Option<u64> = None;
    let mut audio_pts: Option<u64> = None;
    let mut audio_idx: u64 = 0;
    let mut audio_cfg: Option<indra_core::stream::AudioConfig> = None;
    let mut sample_rate = 48_000u64;

    let mut feed = |data: &[u8]| {
        let events = demux.feed(data);
        if demux.take_streams_changed() {
            info!(
                video_pid = ?demux.video_pid(),
                audio_pid = ?demux.audio_pid(),
                "TS elementary streams discovered"
            );
        }
        for ev in events {
            match ev.stream {
                ts::PesStream::Video => {
                    prev_pts = cur_pts;
                    cur_pts = ev.pts_90k;
                    let ts_ms = prev_pts.or(cur_pts).unwrap_or(0) / 90;
                    for au in video.feed(&ev.data) {
                        publish_frame(
                            distributor,
                            &mut seqs,
                            indra_core::stream::Stream::Video,
                            ts_ms,
                            au,
                        );
                    }
                    if let Some((sps, pps)) = video.take_codec_change() {
                        set_video_header(header_slot, sps, pps, fps, audio_cfg.clone());
                    }
                }
                ts::PesStream::Audio => {
                    audio_pts = ev.pts_90k;
                    audio_idx = 0;
                    for frame in audio.feed(&ev.data) {
                        let ts_ms =
                            audio_pts.unwrap_or(0) / 90 + audio_idx * 1024 * 1000 / sample_rate;
                        publish_frame(
                            distributor,
                            &mut seqs,
                            indra_core::stream::Stream::Audio,
                            ts_ms,
                            frame,
                        );
                        audio_idx += 1;
                    }
                    if let Some(cfg) = audio.take_codec_change() {
                        sample_rate = u64::from(cfg.sample_rate);
                        info!(
                            sample_rate = cfg.sample_rate,
                            channels = cfg.channels,
                            "audio codec config parsed from TS"
                        );
                        audio_cfg = Some(cfg);
                        if let Some(h) = header_slot.lock().unwrap().as_mut() {
                            h.audio = audio_cfg.clone();
                        }
                    }
                }
            }
        }
    };

    feed(initial);
    loop {
        match stdin.read(&mut chunk).await {
            Ok(0) => {
                for ev in demux.finish() {
                    let tail = match ev.stream {
                        ts::PesStream::Video => video.feed(&ev.data),
                        ts::PesStream::Audio => {
                            for frame in audio.feed(&ev.data) {
                                let ts_ms = audio_pts.unwrap_or(0) / 90
                                    + audio_idx * 1024 * 1000 / sample_rate;
                                publish_frame(
                                    distributor,
                                    &mut seqs,
                                    indra_core::stream::Stream::Audio,
                                    ts_ms,
                                    frame,
                                );
                                audio_idx += 1;
                            }
                            Vec::new()
                        }
                    };
                    let ts_ms = cur_pts.unwrap_or(0) / 90;
                    for au in tail {
                        publish_frame(
                            distributor,
                            &mut seqs,
                            indra_core::stream::Stream::Video,
                            ts_ms,
                            au,
                        );
                    }
                }
                for au in video.finish() {
                    publish_frame(
                        distributor,
                        &mut seqs,
                        indra_core::stream::Stream::Video,
                        cur_pts.unwrap_or(0) / 90,
                        au,
                    );
                }
                info!(
                    video_frames = seqs[0],
                    audio_frames = seqs[1],
                    "source ended (stdin EOF); still serving children"
                );
                return;
            }
            Ok(n) => feed(&chunk[..n]),
            Err(err) => {
                warn!("stdin read error: {err}; still serving children");
                return;
            }
        }
    }
}

/// Periodically broadcasts the host's Announce (depth 0) and, once the
/// codec header is known, StreamMeta. With `announce_empty` (synthetic
/// source) an empty header is broadcast from the start; otherwise
/// StreamMeta is skipped until the header slot is filled (live ingest).
async fn host_announce_loop(
    sender: GossipSender,
    self_id: EndpointId,
    distributor: Arc<Distributor>,
    header_slot: Arc<Mutex<Option<StreamHeader>>>,
    announce_empty: bool,
) {
    let mut tick = tokio::time::interval(tree::ANNOUNCE_INTERVAL);
    loop {
        tick.tick().await;
        tree::broadcast_control(
            &sender,
            &ControlMessage::Announce {
                endpoint_id: self_id,
                capacity: distributor.available(),
                depth: 0,
                parent: None,
            },
        )
        .await;
        let header = {
            let slot = header_slot.lock().unwrap();
            match &*slot {
                Some(header) => Some(header.encode()),
                None if announce_empty => Some(Vec::new()),
                None => None,
            }
        };
        if let Some(header) = header {
            tree::broadcast_control(
                &sender,
                &ControlMessage::StreamMeta {
                    root: self_id,
                    epoch: 0,
                    header,
                },
            )
            .await;
        }
    }
}

/// Pulls frames from the source and publishes them to all children.
async fn run_source<S: FrameSource>(source: S, distributor: Arc<Distributor>) {
    let mut source = source;
    let mut interval = tokio::time::interval(source.interval());
    loop {
        interval.tick().await;
        let frame = source.next_frame();
        if frame.seq.is_multiple_of(100) {
            info!(
                seq = frame.seq,
                children = distributor.child_count(),
                "source"
            );
        }
        distributor.publish(&frame);
    }
}

async fn watch(
    ticket: &str,
    relay_mode: RelayModeArg,
    parent_ticket: Option<&str>,
    capacity: u32,
    port: u16,
    no_open: bool,
) -> Result<()> {
    let ticket: EndpointTicket = ticket.parse().context("invalid ticket")?;
    let parent_ticket = parent_ticket
        .map(|t| t.parse::<EndpointTicket>().context("invalid parent ticket"))
        .transpose()?;
    let root = ticket.endpoint_addr().id;
    info!(%root, pinned = parent_ticket.is_some(), "joining control plane via ticket");

    // Feed the tickets' addresses into a memory lookup so they are dialable.
    let memory_lookup = MemoryLookup::new();
    memory_lookup.add_endpoint_info(ticket.endpoint_addr().clone());
    if let Some(parent) = &parent_ticket {
        memory_lookup.add_endpoint_info(parent.endpoint_addr().clone());
    }

    let relay_mode: RelayMode = relay_mode.into();
    let endpoint = Endpoint::builder(presets::N0)
        .relay_mode(relay_mode.clone())
        .address_lookup(memory_lookup)
        .address_lookup(MdnsAddressLookup::builder())
        .bind()
        .await
        .context("failed to bind endpoint")?;
    info!(id = %endpoint.id(), "endpoint bound");

    let gossip = Gossip::builder().spawn(endpoint.clone());
    let distributor = Arc::new(Distributor::new(capacity));
    let router = Router::builder(endpoint.clone())
        .accept(GOSSIP_ALPN, gossip.clone())
        .accept(
            STREAM_ALPN,
            StreamProtocol {
                distributor: distributor.clone(),
            },
        )
        .accept(iroh_ping::ALPN, iroh_ping::Ping::new())
        .spawn();

    // Print our own ticket so other watchers can use us as their parent.
    // Without relays there is nothing to wait for first.
    if !matches!(relay_mode, RelayMode::Disabled) {
        endpoint.online().await;
    }
    let own_ticket = EndpointTicket::new(endpoint.addr());
    println!("watch ticket: {own_ticket}");

    let topic = control::control_topic();
    info!(%topic, "joining control gossip topic");
    let (sender, receiver) = gossip.subscribe(topic, vec![root]).await?.split();

    // Playback: remux state, shared payload-verification mode, segmenter,
    // and the local HTTP server.
    let live = LiveState::new();
    let check = Arc::new(Mutex::new(PayloadCheck::Unknown));
    let segmenter = tokio::spawn(web::run_segmenter(live.clone(), distributor.clone()));
    let web_task = tokio::spawn({
        let live = live.clone();
        async move {
            if let Err(err) = web::serve(live, port, no_open).await {
                warn!("playback server failed: {err:#}");
            }
        }
    });

    let (tx, rx) = mpsc::channel(64);
    let pump = tokio::spawn(pump_gossip_events(receiver, tx, live, check.clone()));

    // The tree node owns parent selection, healing, and our announcements.
    let node = tree::TreeNode::new(
        endpoint.clone(),
        sender,
        distributor,
        root,
        ticket.endpoint_addr().clone(),
        parent_ticket.map(|t| t.endpoint_addr().clone()),
        check,
    );
    let tree_task = tokio::spawn(node.run(rx));

    tokio::signal::ctrl_c().await?;
    info!("shutting down");
    router.shutdown().await.map_err(|e| anyhow!("{e}"))?;
    pump.abort();
    tree_task.abort();
    segmenter.abort();
    web_task.abort();
    Ok(())
}

/// Forwards decoded control messages from the gossip topic to the tree node
/// and logs membership events, until the topic closes. Side effects for
/// `StreamMeta`: caches the codec config for the remuxer and flips the
/// payload-verification mode to match the source type.
async fn pump_gossip_events(
    mut receiver: GossipReceiver,
    tx: mpsc::Sender<ControlMessage>,
    live: Arc<LiveState>,
    check: Arc<Mutex<PayloadCheck>>,
) {
    use n0_future::StreamExt as _;

    while let Some(event) = receiver.next().await {
        match event {
            Ok(Event::Received(message)) => match control::decode(&message.content) {
                Ok(decoded) => {
                    if let ControlMessage::StreamMeta { header, .. } = &decoded {
                        handle_stream_meta(header, &live, &check);
                    }
                    if tx.send(decoded).await.is_err() {
                        return;
                    }
                }
                Err(err) => warn!(
                    from = %message.delivered_from,
                    "failed to decode control message: {err}"
                ),
            },
            Ok(Event::NeighborUp(id)) => info!(%id, "neighbor up"),
            Ok(Event::NeighborDown(id)) => info!(%id, "neighbor down"),
            Ok(Event::Lagged) => warn!("gossip event stream lagged, messages dropped"),
            Err(err) => warn!("gossip error: {err}"),
        }
    }
}

fn handle_stream_meta(header: &[u8], live: &Arc<LiveState>, check: &Arc<Mutex<PayloadCheck>>) {
    if header.is_empty() {
        // Synthetic source: enable pattern verification.
        *check.lock().unwrap() = PayloadCheck::Synthetic;
        return;
    }
    match StreamHeader::decode(header) {
        Ok(stream_header) => {
            *check.lock().unwrap() = PayloadCheck::None;
            live.set_header(stream_header);
        }
        Err(err) => warn!("failed to decode stream header: {err}"),
    }
}

/// Logs control-plane gossip events until the topic closes.
async fn log_gossip_events(mut receiver: GossipReceiver) {
    use n0_future::StreamExt as _;

    while let Some(event) = receiver.next().await {
        match event {
            Ok(Event::Received(message)) => match control::decode(&message.content) {
                Ok(decoded) => info!(
                    from = %message.delivered_from,
                    ?decoded,
                    "control message"
                ),
                Err(err) => warn!(
                    from = %message.delivered_from,
                    "failed to decode control message: {err}"
                ),
            },
            Ok(Event::NeighborUp(id)) => info!(%id, "neighbor up"),
            Ok(Event::NeighborDown(id)) => info!(%id, "neighbor down"),
            Ok(Event::Lagged) => warn!("gossip event stream lagged, messages dropped"),
            Err(err) => warn!("gossip error: {err}"),
        }
    }
}

/// Loads the secret key at `path`, or generates and persists a new one.
fn load_or_generate_key(path: &Path) -> Result<SecretKey> {
    match std::fs::read(path) {
        Ok(bytes) => {
            let bytes: [u8; 32] = bytes
                .try_into()
                .map_err(|_| anyhow!("key file {} is not 32 bytes", path.display()))?;
            info!(path = %path.display(), "loaded secret key");
            Ok(SecretKey::from_bytes(&bytes))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let key = SecretKey::generate();
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(path, key.to_bytes())?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
            }
            info!(path = %path.display(), "generated new secret key");
            Ok(key)
        }
        Err(err) => Err(err).context(format!("failed to read key file {}", path.display())),
    }
}
