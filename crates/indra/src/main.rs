//! indra: p2p live-video distribution over iroh.
//!
//! - `indra host` runs a stream host: persistent identity, gossip control
//!   plane, a media source (synthetic, file, stdin, or network), and
//!   a join ticket.
//! - `indra watch` subscribes to a host, or to another watcher via
//!   `--parent-ticket`. It re-serves the frame stream to its own children
//!   and remuxes it for browser playback over local HTTP.

mod annexb;
mod dashboard;
mod data_plane;
mod fmp4;
mod ingest;
mod publisher;
mod source;
mod tree;
mod ts;
mod web;

use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use bytes::BytesMut;
use clap::{Parser, Subcommand, ValueEnum};
use data_plane::Distributor;
use indra_core::{
    STREAM_ALPN,
    control::{self, ControlMessage},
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

/// Synthetic source frame interval.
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
        /// Accept MPEG-TS from one encoder at tcp://IP:PORT or srt://IP:PORT.
        #[arg(long, conflicts_with = "source")]
        listen: Option<publisher::ListenAddr>,
        /// Serve the local health and topology dashboard on 127.0.0.1 (0 picks a port).
        #[arg(long)]
        dashboard_port: Option<u16>,
        /// Disable relays for local or LAN broadcasts.
        #[arg(long, value_enum, default_value_t = RelayModeArg::Default)]
        relay_mode: RelayModeArg,
        /// Loop an Annex B file, or use - for live Annex B or MPEG-TS from stdin.
        /// With neither source nor listener the host generates a test pattern.
        #[arg(long)]
        source: Option<PathBuf>,
        /// Nominal video frame rate for file and live sources.
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u32).range(1..=240))]
        fps: u32,
    },
    /// Watch a stream, given a host ticket.
    Watch {
        /// Ticket printed by `indra host`. Bootstraps gossip. If
        /// `--parent-ticket` is not given, this is also the initial
        /// data-plane parent.
        #[arg(long)]
        ticket: String,
        /// Relay usage. `disabled` is useful for LAN-only development.
        #[arg(long, value_enum, default_value_t = RelayModeArg::Default)]
        relay_mode: RelayModeArg,
        /// Ticket of another watcher to subscribe to instead of the host.
        /// Pins the parent and turns off automatic selection and healing.
        #[arg(long)]
        parent_ticket: Option<String>,
        /// Maximum number of children to serve; announced to potential
        /// children as available capacity.
        #[arg(long, default_value_t = 4)]
        capacity: u32,
        /// HTTP port for the local playback server (127.0.0.1 only). If
        /// taken, an ephemeral port is used and printed.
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

/// Server side of the `indra/stream/1` data-plane protocol: registers each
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
            listen,
            dashboard_port,
            relay_mode,
            fps,
        } => {
            host(
                &key_file,
                capacity,
                source.as_deref(),
                listen,
                dashboard_port,
                relay_mode,
                fps,
            )
            .await
        }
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

async fn host(
    key_file: &Path,
    capacity: u32,
    source_path: Option<&Path>,
    listen: Option<publisher::ListenAddr>,
    dashboard_port: Option<u16>,
    relay_mode: RelayModeArg,
    fps: u32,
) -> Result<()> {
    let listener = match listen {
        Some(addr) => Some(addr.bind().await?),
        None => None,
    };
    let secret_key = load_or_generate_key(key_file)?;
    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(secret_key)
        .relay_mode(relay_mode.into())
        .address_lookup(MdnsAddressLookup::builder())
        .bind()
        .await
        .context("failed to bind endpoint")?;
    info!(id = %endpoint.id(), "endpoint bound");

    let gossip = Gossip::builder().spawn(endpoint.clone());
    let distributor = Arc::new(Distributor::new(endpoint.id(), capacity));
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

    // Wait for a home-relay connection so the ticket below has usable
    // addressing information.
    if !matches!(relay_mode, RelayModeArg::Disabled) {
        endpoint.online().await;
    }
    let ticket = EndpointTicket::new(endpoint.addr());
    println!("host ticket: {ticket}");

    let topic = iroh_gossip::proto::TopicId::from_bytes(control::control_topic(&endpoint.id()));
    info!(%topic, "joining control gossip topic");
    let (sender, receiver) = gossip.subscribe(topic, vec![]).await?.split();
    let (state, phases) = tokio::sync::watch::channel(publisher::Phase::Waiting);
    let dashboard = if let Some(port) = dashboard_port {
        let source = match (listen, source_path) {
            (Some(publisher::ListenAddr::Tcp(_)), _) => "TCP",
            (Some(publisher::ListenAddr::Srt(_)), _) => "SRT",
            (_, Some(path)) if path == Path::new("-") => "Stdin",
            (_, Some(_)) => "File",
            _ => "Synthetic",
        };
        Some(
            dashboard::start(
                port,
                endpoint.id(),
                distributor.clone(),
                source,
                listen.map(|_| phases),
            )
            .await?,
        )
    } else {
        None
    };
    let logger = tokio::spawn(log_gossip_events(receiver, dashboard));

    let driver = if let Some(listener) = listener {
        let distributor = distributor.clone();
        tokio::spawn(async move {
            if let Err(err) = publisher::run(listener, distributor, fps, state).await {
                warn!("publisher listener ended: {err:#}");
            }
        })
    } else {
        match source_path {
            Some(path) if path == Path::new("-") => {
                tokio::spawn(run_live_source(distributor.clone(), fps))
            }
            Some(path) => {
                let source = annexb::AnnexBSource::open(path, fps)
                    .with_context(|| format!("failed to open source {}", path.display()))?;
                info!(aus = source.au_count(), "streaming file source");
                distributor.set_header(Some(source.stream_header()))?;
                tokio::spawn(run_source(source, distributor.clone()))
            }
            None => {
                distributor.set_header(None)?;
                tokio::spawn(run_source(
                    SyntheticSource::new(SOURCE_INTERVAL, SOURCE_PAYLOAD_LEN),
                    distributor.clone(),
                ))
            }
        }
    };
    let announcer = tokio::spawn(host_announce_loop(sender, endpoint.id(), distributor));

    tokio::signal::ctrl_c().await?;
    info!("shutting down");
    router
        .shutdown()
        .await
        .context("shut down protocol router")?;
    logger.abort();
    driver.abort();
    announcer.abort();
    Ok(())
}

/// Reads a live stream from stdin and publishes frames as they arrive. No
/// pacing here: the producer (live capture, or `ffmpeg -re`) paces in real
/// time. Detects the container: MPEG-TS (0x47 sync every 188 bytes) is
/// demuxed to H.264 video + AAC audio; anything else is raw H.264 Annex B.
/// On EOF, publishing stops but the process keeps serving children.
async fn run_live_source(distributor: Arc<Distributor>, fps: u32) {
    use tokio::io::AsyncReadExt as _;

    let mut stdin = tokio::io::stdin();
    let mut initial = BytesMut::new();
    let mut chunk = [0u8; 64 * 1024];
    // Read ahead until the format is known (or EOF).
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

    let format = if ts::looks_like_ts(&initial) {
        ingest::Format::TransportStream
    } else {
        ingest::Format::AnnexB
    };
    let mut ingest = ingest::Ingest::new(format, fps);
    let result: Result<()> = async {
        ingest.feed(&initial, &distributor)?;
        loop {
            let n = stdin.read(&mut chunk).await.context("read live source")?;
            if n == 0 {
                return ingest.finish(&distributor);
            }
            ingest.feed(&chunk[..n], &distributor)?;
        }
    }
    .await;
    if let Err(err) = result {
        warn!("source ended with an error: {err:#}");
    }
}

/// Announces the root's current available capacity.
async fn host_announce_loop(
    sender: GossipSender,
    self_id: EndpointId,
    distributor: Arc<Distributor>,
) {
    let mut tick = tokio::time::interval(tree::ANNOUNCE_INTERVAL);
    let mut heartbeat_nonce = tree::HeartbeatNonce::new(&self_id);
    loop {
        tick.tick().await;
        tree::broadcast_control(
            &sender,
            &ControlMessage::Announce {
                endpoint_id: self_id,
                capacity: distributor.available(),
                depth: 0,
                parent: None,
                heartbeat_nonce: heartbeat_nonce.take(),
            },
        )
        .await;
    }
}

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
    let distributor = Arc::new(Distributor::new(root, capacity));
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

    let topic = iroh_gossip::proto::TopicId::from_bytes(control::control_topic(&root));
    info!(%topic, "joining control gossip topic");
    let (sender, receiver) = gossip.subscribe(topic, vec![root]).await?.split();

    let live = LiveState::new();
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
    let pump = tokio::spawn(pump_gossip_events(receiver, tx));

    // The tree node owns parent selection, healing, and our announcements.
    let node = tree::TreeNode::new(
        endpoint.clone(),
        sender,
        distributor,
        root,
        ticket.endpoint_addr().clone(),
        parent_ticket.map(|t| t.endpoint_addr().clone()),
        live,
    );
    let tree_task = tokio::spawn(node.run(rx));

    tokio::signal::ctrl_c().await?;
    info!("shutting down");
    router
        .shutdown()
        .await
        .context("shut down protocol router")?;
    pump.abort();
    tree_task.abort();
    segmenter.abort();
    web_task.abort();
    Ok(())
}

/// Forwards decoded topology messages to the tree node.
async fn pump_gossip_events(mut receiver: GossipReceiver, tx: mpsc::Sender<ControlMessage>) {
    use n0_future::StreamExt as _;

    while let Some(event) = receiver.next().await {
        match event {
            Ok(Event::Received(message)) => match control::decode(&message.content) {
                Ok(decoded) => {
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

async fn log_gossip_events(
    mut receiver: GossipReceiver,
    dashboard: Option<Arc<dashboard::Dashboard>>,
) {
    use n0_future::StreamExt as _;

    while let Some(event) = receiver.next().await {
        match event {
            Ok(Event::Received(message)) => match control::decode(&message.content) {
                Ok(decoded) => {
                    if let Some(dashboard) = &dashboard {
                        dashboard.observe(&decoded);
                    }
                    info!(from = %message.delivered_from, ?decoded, "control message");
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
