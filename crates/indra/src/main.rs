//! Indra distributes live video over iroh.
//!
//! - `indra host` publishes a stream and prints a join ticket.
//! - `indra watch` subscribes to a parent, forwards the stream to children,
//!   and optionally serves a local player.

mod annexb;
mod dashboard;
mod data_plane;
mod fmp4;
mod ingest;
mod network;
mod publisher;
mod source;
mod tree;
mod ts;
mod web;

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use clap::{Args, Parser, Subcommand, ValueEnum};
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::{Connection, presets};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointId, RelayMode, SecretKey};
use iroh_gossip::api::{Event, GossipReceiver, GossipSender};
use iroh_gossip::net::{GOSSIP_ALPN, Gossip};
use iroh_gossip::proto::TopicId;
use iroh_mdns_address_lookup::MdnsAddressLookup;
use iroh_tickets::endpoint::EndpointTicket;
use n0_future::StreamExt as _;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time;
use tracing::{info, warn};

use indra_core::STREAM_ALPN;
use indra_core::control::{self, ControlMessage};

use crate::annexb::AnnexBSource;
use crate::dashboard::Dashboard;
use crate::data_plane::Distributor;
use crate::ingest::{Format, Ingest};
use crate::network::NetworkPaths;
use crate::publisher::{ListenAddr, Phase};
use crate::source::{FrameSource, SyntheticSource};
use crate::tree::{HeartbeatNonce, TreeEvent, TreeNode};
use crate::web::LiveState;

//https://dial9-rs.github.io/blog/allocator-contention-in-a-tokio-service/
#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

/// Synthetic source frame interval.
const SOURCE_INTERVAL: Duration = Duration::from_millis(100);
/// A 2 KiB payload gives a synthetic stream rate of 20 KiB/s.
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
    Host(HostOptions),
    /// Watch a stream, given a host ticket.
    Watch(WatchOptions),
}

#[derive(Args)]
struct HostOptions {
    /// File holding the host's persistent secret key. Created on first run.
    #[arg(long)]
    key_file: PathBuf,
    /// Maximum number of children to serve.
    #[arg(long, default_value_t = 8)]
    capacity: u32,
    /// Accept MPEG-TS from one encoder at tcp://IP:PORT or srt://IP:PORT.
    #[arg(long, conflicts_with = "source")]
    listen: Option<ListenAddr>,
    /// Serve the local health and topology dashboard on 127.0.0.1 (0 picks a port).
    #[arg(long)]
    dashboard_port: Option<u16>,
    #[command(flatten)]
    network: NetworkOptions,
    /// Loop an Annex B file, or use - for live Annex B or MPEG-TS from stdin.
    /// With neither source nor listener the host generates a test pattern.
    #[arg(long)]
    source: Option<PathBuf>,
    /// Nominal video frame rate for file and live sources.
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u32).range(1..=240))]
    fps: u32,
}

#[derive(Args)]
struct WatchOptions {
    /// Ticket printed by `indra host`. Bootstraps gossip. If
    /// `--parent-ticket` is not given, this is also the initial
    /// data-plane parent.
    #[arg(long)]
    ticket: String,
    #[command(flatten)]
    network: NetworkOptions,
    /// Ticket of another watcher to subscribe to instead of the host.
    /// Pins the parent and turns off automatic selection and healing.
    #[arg(long)]
    parent_ticket: Option<String>,
    /// Maximum number of children to serve; announced to potential
    /// children as available capacity.
    #[arg(long, default_value_t = 4)]
    capacity: u32,
    #[command(flatten)]
    playback: PlaybackOptions,
}

#[derive(Args)]
struct NetworkOptions {
    /// Disable relays for local or LAN broadcasts.
    #[arg(long, value_enum, default_value_t = RelayModeArg::Default)]
    relay_mode: RelayModeArg,
    /// Limit new children using this upload budget (kbit/s) and measured stream rate.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    upload_kbps: Option<u32>,
}

#[derive(Args)]
struct PlaybackOptions {
    /// HTTP port on 127.0.0.1. If busy, use a free port and print its URL.
    #[arg(long, default_value_t = web::DEFAULT_PORT)]
    port: u16,
    /// Do not open the player page in a browser on startup.
    #[arg(long)]
    no_open: bool,
    /// Enable short media fragments for the browser and Low-Latency HLS.
    #[arg(long)]
    low_latency: bool,
    /// Forward media without a local player, segmenter, or HTTP server.
    #[arg(long, conflicts_with_all = ["low_latency", "port"])]
    forward_only: bool,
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

/// Registers incoming media connections as children of the shared [`Distributor`].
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
    match Cli::parse().command {
        Command::Host(options) => run_host(options).await,
        Command::Watch(options) => run_watcher(options).await,
    }
}

// Hosts and watchers serve the same protocols to downstream peers.
fn start_protocols(endpoint: &Endpoint, distributor: Arc<Distributor>) -> (Gossip, Router) {
    let gossip = Gossip::builder().spawn(endpoint.clone());
    let router = Router::builder(endpoint.clone())
        .accept(GOSSIP_ALPN, gossip.clone())
        .accept(STREAM_ALPN, StreamProtocol { distributor })
        .accept(iroh_ping::ALPN, iroh_ping::Ping::new())
        .spawn();
    (gossip, router)
}

async fn run_until_shutdown(router: Router, mut tasks: JoinSet<()>) -> Result<()> {
    tokio::signal::ctrl_c().await?;
    info!("shutting down");
    router
        .shutdown()
        .await
        .context("shut down protocol router")?;
    tasks.shutdown().await;
    Ok(())
}

async fn run_host(options: HostOptions) -> Result<()> {
    let source_path = options.source.as_deref();
    let fps = options.fps;
    let listener = match options.listen {
        Some(addr) => Some(addr.bind().await?),
        None => None,
    };
    let secret_key = load_or_generate_key(&options.key_file)?;
    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(secret_key)
        .relay_mode(options.network.relay_mode.into())
        .address_lookup(MdnsAddressLookup::builder())
        .bind()
        .await
        .context("failed to bind endpoint")?;
    info!(id = %endpoint.id(), "endpoint bound");

    let distributor = Arc::new(
        Distributor::new(endpoint.id(), options.capacity)
            .with_upload_budget(options.network.upload_kbps),
    );
    let (gossip, router) = start_protocols(&endpoint, Arc::clone(&distributor));

    // Wait for a home-relay connection so the ticket below has usable
    // addressing information.
    if !matches!(options.network.relay_mode, RelayModeArg::Disabled) {
        endpoint.online().await;
    }
    let ticket = EndpointTicket::new(endpoint.addr());
    println!("host ticket: {ticket}");

    let topic = TopicId::from_bytes(control::control_topic(&endpoint.id()));
    info!(%topic, "joining control gossip topic");
    let (sender, receiver) = gossip.subscribe(topic, vec![]).await?.split();
    let (state, phases) = watch::channel(Phase::Waiting);
    let dashboard = if let Some(port) = options.dashboard_port {
        let source = match (options.listen, source_path) {
            (Some(ListenAddr::Tcp(_)), _) => "TCP",
            (Some(ListenAddr::Srt(_)), _) => "SRT",
            (_, Some(path)) if path == Path::new("-") => "Stdin",
            (_, Some(_)) => "File",
            _ => "Synthetic",
        };
        Some(
            dashboard::start(
                port,
                endpoint.id(),
                Arc::clone(&distributor),
                source,
                options.listen.map(|_| phases),
            )
            .await?,
        )
    } else {
        None
    };
    let mut tasks = JoinSet::new();
    tasks.spawn(log_gossip_events(receiver, dashboard));

    if let Some(listener) = listener {
        let distributor = Arc::clone(&distributor);
        tasks.spawn(async move {
            if let Err(err) = publisher::run(listener, distributor, fps, state).await {
                warn!("publisher listener ended: {err:#}");
            }
        });
    } else {
        match source_path {
            Some(path) if path == Path::new("-") => {
                tasks.spawn(run_live_source(Arc::clone(&distributor), fps));
            }
            Some(path) => {
                let source = AnnexBSource::open(path, fps)
                    .with_context(|| format!("failed to open source {}", path.display()))?;
                info!(aus = source.au_count(), "streaming file source");
                distributor.set_header(Some(source.stream_header()))?;
                tasks.spawn(run_source(source, Arc::clone(&distributor)));
            }
            None => {
                distributor.set_header(None)?;
                tasks.spawn(run_source(
                    SyntheticSource::new(SOURCE_INTERVAL, SOURCE_PAYLOAD_LEN),
                    Arc::clone(&distributor),
                ));
            }
        }
    }
    tasks.spawn(host_announce_loop(sender, endpoint.id(), distributor));
    run_until_shutdown(router, tasks).await
}

/// The stdin producer sets the pace. At EOF the host keeps serving its children.
async fn run_live_source(distributor: Arc<Distributor>, fps: u32) {
    use tokio::io::AsyncReadExt as _;

    let mut stdin = tokio::io::stdin();
    let mut chunk = vec![0; 64 * 1024];
    let mut initial_len = 0;
    // Read ahead until the format is known (or EOF).
    while initial_len < ts::TS_DETECT_LEN * 2 {
        match stdin.read(&mut chunk[initial_len..]).await {
            Ok(0) => break,
            Ok(n) => initial_len += n,
            Err(err) => {
                warn!("stdin read error: {err}; still serving children");
                return;
            }
        }
    }

    let format = if ts::looks_like_ts(&chunk[..initial_len]) {
        Format::TransportStream
    } else {
        Format::AnnexB
    };
    let mut ingest = Ingest::new(format, fps);
    let result: Result<()> = async {
        ingest.feed(&chunk[..initial_len], &distributor)?;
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
    let mut tick = time::interval(tree::ANNOUNCE_INTERVAL);
    let mut heartbeat_nonce = HeartbeatNonce::new(&self_id);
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

async fn run_source(mut source: impl FrameSource, distributor: Arc<Distributor>) {
    let mut interval = time::interval(source.interval());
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

async fn run_watcher(options: WatchOptions) -> Result<()> {
    let playback = options.playback;
    let ticket: EndpointTicket = options.ticket.parse().context("invalid ticket")?;
    let parent_ticket = options
        .parent_ticket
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

    let relay_mode = options.network.relay_mode;
    let paths = NetworkPaths::default();
    let endpoint = Endpoint::builder(presets::N0)
        .hooks(paths.clone())
        .relay_mode(relay_mode.into())
        .address_lookup(memory_lookup)
        .address_lookup(MdnsAddressLookup::builder())
        .bind()
        .await
        .context("failed to bind endpoint")?;
    info!(id = %endpoint.id(), "endpoint bound");

    let distributor = Arc::new(
        Distributor::new(root, options.capacity).with_upload_budget(options.network.upload_kbps),
    );
    let (gossip, router) = start_protocols(&endpoint, Arc::clone(&distributor));

    // Receiving from a known parent need not wait for our own relay address.
    let mut tasks = JoinSet::new();
    let local = endpoint.clone();
    tasks.spawn(async move {
        if !matches!(relay_mode, RelayModeArg::Disabled) {
            local.online().await;
        }
        println!("watch ticket: {}", EndpointTicket::new(local.addr()));
    });

    let topic = TopicId::from_bytes(control::control_topic(&root));
    info!(%topic, "joining control gossip topic");
    let (sender, receiver) = gossip.subscribe(topic, vec![root]).await?.split();

    let live = (!playback.forward_only).then(|| {
        let live = LiveState::with_low_latency(playback.low_latency);
        tasks.spawn(web::run_segmenter(
            Arc::clone(&live),
            Arc::clone(&distributor),
        ));
        let server = Arc::clone(&live);
        tasks.spawn(async move {
            if let Err(err) = web::serve(server, playback.port, playback.no_open).await {
                warn!("playback server failed: {err:#}");
            }
        });
        live
    });

    let (tx, rx) = mpsc::channel(64);
    tasks.spawn(pump_gossip_events(receiver, tx));

    // The tree node owns parent selection, healing, and our announcements.
    let node = TreeNode::new(
        endpoint,
        sender,
        distributor,
        root,
        ticket.into(),
        parent_ticket.map(Into::into),
        live,
    )
    .with_paths(paths);
    tasks.spawn(node.run(rx));

    run_until_shutdown(router, tasks).await
}

/// Forwards decoded topology messages to the tree node.
async fn pump_gossip_events(mut receiver: GossipReceiver, tx: mpsc::Sender<TreeEvent>) {
    while let Some(event) = receiver.next().await {
        match event {
            Ok(Event::Received(message)) => match control::decode(&message.content) {
                Ok(decoded) => {
                    if tx.send(TreeEvent::Message(decoded)).await.is_err() {
                        return;
                    }
                }
                Err(err) => warn!(
                    from = %message.delivered_from,
                    "failed to decode control message: {err}"
                ),
            },
            Ok(Event::NeighborUp(id)) => {
                info!(%id, "neighbor up");
                if tx.send(TreeEvent::NeighborUp).await.is_err() {
                    return;
                }
            }
            Ok(Event::NeighborDown(id)) => info!(%id, "neighbor down"),
            Ok(Event::Lagged) => warn!("gossip event stream lagged, messages dropped"),
            Err(err) => warn!("gossip error: {err}"),
        }
    }
}

async fn log_gossip_events(mut receiver: GossipReceiver, dashboard: Option<Arc<Dashboard>>) {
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
    match fs::read(path) {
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
                fs::create_dir_all(parent)?;
            }
            fs::write(path, key.to_bytes())?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
            }
            info!(path = %path.display(), "generated new secret key");
            Ok(key)
        }
        Err(err) => Err(err).context(format!("failed to read key file {}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwarding_only_excludes_playback_options() {
        let args = ["indra", "watch", "--ticket", "example", "--forward-only"];
        assert!(Cli::try_parse_from(args).is_ok());
        for option in ["--low-latency", "--port=8000", "--upload-kbps=0"] {
            assert!(Cli::try_parse_from(args.into_iter().chain([option])).is_err());
        }
        assert!(
            Cli::try_parse_from([
                "indra",
                "watch",
                "--ticket",
                "example",
                "--low-latency",
                "--port=0",
                "--no-open",
                "--upload-kbps=8000"
            ])
            .is_ok()
        );
    }
}
