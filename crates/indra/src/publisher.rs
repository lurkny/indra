//! Network publishers send MPEG-TS. Each connection owns its demuxer and clocks.

use std::io;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use n0_future::StreamExt;
use srt_tokio::access::{RejectReason, ServerRejectReason};
use srt_tokio::{ConnectionRequest, SrtIncoming, SrtListener};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::watch;
use tokio::time::{self, Instant};
use tokio_util::io::StreamReader;
use tracing::{info, warn};

use crate::data_plane::Distributor;
use crate::ingest::{Format, Ingest};

const VIDEO_TIMEOUT: Duration = Duration::from_secs(10);

/// Local address and transport for the encoder connection.
#[derive(Debug, Clone, Copy)]
pub enum ListenAddr {
    Tcp(SocketAddr),
    Srt(SocketAddr),
}

impl FromStr for ListenAddr {
    type Err = anyhow::Error;

    fn from_str(url: &str) -> Result<Self> {
        const EXPECTED: &str = "expected tcp://IP:PORT or srt://IP:PORT";
        let (scheme, addr) = url.split_once("://").context(EXPECTED)?;
        let addr: SocketAddr = addr.parse().context("expected an IP address and port")?;
        match scheme {
            "tcp" => Ok(Self::Tcp(addr)),
            "srt" => Ok(Self::Srt(addr)),
            _ => anyhow::bail!(EXPECTED),
        }
    }
}

/// A bound socket that accepts one active encoder at a time.
pub enum Listener {
    Tcp(TcpListener),
    Srt {
        // Keeps the listener task alive while we consume requests.
        _server: Box<SrtListener>,
        incoming: SrtIncoming,
        addr: SocketAddr,
    },
}

impl ListenAddr {
    /// Binds the listener and prints its actual address, including the port assigned for port 0.
    pub async fn bind(self) -> Result<Listener> {
        let listener = match self {
            Self::Tcp(addr) => Listener::Tcp(
                TcpListener::bind(addr)
                    .await
                    .context("bind TCP publisher")?,
            ),
            Self::Srt(addr) => {
                let socket = UdpSocket::bind(addr).await.context("bind SRT publisher")?;
                let addr = socket.local_addr()?;
                let (server, incoming) = SrtListener::builder().socket(socket).bind(addr).await?;
                Listener::Srt {
                    _server: Box::new(server),
                    incoming,
                    addr,
                }
            }
        };
        let scheme = match self {
            Self::Tcp(_) => "tcp",
            Self::Srt(_) => "srt",
        };
        println!("publisher: {scheme}://{}", listener.local_addr()?);
        Ok(listener)
    }
}

enum Request {
    Tcp(TcpStream),
    Srt(ConnectionRequest),
}

impl Listener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(socket) => socket.local_addr(),
            Self::Srt { addr, .. } => Ok(*addr),
        }
    }

    async fn accept(&mut self) -> Result<(Request, SocketAddr)> {
        match self {
            Self::Tcp(listener) => {
                let (stream, addr) = listener.accept().await?;
                Ok((Request::Tcp(stream), addr))
            }
            Self::Srt { incoming, .. } => {
                let request = incoming
                    .incoming()
                    .next()
                    .await
                    .context("SRT listener closed")?;
                let addr = request.remote();
                Ok((Request::Srt(request), addr))
            }
        }
    }
}

impl Request {
    async fn reject(self) {
        if let Self::Srt(request) = self
            && let Err(err) = request
                .reject(RejectReason::Server(ServerRejectReason::Overload))
                .await
        {
            warn!("could not reject extra SRT publisher: {err}");
        }
    }
}

/// Publisher state reported by the host dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Waiting,
    Negotiating,
    AwaitingConfig,
    Streaming,
    Interrupted,
}

/// The slot lives through negotiation, configuration and streaming. Dropping
/// any of those states releases the session, including on cancellation.
struct Slot<'a> {
    distributor: &'a Distributor,
    phases: &'a watch::Sender<Phase>,
    fps: u32,
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.distributor.end_session();
        self.report(Phase::Interrupted);
    }
}

impl Slot<'_> {
    fn report(&self, next: Phase) {
        info!(?next, "publisher state changed");
        self.phases.send_replace(next);
    }

    async fn serve(self, request: Request) -> Result<()> {
        match request {
            Request::Tcp(stream) => self.receive(stream).await,
            Request::Srt(request) => {
                Publisher {
                    slot: self,
                    state: request,
                }
                .negotiate()
                .await
            }
        }
    }

    async fn receive(self, stream: impl AsyncRead + Unpin) -> Result<()> {
        let input = Input {
            stream,
            ingest: Ingest::new(Format::TransportStream, self.fps),
            chunk: vec![0; 64 * 1024],
        };
        let publisher = Publisher {
            slot: self,
            state: AwaitingConfig(input),
        };
        if let Some(streaming) = publisher.configure().await? {
            streaming.run().await?;
        }
        Ok(())
    }
}

struct Publisher<'a, S> {
    slot: Slot<'a>,
    state: S,
}

impl Publisher<'_, ConnectionRequest> {
    async fn negotiate(self) -> Result<()> {
        self.slot.report(Phase::Negotiating);
        let socket = time::timeout(VIDEO_TIMEOUT, self.state.accept(None))
            .await
            .context("SRT handshake timed out")??;
        let stream = StreamReader::new(socket.map(|packet| packet.map(|(_, bytes)| bytes)));
        self.slot.receive(stream).await
    }
}

struct Input<R> {
    stream: R,
    ingest: Ingest,
    chunk: Vec<u8>,
}

impl<R: AsyncRead + Unpin> Input<R> {
    /// Return false at EOF. Junk, partial packets and audio alone cannot
    /// extend the deadline for the next configured video frame.
    async fn next_video(&mut self, distributor: &Distributor) -> Result<bool> {
        let deadline = Instant::now() + VIDEO_TIMEOUT;
        loop {
            let n = time::timeout_at(deadline, self.stream.read(&mut self.chunk))
                .await
                .with_context(video_timeout_message)??;
            if n == 0 {
                return Ok(false);
            }
            let previous = self.ingest.video_frames();
            self.ingest.feed(&self.chunk[..n], distributor)?;
            if self.ingest.video_frames() != previous && distributor.epoch().is_some() {
                return Ok(true);
            }
            if Instant::now() >= deadline {
                anyhow::bail!(video_timeout_message());
            }
        }
    }
}

struct AwaitingConfig<R>(Input<R>);
struct Streaming<R>(Input<R>);

impl<'a, R: AsyncRead + Unpin> Publisher<'a, AwaitingConfig<R>> {
    async fn configure(self) -> Result<Option<Publisher<'a, Streaming<R>>>> {
        self.slot.report(Phase::AwaitingConfig);
        let AwaitingConfig(mut input) = self.state;
        if !input.next_video(self.slot.distributor).await? {
            input.ingest.finish(self.slot.distributor)?;
            return Ok(None);
        }
        Ok(Some(Publisher {
            slot: self.slot,
            state: Streaming(input),
        }))
    }
}

impl<R: AsyncRead + Unpin> Publisher<'_, Streaming<R>> {
    async fn run(self) -> Result<()> {
        self.slot.report(Phase::Streaming);
        let Streaming(mut input) = self.state;
        while input.next_video(self.slot.distributor).await? {}
        input.ingest.finish(self.slot.distributor)
    }
}

/// Only one connection may own the current stream. Keep accepting while it
/// runs so another encoder cannot queue stale video for the next session.
pub async fn run(
    mut listener: Listener,
    distributor: Arc<Distributor>,
    fps: u32,
    state: watch::Sender<Phase>,
) -> Result<()> {
    loop {
        let (request, addr) = listener.accept().await?;
        info!(%addr, "publisher connected");
        let active = Slot {
            distributor: &distributor,
            phases: &state,
            fps,
        }
        .serve(request);
        tokio::pin!(active);
        let result = loop {
            tokio::select! {
                biased;
                result = &mut active => break result,
                incoming = listener.accept() => {
                    let (extra, peer) = incoming?;
                    extra.reject().await;
                    warn!(%peer, "rejecting additional publisher");
                }
            }
        };
        if let Err(err) = result {
            warn!(%addr, "publisher disconnected: {err:#}");
        }
    }
}

fn video_timeout_message() -> String {
    format!(
        "no configured H.264 video for {} seconds",
        VIDEO_TIMEOUT.as_secs()
    )
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;

    use indra_core::stream::Frame;

    use super::*;

    #[test]
    fn listener_requires_an_explicit_transport_and_socket_address() {
        for invalid in ["127.0.0.1:9000", "tcp://localhost", "http://127.0.0.1:80"] {
            assert!(invalid.parse::<ListenAddr>().is_err(), "accepted {invalid}");
        }
    }

    #[test]
    fn listen_and_source_are_mutually_exclusive() {
        use clap::Parser;

        assert!(
            crate::Cli::try_parse_from([
                "indra",
                "host",
                "--key-file",
                "test.key",
                "--listen",
                "tcp://127.0.0.1:9000",
                "--source",
                "-"
            ])
            .is_err()
        );
    }

    fn assert_video_epoch(
        frames: &mut tokio::sync::broadcast::Receiver<(u64, bytes::Bytes)>,
        previous: u64,
    ) -> Result<u64> {
        let (epoch, first) = frames.try_recv()?;
        assert!(epoch > previous);
        assert_eq!(Frame::decode(first)?.seq, 0);
        for seq in 1..3 {
            let (current, wire) = frames.try_recv()?;
            assert_eq!(current, epoch);
            assert_eq!(Frame::decode(wire)?.seq, seq);
        }
        Ok(epoch)
    }

    #[tokio::test]
    async fn eof_flushes_the_last_packet_and_releases_the_slot_for_restart() -> Result<()> {
        let distributor = Distributor::new(SecretKey::generate().public(), 1);
        let mut frames = distributor.subscribe();
        let state = watch::Sender::new(Phase::Waiting);
        let input = crate::ts::tests::video_ts();
        let mut previous = 0;
        for _ in 0..2 {
            let slot = Slot {
                distributor: &distributor,
                phases: &state,
                fps: 30,
            };
            slot.receive(input.as_slice()).await?;
            assert_eq!(*state.borrow(), Phase::Interrupted);
            assert!(distributor.epoch().is_none());
            previous = assert_video_epoch(&mut frames, previous)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn tcp_flushes_fragmented_ts_and_restarts_identical_codecs_in_a_new_epoch() -> Result<()>
    {
        use tokio::io::AsyncWriteExt;

        let listener = "tcp://127.0.0.1:0".parse::<ListenAddr>()?.bind().await?;
        let addr = listener.local_addr()?;
        let distributor = Arc::new(Distributor::new(SecretKey::generate().public(), 1));
        let mut frames = distributor.subscribe();
        let (state, mut phases) = watch::channel(Phase::Waiting);
        let driver = tokio::spawn(run(listener, Arc::clone(&distributor), 30, state));
        time::timeout(Duration::from_secs(5), async {
            let mut previous = 0;
            for _ in 0..2 {
                let mut publisher = TcpStream::connect(addr).await?;
                phases.wait_for(|p| *p == Phase::AwaitingConfig).await?;
                let mut other = TcpStream::connect(addr).await?;
                assert_eq!(other.read(&mut [0]).await?, 0);
                for chunk in crate::ts::tests::video_ts().chunks(17) {
                    publisher.write_all(chunk).await?;
                }
                publisher.shutdown().await?;
                phases.wait_for(|p| *p == Phase::Interrupted).await?;
                assert!(distributor.epoch().is_none());
                previous = assert_video_epoch(&mut frames, previous)?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        driver.abort();
        Ok(())
    }

    #[tokio::test]
    async fn srt_caller_can_publish_and_reconnect() -> Result<()> {
        use n0_future::SinkExt;
        use srt_tokio::SrtSocket;

        let listener = "srt://127.0.0.1:0".parse::<ListenAddr>()?.bind().await?;
        let addr = listener.local_addr()?;
        let distributor = Arc::new(Distributor::new(SecretKey::generate().public(), 1));
        let mut frames = distributor.subscribe();
        let (state, mut phases) = watch::channel(Phase::Waiting);
        let driver = tokio::spawn(run(listener, distributor, 30, state));
        time::timeout(Duration::from_secs(12), async {
            let mut previous = 0;
            for _ in 0..2 {
                let mut sender = SrtSocket::builder().call(addr, None).await?;
                phases.wait_for(|p| *p == Phase::AwaitingConfig).await?;
                sender
                    .send((
                        std::time::Instant::now(),
                        crate::ts::tests::video_ts().into(),
                    ))
                    .await?;
                sender.close().await?;
                phases.wait_for(|p| *p == Phase::Interrupted).await?;
                previous = assert_video_epoch(&mut frames, previous)?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        driver.abort();
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn configured_video_starts_streaming_and_cancellation_ends_the_epoch() -> Result<()> {
        use tokio::io::AsyncWriteExt;

        let distributor = Distributor::new(SecretKey::generate().public(), 1);
        let (state, mut phases) = watch::channel(Phase::Waiting);
        let slot = Slot {
            distributor: &distributor,
            phases: &state,
            fps: 30,
        };
        let (stream, mut writer) = tokio::io::duplex(4096);
        let mut receive = Box::pin(slot.receive(stream));
        let publisher = async {
            phases
                .wait_for(|phase| *phase == Phase::AwaitingConfig)
                .await?;
            assert!(distributor.epoch().is_none());
            writer
                .write_all(&crate::ts::tests::video_ts_with_next_pes())
                .await?;
            phases.wait_for(|phase| *phase == Phase::Streaming).await?;
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            result = &mut receive => panic!("disconnected early: {result:?}"),
            result = publisher => result?,
        }
        assert!(distributor.epoch().is_some());
        drop(receive);
        assert!(distributor.epoch().is_none());
        assert_eq!(*state.borrow(), Phase::Interrupted);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn silent_publisher_releases_the_slot() {
        let (stream, _writer) = tokio::io::duplex(128);
        let distributor = Distributor::new(SecretKey::generate().public(), 1);
        let state = watch::Sender::new(Phase::Waiting);
        let slot = Slot {
            distributor: &distributor,
            phases: &state,
            fps: 30,
        };
        let err = slot.receive(stream).await.unwrap_err();
        assert_eq!(*state.borrow(), Phase::Interrupted);
        assert!(err.to_string().contains("no configured H.264"));
        assert!(distributor.epoch().is_none());
    }
}
