//! Network publishers send MPEG-TS. Each connection owns its demuxer and clocks.

use std::{net::SocketAddr, str::FromStr, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use n0_future::StreamExt;
use srt_tokio::{
    ConnectionRequest, SrtIncoming, SrtListener,
    access::{RejectReason, ServerRejectReason},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::watch,
    time::{Instant, timeout_at},
};
use tokio_util::io::StreamReader;
use tracing::{info, warn};

use crate::{
    data_plane::Distributor,
    ingest::{Format, Ingest},
};

#[derive(Debug, Clone, Copy)]
pub enum ListenAddr {
    Tcp(SocketAddr),
    Srt(SocketAddr),
}

impl FromStr for ListenAddr {
    type Err = anyhow::Error;

    fn from_str(url: &str) -> Result<Self> {
        let (scheme, addr) = url
            .split_once("://")
            .context("expected tcp://IP:PORT or srt://IP:PORT")?;
        let addr = addr.parse().context("expected an IP address and port")?;
        match scheme {
            "tcp" => Ok(Self::Tcp(addr)),
            "srt" => Ok(Self::Srt(addr)),
            _ => anyhow::bail!("expected tcp://IP:PORT or srt://IP:PORT"),
        }
    }
}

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
    fn local_addr(&self) -> std::io::Result<SocketAddr> {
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
    async fn serve(
        self,
        distributor: &Distributor,
        fps: u32,
        state: &watch::Sender<Phase>,
    ) -> Result<()> {
        match self {
            Self::Tcp(stream) => receive(stream, distributor, fps, state).await,
            Self::Srt(request) => {
                transition(state, Phase::Negotiating);
                let socket = tokio::time::timeout(VIDEO_TIMEOUT, request.accept(None))
                    .await
                    .context("SRT handshake timed out")??;
                let stream = StreamReader::new(socket.map(|packet| packet.map(|(_, bytes)| bytes)));
                receive(stream, distributor, fps, state).await
            }
        }
    }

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

const VIDEO_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Waiting,
    Negotiating,
    AwaitingConfig,
    Streaming,
    Interrupted,
}

fn transition(state: &watch::Sender<Phase>, next: Phase) {
    if *state.borrow() != next {
        info!(?next, "publisher state changed");
        state.send_replace(next);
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
        let (stream, addr) = listener.accept().await?;
        info!(%addr, "publisher connected");
        let receive = stream.serve(&distributor, fps, &state);
        tokio::pin!(receive);
        let result = loop {
            tokio::select! {
                biased;
                result = &mut receive => break result,
                incoming = listener.accept() => {
                    let (extra, peer) = incoming?;
                    extra.reject().await;
                    warn!(%peer, "rejecting additional publisher");
                }
            }
        };
        distributor.end_session();
        transition(&state, Phase::Interrupted);
        if let Err(err) = result {
            warn!(%addr, "publisher disconnected: {err:#}");
        }
    }
}

async fn receive(
    mut stream: impl AsyncRead + Unpin,
    distributor: &Distributor,
    fps: u32,
    state: &watch::Sender<Phase>,
) -> Result<()> {
    transition(state, Phase::AwaitingConfig);
    let mut ingest = Ingest::new(Format::TransportStream, fps);
    let mut chunk = vec![0; 64 * 1024];
    let mut deadline = Instant::now() + VIDEO_TIMEOUT;
    loop {
        let n = timeout_at(deadline, stream.read(&mut chunk))
            .await
            .context("no configured H.264 video for 10 seconds")??;
        if n == 0 {
            return ingest.finish(distributor);
        }
        let previous = ingest.video_frames();
        ingest.feed(&chunk[..n], distributor)?;
        // Junk, partial packets and audio alone cannot hold the slot forever.
        if ingest.video_frames() != previous && distributor.epoch().is_some() {
            transition(state, Phase::Streaming);
            deadline = Instant::now() + VIDEO_TIMEOUT;
        } else if Instant::now() >= deadline {
            anyhow::bail!("no configured H.264 video for 10 seconds");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use indra_core::stream::Frame;
    use tokio::{io::AsyncWriteExt, net::TcpStream};

    #[test]
    fn listener_requires_an_explicit_transport_and_excludes_source() {
        for invalid in ["127.0.0.1:9000", "tcp://localhost", "http://127.0.0.1:80"] {
            assert!(invalid.parse::<ListenAddr>().is_err());
        }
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

    #[tokio::test]
    async fn tcp_flushes_fragmented_ts_and_restarts_identical_codecs_in_a_new_epoch() -> Result<()>
    {
        let listener = "tcp://127.0.0.1:0".parse::<ListenAddr>()?.bind().await?;
        let addr = listener.local_addr()?;
        let distributor = Arc::new(Distributor::new(iroh::SecretKey::generate().public(), 1));
        let mut frames = distributor.subscribe();
        let (state, mut phases) = watch::channel(Phase::Waiting);
        let driver = tokio::spawn(run(listener, distributor.clone(), 30, state));
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut last_epoch = 0;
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
                for seq in 0..3 {
                    let (epoch, wire) = frames.try_recv()?;
                    if seq == 0 {
                        assert!(epoch > last_epoch);
                        last_epoch = epoch;
                    }
                    assert_eq!(epoch, last_epoch);
                    assert_eq!(Frame::decode(wire)?.seq, seq);
                }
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
        let listener = "srt://127.0.0.1:0".parse::<ListenAddr>()?.bind().await?;
        let addr = listener.local_addr()?;
        let distributor = Arc::new(Distributor::new(iroh::SecretKey::generate().public(), 1));
        let mut frames = distributor.subscribe();
        let (state, mut phases) = watch::channel(Phase::Waiting);
        let driver = tokio::spawn(run(listener, distributor, 30, state));
        tokio::time::timeout(Duration::from_secs(12), async {
            let mut previous = 0;
            for _ in 0..2 {
                let mut sender = srt_tokio::SrtSocket::builder().call(addr, None).await?;
                phases.wait_for(|p| *p == Phase::AwaitingConfig).await?;
                sender
                    .send((
                        std::time::Instant::now(),
                        crate::ts::tests::video_ts().into(),
                    ))
                    .await?;
                sender.close().await?;
                phases.wait_for(|p| *p == Phase::Interrupted).await?;
                for seq in 0..3 {
                    let (epoch, wire) = frames.try_recv()?;
                    if seq == 0 {
                        assert!(epoch > previous);
                        previous = epoch;
                    }
                    assert_eq!(Frame::decode(wire)?.seq, seq);
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        driver.abort();
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn silent_publisher_releases_the_slot() {
        let (stream, _writer) = tokio::io::duplex(128);
        let distributor = Distributor::new(iroh::SecretKey::generate().public(), 1);
        let state = watch::Sender::new(Phase::Waiting);
        let err = receive(stream, &distributor, 30, &state).await.unwrap_err();
        assert!(err.to_string().contains("no configured H.264"));
        assert!(distributor.epoch().is_none());
    }
}
