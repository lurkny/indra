//! Network publishers send MPEG-TS. Each connection owns its demuxer and clocks.

use std::{net::SocketAddr, str::FromStr, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    net::TcpListener,
    sync::watch,
    time::{Instant, timeout_at},
};
use tracing::{info, warn};

use crate::{
    data_plane::Distributor,
    ingest::{Format, Ingest},
};

#[derive(Debug, Clone, Copy)]
pub struct ListenAddr(SocketAddr);

impl FromStr for ListenAddr {
    type Err = anyhow::Error;

    fn from_str(url: &str) -> Result<Self> {
        let addr = url
            .strip_prefix("tcp://")
            .context("expected tcp://IP:PORT")?;
        Ok(Self(
            addr.parse().context("expected an IP address and port")?,
        ))
    }
}

impl ListenAddr {
    pub async fn bind(self) -> Result<TcpListener> {
        let listener = TcpListener::bind(self.0)
            .await
            .context("bind TCP publisher")?;
        println!("publisher: tcp://{}", listener.local_addr()?);
        Ok(listener)
    }
}

const VIDEO_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Waiting,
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
    listener: TcpListener,
    distributor: Arc<Distributor>,
    fps: u32,
    state: watch::Sender<Phase>,
) -> Result<()> {
    loop {
        let (stream, addr) = listener.accept().await?;
        info!(%addr, "publisher connected");
        let receive = receive(stream, &distributor, fps, &state);
        tokio::pin!(receive);
        let result = loop {
            tokio::select! {
                biased;
                result = &mut receive => break result,
                incoming = listener.accept() => {
                    let (_, peer) = incoming?;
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
        if ingest.video_frames() != previous && distributor.has_session() {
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
                assert!(!distributor.has_session());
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

    #[tokio::test(start_paused = true)]
    async fn silent_publisher_releases_the_slot() {
        let (stream, _writer) = tokio::io::duplex(128);
        let distributor = Distributor::new(iroh::SecretKey::generate().public(), 1);
        let state = watch::Sender::new(Phase::Waiting);
        let err = receive(stream, &distributor, 30, &state).await.unwrap_err();
        assert!(err.to_string().contains("no configured H.264"));
        assert!(!distributor.has_session());
    }
}
