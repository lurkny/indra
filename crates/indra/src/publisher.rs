//! Network publishers send MPEG-TS. Each connection owns its demuxer and clocks.

use std::{net::SocketAddr, str::FromStr, sync::Arc};

use anyhow::{Context, Result};
use tokio::{io::AsyncReadExt, net::TcpListener};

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

pub async fn run(listener: TcpListener, distributor: Arc<Distributor>, fps: u32) -> Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let mut ingest = Ingest::new(Format::TransportStream, fps);
    let mut chunk = vec![0; 64 * 1024];
    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return ingest.finish(&distributor);
        }
        ingest.feed(&chunk[..n], &distributor)?;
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
    async fn tcp_accepts_fragmented_ts_and_flushes_at_eof() -> Result<()> {
        let listener = "tcp://127.0.0.1:0".parse::<ListenAddr>()?.bind().await?;
        let addr = listener.local_addr()?;
        let distributor = Arc::new(Distributor::new(iroh::SecretKey::generate().public(), 1));
        let mut frames = distributor.subscribe();
        let driver = tokio::spawn(run(listener, distributor, 30));
        let mut publisher = TcpStream::connect(addr).await?;
        for chunk in crate::ts::tests::video_ts().chunks(17) {
            publisher.write_all(chunk).await?;
        }
        publisher.shutdown().await?;
        driver.await??;
        for seq in 0..3 {
            let frame = Frame::decode(frames.try_recv()?.1)?;
            assert_eq!(frame.seq, seq);
        }
        Ok(())
    }
}
