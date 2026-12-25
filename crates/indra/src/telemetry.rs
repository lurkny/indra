//! Translate Indra's host state and wire formats into dashboard inputs.

use std::net::Ipv4Addr;
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use iroh::EndpointId;
use n0_future::stream;
use tokio::net::TcpListener;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;
use tracing::warn;

use indra_core::control::ControlMessage;
use indra_core::stream::{Stream, parse_header};
use indra_core::tree::ORPHAN_DEPTH;
use indra_dashboard::{Dashboard, FrameSample, HostStatus, PublisherPhase};

use crate::data_plane::Distributor;
use crate::publisher::Phase;
use crate::tree::CANDIDATE_TTL;

/// The gossip pump keeps this handle while the host owns the server task.
pub(crate) struct HostDashboard(Arc<Dashboard>);

impl HostDashboard {
    pub(crate) async fn start(
        tasks: &mut JoinSet<()>,
        port: u16,
        root: EndpointId,
        distributor: Arc<Distributor>,
        source: &'static str,
        publisher: Option<watch::Receiver<Phase>>,
    ) -> Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))
            .await
            .context("bind dashboard")?;
        let monitor = Arc::new(Dashboard::new(root.to_string(), source, CANDIDATE_TTL));
        let frames = frame_samples(distributor.subscribe());
        let router =
            Arc::clone(&monitor).router(move || host_status(&distributor, publisher.as_ref()));
        println!("dashboard: http://{}/", listener.local_addr()?);
        let handle = Self(Arc::clone(&monitor));
        tasks.spawn(async move {
            tokio::select! {
                () = monitor.sample(frames) => {},
                result = axum::serve(listener, router) => {
                    if let Err(err) = result {
                        warn!("dashboard stopped: {err}");
                    }
                }
            }
        });
        Ok(handle)
    }

    pub(crate) fn observe(&self, message: &ControlMessage) {
        if let ControlMessage::Announce {
            endpoint_id,
            capacity,
            depth,
            parent,
            ..
        } = *message
        {
            self.0.observe(
                endpoint_id.to_string(),
                parent.map(|id| id.to_string()),
                (depth != ORPHAN_DEPTH).then_some(depth),
                capacity,
            );
        }
    }
}

fn host_status(
    distributor: &Distributor,
    publisher: Option<&watch::Receiver<Phase>>,
) -> HostStatus {
    HostStatus {
        phase: publisher.map(|rx| match *rx.borrow() {
            Phase::Waiting => PublisherPhase::Waiting,
            Phase::Negotiating => PublisherPhase::Negotiating,
            Phase::AwaitingConfig => PublisherPhase::AwaitingConfig,
            Phase::Streaming => PublisherPhase::Streaming,
            Phase::Interrupted => PublisherPhase::Interrupted,
        }),
        epoch: distributor.epoch(),
        capacity: distributor.capacity(),
        children: distributor
            .child_ids()
            .iter()
            .map(ToString::to_string)
            .collect(),
    }
}

// Read only the header from the existing broadcast tap. A slow monitor can
// miss samples without delaying the distribution path.
fn frame_samples(
    rx: broadcast::Receiver<(u64, Bytes)>,
) -> impl n0_future::Stream<Item = FrameSample> {
    stream::unfold(rx, |mut rx| async move {
        loop {
            let wire = match rx.recv().await {
                Ok((_, wire)) => wire,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return None,
            };
            let Ok(header) = parse_header(&wire) else {
                continue;
            };
            let len = header.payload_len.get();
            let sample = if header.stream == Stream::Video.as_u8() {
                FrameSample::Video(len)
            } else {
                FrameSample::Audio(len)
            };
            return Some((sample, rx));
        }
    })
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;
    use n0_future::StreamExt;

    use indra_core::stream::Frame;

    use super::*;

    #[test]
    fn host_status_tracks_publisher_and_session_changes() -> Result<()> {
        let distributor = Distributor::new(SecretKey::generate().public(), 4);
        let (tx, rx) = watch::channel(Phase::Waiting);
        let snapshot = || host_status(&distributor, Some(&rx));
        assert!(host_status(&distributor, None).phase.is_none());
        assert_eq!(snapshot().phase, Some(PublisherPhase::Waiting));
        assert_eq!(snapshot().epoch, None);
        distributor.set_header(None)?;
        tx.send_replace(Phase::Streaming);
        let active = snapshot();
        assert_eq!(active.phase, Some(PublisherPhase::Streaming));
        assert!(active.epoch.is_some());
        assert_eq!(active.epoch, distributor.epoch());
        assert_eq!(active.capacity, 4);
        distributor.end_session();
        tx.send_replace(Phase::Interrupted);
        assert_eq!(snapshot().phase, Some(PublisherPhase::Interrupted));
        assert_eq!(snapshot().epoch, None);
        Ok(())
    }

    #[tokio::test]
    async fn lag_and_invalid_headers_do_not_stop_sampling() {
        let (tx, rx) = broadcast::channel(4);
        for _ in 0..4 {
            tx.send((1, Bytes::new())).unwrap();
        }
        for (stream, payload) in [(Stream::Audio, &b"AAC"[..]), (Stream::Video, &b"H264"[..])] {
            let wire = Frame {
                seq: 0,
                timestamp_ms: 0,
                stream,
                payload: Bytes::from_static(payload),
            }
            .encode();
            tx.send((1, wire)).unwrap();
        }
        drop(tx);
        let samples = frame_samples(rx);
        tokio::pin!(samples);
        assert!(matches!(samples.next().await, Some(FrameSample::Audio(3))));
        assert!(matches!(samples.next().await, Some(FrameSample::Video(4))));
        assert!(samples.next().await.is_none());
    }
}
