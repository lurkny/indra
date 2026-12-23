//! Incremental live ingest shared by chunk reads and EOF handling.

use anyhow::{Context, Result};
use bytes::Bytes;

use indra_core::stream::{AudioConfig, Codec, Frame, Stream, StreamHeader};

use crate::annexb::{self, AuSplitter, NAL_PPS, NAL_SPS};
use crate::data_plane::Distributor;
use crate::ts::{AdtsEvent, AdtsSplitter, PesPayload, PesStream, TsDemuxer};

/// Framing of the incoming H.264 stream.
pub enum Format {
    AnnexB,
    TransportStream,
}

/// Tracks the codec settings and timestamps for one source connection.
pub struct Ingest {
    video: Video,
    transport: Option<Transport>,
}

struct Video {
    splitter: AuSplitter,
    fps: u32,
    seq: u64,
    pts: Option<u64>,
    sps: Vec<u8>,
    pps: Vec<u8>,
    audio: Option<AudioConfig>,
}

#[derive(Default)]
struct Transport {
    demux: TsDemuxer,
    audio: AdtsSplitter,
    audio_seq: u64,
    audio_origin_90k: u64,
    audio_samples: u64,
    latest_pts: Option<u64>,
}

impl Ingest {
    /// Uses `fps` for frames without a timestamp. The caller validates the frame rate.
    pub fn new(format: Format, fps: u32) -> Self {
        Self {
            video: Video {
                splitter: AuSplitter::new(),
                fps,
                seq: 0,
                pts: None,
                sps: Vec::new(),
                pps: Vec::new(),
                audio: None,
            },
            transport: match format {
                Format::AnnexB => None,
                Format::TransportStream => Some(Transport::default()),
            },
        }
    }

    /// Returns the number of video frames published since the source connected.
    pub fn video_frames(&self) -> u64 {
        self.video.seq
    }

    /// Publishes complete frames and retains partial input until the next call.
    pub fn feed(&mut self, bytes: &[u8], distributor: &Distributor) -> Result<()> {
        if let Some(transport) = &mut self.transport {
            for pes in transport.demux.feed(bytes) {
                transport.feed_pes(&pes, &mut self.video, distributor)?;
            }
        } else {
            self.video.feed(bytes, None, distributor)?;
        }
        Ok(())
    }

    /// Flushes the final transport packets before the last video access unit.
    pub fn finish(&mut self, distributor: &Distributor) -> Result<()> {
        if let Some(transport) = &mut self.transport {
            for pes in transport.demux.finish() {
                transport.feed_pes(&pes, &mut self.video, distributor)?;
            }
        }
        for au in self.video.splitter.finish() {
            self.video.publish(au, self.video.pts, distributor)?;
        }
        Ok(())
    }
}

impl Video {
    fn configure(&self, distributor: &Distributor) -> Result<()> {
        if self.sps.is_empty() || self.pps.is_empty() {
            return Ok(());
        }
        distributor.set_header(Some(StreamHeader {
            codec: Codec::H264,
            sps: self.sps.clone(),
            pps: self.pps.clone(),
            fps: self.fps,
            audio: self.audio.clone(),
        }))
    }

    fn feed(&mut self, bytes: &[u8], pts: Option<u64>, distributor: &Distributor) -> Result<()> {
        let previous = self.pts;
        self.pts = pts;
        for (index, au) in self.splitter.feed(bytes).into_iter().enumerate() {
            // An AU completes at the following AU's boundary. For the usual
            // one-AU-per-PES input, it belongs to the preceding PES timestamp.
            let timestamp = if index == 0 {
                previous.or(pts)
            } else {
                pts.map(|pts| pts + (index as u64 - 1) * 90_000 / u64::from(self.fps))
            };
            self.publish(au, timestamp, distributor)?;
        }
        Ok(())
    }

    fn publish(&mut self, au: Bytes, pts: Option<u64>, distributor: &Distributor) -> Result<()> {
        let mut changed = false;
        for (_, range) in annexb::nal_ranges(&au) {
            let nal = &au[range];
            let Some(header) = nal.first() else {
                continue;
            };
            let slot = match header & 0x1f {
                NAL_SPS => &mut self.sps,
                NAL_PPS => &mut self.pps,
                _ => continue,
            };
            if slot.as_slice() != nal {
                *slot = nal.to_vec();
                changed = true;
            }
        }
        if changed {
            self.configure(distributor)?;
        }
        distributor.publish(&Frame {
            seq: self.seq,
            timestamp_ms: pts.map_or_else(|| self.seq * 1000 / u64::from(self.fps), |pts| pts / 90),
            stream: Stream::Video,
            payload: au,
        });
        self.seq += 1;
        Ok(())
    }
}

impl Transport {
    fn feed_pes(
        &mut self,
        pes: &PesPayload,
        video: &mut Video,
        distributor: &Distributor,
    ) -> Result<()> {
        let pts = pes.pts_90k.map(|pts| self.unwrap_pts(pts));
        match pes.stream {
            PesStream::Video => video.feed(&pes.data, pts, distributor),
            PesStream::Audio => self.feed_audio(&pes.data, pts, video, distributor),
        }
    }

    fn feed_audio(
        &mut self,
        data: &[u8],
        pts: Option<u64>,
        video: &mut Video,
        distributor: &Distributor,
    ) -> Result<()> {
        if !self.audio.has_pending_frame()
            && let Some(pts) = pts
        {
            self.audio_origin_90k = pts;
            self.audio_samples = 0;
        }
        for event in self.audio.feed(data) {
            match event {
                AdtsEvent::Config(config) => {
                    // Advance the clock at the old rate before using the new one.
                    if let Some(old) = video.audio.replace(config) {
                        self.audio_origin_90k = self.audio_pts(old.sample_rate);
                        self.audio_samples = 0;
                    }
                    video.configure(distributor)?;
                }
                AdtsEvent::Frame(payload) => {
                    let config = video
                        .audio
                        .as_ref()
                        .context("AAC frame before ADTS configuration")?;
                    distributor.publish(&Frame {
                        seq: self.audio_seq,
                        timestamp_ms: self.audio_pts(config.sample_rate) / 90,
                        stream: Stream::Audio,
                        payload,
                    });
                    self.audio_seq += 1;
                    self.audio_samples += 1024;
                }
            }
        }
        Ok(())
    }

    fn audio_pts(&self, sample_rate: u32) -> u64 {
        self.audio_origin_90k + self.audio_samples * 90_000 / u64::from(sample_rate)
    }

    /// Choose the nearest 33-bit PTS epoch, preserving interleaved A/V offsets.
    fn unwrap_pts(&mut self, pts: u64) -> u64 {
        const WRAP: u64 = 1 << 33;
        let last = self.latest_pts.unwrap_or(pts);
        let mut unwrapped = (last & !(WRAP - 1)) | pts;
        if unwrapped + WRAP / 2 < last {
            unwrapped += WRAP;
        } else if unwrapped > last + WRAP / 2 && unwrapped >= WRAP {
            unwrapped -= WRAP;
        }
        self.latest_pts = Some(last.max(unwrapped));
        unwrapped
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use iroh::SecretKey;

    use super::*;

    pub(crate) fn video_input() -> Vec<u8> {
        let sps = [
            0x67, 0x64, 0x00, 0x0d, 0xac, 0xb2, 0x02, 0x83, 0xf6, 0x02, 0x20, 0x00, 0x00, 0x03,
            0x00, 0x20, 0x00, 0x00, 0x07, 0x91, 0xe2, 0x85, 0x49,
        ];
        let pps = [0x68, 0xeb, 0xc3, 0xcb, 0x22, 0xc0];
        let mut bytes = Vec::new();
        for nal in [
            &sps[..],
            &pps[..],
            &[0x65, 0x80],
            &[0x41, 0x80],
            &[0x41, 0x80],
        ] {
            bytes.extend_from_slice(&[0, 0, 0, 1]);
            bytes.extend_from_slice(nal);
        }
        bytes
    }

    #[test]
    fn raw_ingest_configures_before_frames_and_flushes_eof() {
        let root = SecretKey::from_bytes(&[1; 32]).public();
        let distributor = Distributor::new(root, 1);
        let mut frames = distributor.subscribe();
        let mut ingest = Ingest::new(Format::AnnexB, 30);
        for chunk in video_input().chunks(7) {
            ingest.feed(chunk, &distributor).unwrap();
        }
        ingest.finish(&distributor).unwrap();
        let mut epoch = None;
        for seq in 0..3 {
            let (current_epoch, wire) = frames.try_recv().unwrap();
            assert_eq!(*epoch.get_or_insert(current_epoch), current_epoch);
            let frame = Frame::decode(wire).unwrap();
            assert_eq!(frame.seq, seq);
            assert_eq!(frame.timestamp_ms, seq * 1000 / 30);
        }
        assert!(frames.try_recv().is_err());
    }

    #[test]
    fn final_video_pes_uses_its_own_timestamp() {
        let root = SecretKey::from_bytes(&[1; 32]).public();
        let distributor = Distributor::new(root, 1);
        let mut frames = distributor.subscribe();
        let mut ingest = Ingest::new(Format::TransportStream, 30);
        let transport = ingest.transport.as_mut().unwrap();
        // First PES holds one AU and its codec headers. The following PES
        // causes that AU to complete; EOF flushes the second AU.
        let mut first = video_input();
        first.truncate(first.len() - 12);
        transport
            .feed_pes(
                &PesPayload {
                    stream: PesStream::Video,
                    pts_90k: Some(90_000),
                    data: Bytes::from(first),
                },
                &mut ingest.video,
                &distributor,
            )
            .unwrap();
        transport
            .feed_pes(
                &PesPayload {
                    stream: PesStream::Video,
                    pts_90k: Some(93_000),
                    data: Bytes::from_static(&[0, 0, 0, 1, 0x41, 0x80]),
                },
                &mut ingest.video,
                &distributor,
            )
            .unwrap();
        ingest.finish(&distributor).unwrap();
        assert_eq!(
            Frame::decode(frames.try_recv().unwrap().1)
                .unwrap()
                .timestamp_ms,
            1000
        );
        assert_eq!(
            Frame::decode(frames.try_recv().unwrap().1)
                .unwrap()
                .timestamp_ms,
            1033
        );
    }

    #[test]
    fn audio_rate_changes_within_one_pes_preserve_epochs_and_timing() {
        let root = SecretKey::from_bytes(&[1; 32]).public();
        let distributor = Distributor::new(root, 1);
        let mut ingest = Ingest::new(Format::TransportStream, 30);
        ingest
            .video
            .feed(&video_input(), None, &distributor)
            .unwrap();
        let mut frames = distributor.subscribe();
        // Stereo AAC-LC, alternating between 48 kHz and 44.1 kHz.
        let data = Bytes::from_static(&[
            0xff, 0xf1, 0x4c, 0x80, 1, 0x1f, 0xfc, 1, 0xff, 0xf1, 0x50, 0x80, 1, 0x1f, 0xfc, 2,
            0xff, 0xf1, 0x4c, 0x80, 1, 0x1f, 0xfc, 3,
        ]);
        ingest
            .transport
            .as_mut()
            .unwrap()
            .feed_pes(
                &PesPayload {
                    stream: PesStream::Audio,
                    pts_90k: Some(90_000),
                    data,
                },
                &mut ingest.video,
                &distributor,
            )
            .unwrap();
        let mut epochs = Vec::new();
        for (index, timestamp) in [1000, 1021, 1044].into_iter().enumerate() {
            let (epoch, wire) = frames.try_recv().unwrap();
            let frame = Frame::decode(wire).unwrap();
            assert_eq!(frame.payload.as_ref(), &[index as u8 + 1]);
            assert_eq!(frame.timestamp_ms, timestamp);
            epochs.push(epoch);
        }
        assert_eq!(epochs, [epochs[0], epochs[0] + 1, epochs[0] + 2]);
    }

    #[test]
    fn pts_wrap_preserves_av_offset() {
        let mut transport = Transport::default();
        let wrap = 1 << 33;
        assert_eq!(transport.unwrap_pts(wrap - 100), wrap - 100);
        assert_eq!(transport.unwrap_pts(20), wrap + 20);
        assert_eq!(transport.unwrap_pts(wrap - 10), wrap - 10);
        assert_eq!(transport.unwrap_pts(50), wrap + 50);
    }
}
