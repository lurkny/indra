//! MPEG-TS ingest: a small 188-byte packet demuxer that discovers the
//! H.264 video and AAC audio PIDs via PAT/PMT, reassembles PES payloads
//! with their PTS (90 kHz), plus an ADTS frame splitter that emits raw AAC
//! frames and derives the AudioSpecificConfig.
//!
//! Video PES payloads feed the existing Annex B [`AuSplitter`]; audio PES
//! payloads feed [`AdtsSplitter`]. ffmpeg emits AAC-in-TS with ADTS
//! headers, which are stripped here (fMP4 wants raw AAC frames).
//!
//! [`AuSplitter`]: crate::annexb::AuSplitter

use bytes::{Buf, Bytes, BytesMut};
use tracing::{info, warn};

use indra_core::stream::AudioConfig;

/// Bytes per MPEG-TS packet.
pub const TS_PACKET_LEN: usize = 188;
/// TS packet sync byte.
pub const TS_SYNC: u8 = 0x47;
/// Bytes needed to detect TS: sync byte recurring every 188 bytes, 3×.
pub const TS_DETECT_LEN: usize = TS_PACKET_LEN * 2;

/// Returns true if `buf` looks like MPEG-TS (sync byte at 0, 188, 376).
pub fn looks_like_ts(buf: &[u8]) -> bool {
    buf.len() >= TS_DETECT_LEN * 2
        && buf[0] == TS_SYNC
        && buf[TS_PACKET_LEN] == TS_SYNC
        && buf[TS_DETECT_LEN] == TS_SYNC
}

/// Which elementary stream a reassembled PES belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PesStream {
    /// H.264 video (stream_type 0x1B).
    Video,
    /// AAC audio (stream_type 0x0F, ADTS).
    Audio,
}

/// One reassembled PES payload with its presentation timestamp.
#[derive(Debug)]
pub struct PesPayload {
    /// Which elementary stream this payload belongs to.
    pub stream: PesStream,
    /// PES PTS in 90 kHz units (33-bit), if signalled.
    pub pts_90k: Option<u64>,
    /// PES payload bytes (elementary stream data).
    pub data: Bytes,
}

#[derive(Debug)]
struct PendingPes {
    stream: PesStream,
    pts_90k: Option<u64>,
    data: BytesMut,
}

/// Incremental MPEG-TS demuxer: PAT/PMT PID discovery, adaptation-field
/// handling, PES reassembly. Garbage between packets is skipped with a
/// one-time resync log.
#[derive(Debug, Default)]
pub struct TsDemuxer {
    buf: BytesMut,
    pmt_pid: Option<u16>,
    video_pid: Option<u16>,
    audio_pid: Option<u16>,
    pending_video: Option<PendingPes>,
    pending_audio: Option<PendingPes>,
    streams_changed: bool,
    resync_logged: bool,
}

impl TsDemuxer {
    pub fn new() -> Self {
        Self::default()
    }

    /// The discovered video PID, if PMT was seen.
    pub fn video_pid(&self) -> Option<u16> {
        self.video_pid
    }

    /// The discovered audio PID, if PMT was seen.
    pub fn audio_pid(&self) -> Option<u16> {
        self.audio_pid
    }

    /// True once after the PIDs were (re)discovered; for logging.
    pub fn take_streams_changed(&mut self) -> bool {
        std::mem::take(&mut self.streams_changed)
    }

    /// Feeds one chunk; returns the PES payloads it completes.
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<PesPayload> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();

        loop {
            // Resync: drop garbage up to the next sync byte.
            if self.buf.is_empty() {
                break;
            }
            if self.buf[0] != TS_SYNC {
                if !self.resync_logged {
                    warn!("TS sync lost; dropping bytes to next sync");
                    self.resync_logged = true;
                }
                let skip = self
                    .buf
                    .iter()
                    .position(|&b| b == TS_SYNC)
                    .unwrap_or(self.buf.len());
                self.buf.advance(skip);
                continue;
            }
            if self.buf.len() < TS_PACKET_LEN {
                break;
            }
            let packet = self.buf.split_to(TS_PACKET_LEN);
            self.handle_packet(&packet, &mut events);
        }
        events
    }

    /// Flushes the PES payloads under reassembly at end of stream.
    pub fn finish(&mut self) -> Vec<PesPayload> {
        [self.pending_video.take(), self.pending_audio.take()]
            .into_iter()
            .flatten()
            .map(|p| PesPayload {
                stream: p.stream,
                pts_90k: p.pts_90k,
                data: p.data.freeze(),
            })
            .collect()
    }

    fn handle_packet(&mut self, packet: &[u8], events: &mut Vec<PesPayload>) {
        debug_assert_eq!(packet.len(), TS_PACKET_LEN);
        let pusi = packet[1] & 0x40 != 0;
        let pid = (u16::from(packet[1] & 0x1F) << 8) | u16::from(packet[2]);
        let afc = (packet[3] >> 4) & 0x03;
        let mut idx = 4;
        if afc == 0 {
            return; // reserved/invalid
        }
        if afc >= 2 {
            // Adaptation field present: length byte + that many bytes.
            idx += 1 + usize::from(packet[4]);
            if afc == 2 {
                return; // adaptation only, no payload
            }
        }
        if idx > TS_PACKET_LEN {
            return;
        }
        let payload = &packet[idx..];
        if payload.is_empty() {
            return;
        }

        if pid == 0 {
            self.handle_pat(payload);
        } else if Some(pid) == self.pmt_pid {
            self.handle_pmt(payload);
        } else if Some(pid) == self.video_pid {
            self.handle_pes(PesStream::Video, pusi, payload, events);
        } else if Some(pid) == self.audio_pid {
            self.handle_pes(PesStream::Audio, pusi, payload, events);
        }
    }

    fn handle_pat(&mut self, payload: &[u8]) {
        // payload starts with pointer_field (PUSI set for PSI).
        let Some(section) = payload.get(1..) else {
            return;
        };
        // table_id(1) flags+section_length(2) ts_id(2) ver(1) sec(1) last(1)
        let Some(section_len) = section_length(section) else {
            return;
        };
        let end = (3 + section_len).saturating_sub(4).min(section.len()); // minus CRC
        let Some(entries) = section.get(8..end) else {
            return;
        };
        for entry in entries.chunks_exact(4) {
            let program_number = u16::from_be_bytes([entry[0], entry[1]]);
            if program_number == 0 {
                continue; // network PID entry
            }
            let pmt_pid = (u16::from(entry[2] & 0x1F) << 8) | u16::from(entry[3]);
            if self.pmt_pid != Some(pmt_pid) {
                self.pmt_pid = Some(pmt_pid);
            }
            return; // first program is enough
        }
    }

    fn handle_pmt(&mut self, payload: &[u8]) {
        let Some(section) = payload.get(1..) else {
            return;
        };
        let Some(section_len) = section_length(section) else {
            return;
        };
        let end = (3 + section_len).saturating_sub(4).min(section.len()); // minus CRC
        let Some(program_info_len_bytes) = section.get(10..12) else {
            return;
        };
        let program_info_len = (usize::from(program_info_len_bytes[0] & 0x0F) << 8)
            | usize::from(program_info_len_bytes[1]);
        let Some(mut rest) = section.get(12 + program_info_len..end) else {
            return;
        };
        while rest.len() >= 5 {
            let stream_type = rest[0];
            let pid = (u16::from(rest[1] & 0x1F) << 8) | u16::from(rest[2]);
            let es_info_len = (usize::from(rest[3] & 0x0F) << 8) | usize::from(rest[4]);
            match stream_type {
                0x1B if self.video_pid != Some(pid) => {
                    info!(pid, "TS: H.264 video PID discovered");
                    self.video_pid = Some(pid);
                    self.streams_changed = true;
                }
                0x0F if self.audio_pid != Some(pid) => {
                    info!(pid, "TS: AAC audio PID discovered");
                    self.audio_pid = Some(pid);
                    self.streams_changed = true;
                }
                _ => {}
            }
            let Some(next) = rest.get(5 + es_info_len..) else {
                break;
            };
            rest = next;
        }
    }

    fn handle_pes(
        &mut self,
        stream: PesStream,
        pusi: bool,
        payload: &[u8],
        events: &mut Vec<PesPayload>,
    ) {
        // Reassembly is per elementary stream: video and audio PES packets
        // interleave on the wire.
        let pending_slot = match stream {
            PesStream::Video => &mut self.pending_video,
            PesStream::Audio => &mut self.pending_audio,
        };

        if !pusi {
            if let Some(pending) = pending_slot {
                pending.data.extend_from_slice(payload);
            }
            return;
        }

        // New PES starts: flush the one under reassembly for this stream.
        if let Some(pending) = pending_slot.take() {
            events.push(PesPayload {
                stream: pending.stream,
                pts_90k: pending.pts_90k,
                data: pending.data.freeze(),
            });
        }

        // PES header: 00 00 01 | stream_id | len(2) | flags1 | flags2 | hdr_len
        if payload.len() < 9 || payload[0] != 0 || payload[1] != 0 || payload[2] != 1 {
            return;
        }
        let pts_dts_flags = payload[7] >> 6;
        let header_len = usize::from(payload[8]);
        let pts_90k = if pts_dts_flags & 0x02 != 0 {
            payload.get(9..14).map(parse_pts)
        } else {
            None
        };
        let data_start = 9 + header_len;
        let Some(data) = payload.get(data_start..) else {
            return;
        };
        *pending_slot = Some(PendingPes {
            stream,
            pts_90k,
            data: BytesMut::from(data),
        });
    }
}

/// Parses a 33-bit PTS from its 5-byte PES encoding (90 kHz).
fn parse_pts(b: &[u8]) -> u64 {
    (u64::from(b[0] >> 1 & 0x07) << 30)
        | (u64::from(b[1]) << 22)
        | (u64::from(b[2] >> 1 & 0x7F) << 15)
        | (u64::from(b[3]) << 7)
        | u64::from(b[4] >> 1)
}

/// Reads the 12-bit section_length field of a PSI section (bytes 1..3).
fn section_length(section: &[u8]) -> Option<usize> {
    let b = section.get(1..3)?;
    Some((usize::from(b[0] & 0x0F) << 8) | usize::from(b[1]))
}

/// Sampling rates indexed by the ADTS sampling_frequency_index.
const SAMPLE_RATES: [u32; 13] = [
    96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025, 8_000,
    7_350,
];

/// Splits an ADTS-framed AAC elementary stream into raw AAC frames (ADTS
/// headers stripped) and derives the AudioSpecificConfig from the first
/// header.
#[derive(Debug, Default)]
pub struct AdtsSplitter {
    buf: BytesMut,
    config: Option<AudioConfig>,
    config_changed: bool,
}

impl AdtsSplitter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds one chunk; returns raw AAC frames (header stripped).
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<Bytes> {
        self.buf.extend_from_slice(chunk);
        let mut frames = Vec::new();

        loop {
            // Resync: 12 sync bits (0xFF F?).
            if self.buf.len() < 2 {
                break;
            }
            if self.buf[0] != 0xFF || self.buf[1] & 0xF0 != 0xF0 {
                self.buf.advance(1);
                continue;
            }
            if self.buf.len() < 7 {
                break;
            }
            let protection_absent = self.buf[1] & 0x01;
            let profile = self.buf[2] >> 6;
            let sfi = (self.buf[2] >> 2) & 0x0F;
            let channels = ((self.buf[2] & 0x01) << 2) | (self.buf[3] >> 6);
            let frame_len = (usize::from(self.buf[3] & 0x03) << 11)
                | (usize::from(self.buf[4]) << 3)
                | usize::from(self.buf[5] >> 5);
            if frame_len < 7 {
                self.buf.advance(1); // bogus length: resync
                continue;
            }
            if self.buf.len() < frame_len {
                break; // wait for the rest of the frame
            }
            let header_len = if protection_absent == 1 { 7 } else { 9 };
            let frame = self.buf.split_to(frame_len).freeze();
            if frame_len > header_len {
                frames.push(frame.slice(header_len..));
            }

            // Derive/refresh the AudioSpecificConfig (ISO/IEC 14496-3):
            // audioObjectType = ADTS profile + 1.
            let object_type = profile + 1;
            let asc = vec![
                (object_type << 3) | (sfi >> 1),
                ((sfi & 0x01) << 7) | (channels << 3),
            ];
            let sample_rate = SAMPLE_RATES
                .get(usize::from(sfi))
                .copied()
                .unwrap_or(48_000);
            let config = AudioConfig {
                asc,
                sample_rate,
                channels,
            };
            if self.config.as_ref() != Some(&config) {
                self.config = Some(config);
                self.config_changed = true;
            }
        }
        frames
    }

    /// The derived audio config, once after each change (mirrors
    /// [`crate::annexb::AuSplitter::take_codec_change`]).
    pub fn take_codec_change(&mut self) -> Option<AudioConfig> {
        if self.config_changed {
            self.config_changed = false;
            return self.config.clone();
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- TS crafting helpers -------------------------------------------------

    fn ts_packet(pid: u16, pusi: bool, payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() <= 184);
        let mut v = vec![
            TS_SYNC,
            ((pusi as u8) << 6) | (pid >> 8) as u8,
            pid as u8,
            0,
        ];
        if payload.len() == 184 {
            v[3] = 0x10; // payload only
        } else {
            v[3] = 0x30; // adaptation + payload
            let afl = 183 - payload.len();
            v.push(afl as u8);
            // Adaptation field content: flags byte + stuffing.
            v.push(0x00);
            v.extend(std::iter::repeat_n(0xFF, afl.saturating_sub(1)));
        }
        v.extend_from_slice(payload);
        assert_eq!(v.len(), TS_PACKET_LEN);
        v
    }

    fn pat(pmt_pid: u16) -> Vec<u8> {
        let mut section = vec![
            0x00, // pointer field
            0x00, // table_id: PAT
            0xB0,
            13, // section_syntax + length (13 bytes after this field)
            0x00,
            0x01, // transport_stream_id
            0xC1, // version + current
            0x00,
            0x00, // section numbers
            0x00,
            0x01, // program_number 1
            (0xE0 | (pmt_pid >> 8)) as u8,
            pmt_pid as u8,
        ];
        section.extend([0; 4]); // CRC (unchecked)
        ts_packet(0, true, &section)
    }

    fn pmt(pmt_pid: u16, streams: &[(u8, u16)]) -> Vec<u8> {
        let mut body = vec![
            0x00, // pointer field
            0x02, // table_id: PMT
            0xB0, 0, // placeholder length
            0x00, 0x01, // program_number
            0xC1, 0x00, 0x00, 0xE0, // PCR pid hi (0x10 >> 8 == 0)
            0x10, // PCR pid lo
            0xF0, 0x00, // program_info_length 0
        ];
        for &(stream_type, pid) in streams {
            body.push(stream_type);
            body.push((0xE0 | (pid >> 8)) as u8);
            body.push(pid as u8);
            body.push(0xF0);
            body.push(0x00);
        }
        body.extend([0; 4]); // CRC
        let section_len = (body.len() - 3) as u8;
        body[2] = section_len;
        ts_packet(pmt_pid, true, &body)
    }

    fn pts_bytes(pts: u64) -> [u8; 5] {
        [
            (0x20 | (((pts >> 30) & 0x07) << 1) | 1) as u8,
            (pts >> 22) as u8,
            ((((pts >> 15) & 0x7F) << 1) | 1) as u8,
            (pts >> 7) as u8,
            (((pts & 0x7F) << 1) | 1) as u8,
        ]
    }

    fn pes(stream_id: u8, pts: Option<u64>, data: &[u8]) -> Vec<u8> {
        let mut v = vec![0, 0, 1, stream_id];
        let (flags2, hdr) = match pts {
            Some(p) => (0x80u8, pts_bytes(p).to_vec()),
            None => (0u8, Vec::new()),
        };
        let pes_len = 3 + hdr.len() + data.len();
        let pes_len = if pes_len > 0xFFFF { 0 } else { pes_len as u16 };
        v.extend_from_slice(&pes_len.to_be_bytes());
        v.push(0x80); // '10' marker, no scrambling
        v.push(flags2);
        v.push(hdr.len() as u8);
        v.extend_from_slice(&hdr);
        v.extend_from_slice(data);
        v
    }

    /// Splits a byte stream into TS packets for `pid`, PUSI on the first.
    fn packets_for(pid: u16, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut first = true;
        for chunk in data.chunks(184) {
            out.extend(ts_packet(pid, first, chunk));
            first = false;
        }
        out
    }

    const VIDEO_PID: u16 = 0x101;
    const AUDIO_PID: u16 = 0x102;
    const PMT_PID: u16 = 0x100;

    fn pat_pmt() -> Vec<u8> {
        let mut v = pat(PMT_PID);
        v.extend(pmt(PMT_PID, &[(0x1B, VIDEO_PID), (0x0F, AUDIO_PID)]));
        v
    }

    #[test]
    fn pat_pmt_pid_discovery() {
        let mut demux = TsDemuxer::new();
        let events = demux.feed(&pat_pmt());
        assert!(events.is_empty());
        assert_eq!(demux.video_pid(), Some(VIDEO_PID));
        assert_eq!(demux.audio_pid(), Some(AUDIO_PID));
        assert!(demux.take_streams_changed());
        assert!(!demux.take_streams_changed());
    }

    #[test]
    fn pes_reassembled_across_packets_with_pts() {
        let data: Vec<u8> = (0..500u32).map(|i| (i % 251) as u8).collect();
        let mut stream = pat_pmt();
        stream.extend(packets_for(VIDEO_PID, &pes(0xE0, Some(123_456_789), &data)));

        let mut demux = TsDemuxer::new();
        assert!(demux.feed(&stream).is_empty()); // emitted on NEXT PES start
        stream = packets_for(VIDEO_PID, &pes(0xE0, Some(999), &[0xAA]));
        let events = demux.feed(&stream);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].stream, PesStream::Video);
        assert_eq!(events[0].pts_90k, Some(123_456_789));
        assert_eq!(&events[0].data[..], &data[..]);
    }

    #[test]
    fn garbage_resync() {
        let mut stream = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x11];
        stream.extend(pat_pmt());
        stream.extend(packets_for(AUDIO_PID, &pes(0xC0, Some(42), &[1, 2, 3])));
        stream.extend(packets_for(AUDIO_PID, &pes(0xC0, Some(84), &[4])));

        let mut demux = TsDemuxer::new();
        let events = demux.feed(&stream);
        assert_eq!(demux.audio_pid(), Some(AUDIO_PID));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].pts_90k, Some(42));
        assert_eq!(&events[0].data[..], &[1, 2, 3]);
    }

    #[test]
    fn interleaved_video_and_audio() {
        let mut stream = pat_pmt();
        stream.extend(packets_for(VIDEO_PID, &pes(0xE0, Some(90_000), &[0x65])));
        stream.extend(packets_for(AUDIO_PID, &pes(0xC0, Some(88_000), &[0x21])));
        stream.extend(packets_for(VIDEO_PID, &pes(0xE0, Some(93_000), &[0x41])));

        let mut demux = TsDemuxer::new();
        let events = demux.feed(&stream);
        // Video PES emitted when the second video PES starts; audio PES is
        // still pending (emitted at finish or its successor).
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].stream, PesStream::Video);
        assert_eq!(events[0].pts_90k, Some(90_000));
        let flushed = demux.finish();
        // Both streams' pending PES payloads flush at EOF.
        assert_eq!(flushed.len(), 2);
        assert!(
            flushed
                .iter()
                .any(|p| p.stream == PesStream::Video && p.pts_90k == Some(93_000))
        );
        assert!(
            flushed
                .iter()
                .any(|p| p.stream == PesStream::Audio && p.pts_90k == Some(88_000))
        );
    }

    #[test]
    fn pts_roundtrip() {
        for pts in [0, 1, 123_456_789, (1 << 33) - 1] {
            assert_eq!(parse_pts(&pts_bytes(pts)), pts);
        }
    }

    // --- ADTS ----------------------------------------------------------------

    /// Builds an ADTS frame (AAC LC, 48 kHz, stereo) around `payload`.
    fn adts_frame(payload: &[u8]) -> Vec<u8> {
        let frame_len = 7 + payload.len();
        vec![
            0xFF,
            0xF1,                                    // sync, MPEG-4, layer 0, protection absent
            0x40 | (3 << 2),                         // profile 1 (LC), sfi 3 (48 kHz)
            0x80 | ((frame_len >> 11) & 0x03) as u8, // channels 2 | len hi
            (frame_len >> 3) as u8,
            (((frame_len & 0x07) << 5) | 0x1F) as u8,
            0xFC,
        ]
        .into_iter()
        .chain(payload.iter().copied())
        .collect()
    }

    #[test]
    fn adts_frames_split_and_asc_derived() {
        let f1 = adts_frame(&[0xAA; 100]);
        let f2 = adts_frame(&[0xBB; 50]);
        let mut stream = f1.clone();
        stream.extend(&f2);

        // Feed byte-at-a-time (chunk-split frames).
        let mut splitter = AdtsSplitter::new();
        let mut frames = Vec::new();
        for byte in &stream {
            frames.extend(splitter.feed(&[*byte]));
        }
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].len(), 100);
        assert_eq!(frames[0][0], 0xAA);
        assert_eq!(frames[1].len(), 50);

        let config = splitter.take_codec_change().unwrap();
        // AAC LC (AOT 2), 48 kHz (index 3), stereo → ASC 0x11 0x90.
        assert_eq!(config.asc, vec![0x11, 0x90]);
        assert_eq!(config.sample_rate, 48_000);
        assert_eq!(config.channels, 2);
        assert!(splitter.take_codec_change().is_none());
    }

    #[test]
    fn adts_garbage_resync() {
        let mut stream = vec![0x00, 0x13, 0x37];
        stream.extend(adts_frame(&[0xCC; 10]));
        let mut splitter = AdtsSplitter::new();
        let frames = splitter.feed(&stream);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].len(), 10);
    }
}
