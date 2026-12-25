//! Demultiplexes MPEG-TS packets into H.264 video and AAC audio.
//!
//! [`TsDemuxer`] reads the PAT and PMT to identify the streams. It reassembles
//! PES payloads with their 90 kHz timestamps. Video goes to [`AuSplitter`].
//! [`AdtsSplitter`] removes ADTS headers and derives the AAC configuration for fMP4.
//!
//! [`AuSplitter`]: crate::annexb::AuSplitter

use std::collections::HashMap;

use bytes::{Buf, Bytes, BytesMut};
use tracing::warn;

use indra_core::stream::{AudioConfig, MAX_FRAME_LEN};

const TS_PACKET_LEN: usize = 188;
const TS_SYNC: u8 = 0x47;

/// Offset of the third sync byte in a packet-aligned stream.
pub const TS_DETECT_LEN: usize = TS_PACKET_LEN * 2;

/// Checks the sync byte of the first three packets after buffering four packets.
pub fn looks_like_ts(buf: &[u8]) -> bool {
    buf.len() >= TS_DETECT_LEN * 2
        && buf[0] == TS_SYNC
        && buf[TS_PACKET_LEN] == TS_SYNC
        && buf[TS_DETECT_LEN] == TS_SYNC
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PesStream {
    /// H.264 video (`stream_type` 0x1b).
    Video,
    /// AAC audio (`stream_type` 0x0f, ADTS).
    Audio,
}

/// One reassembled packetized elementary stream (PES) payload.
#[derive(Debug)]
pub struct PesPayload {
    pub stream: PesStream,
    /// PTS in 90 kHz units (33-bit), if signaled.
    pub pts_90k: Option<u64>,
    pub data: Bytes,
}

#[derive(Debug)]
struct PendingPes {
    stream: PesStream,
    pts_90k: Option<u64>,
    data: BytesMut,
    expected_len: Option<usize>,
}

impl PendingPes {
    /// Starts a PES if the first transport packet contains a complete header.
    fn from_payload(stream: PesStream, payload: &[u8]) -> Option<Self> {
        let (header, body) = payload.split_first_chunk::<9>()?;
        if !header.starts_with(&[0, 0, 1]) {
            return None;
        }
        let pts_90k = if header[7] & 0x80 != 0 {
            body.first_chunk().map(parse_pts)
        } else {
            None
        };
        let header_len = usize::from(header[8]);
        let data = body.get(header_len..)?;
        // A zero PES packet length leaves the payload size unspecified.
        let declared_len = usize::from(u16::from_be_bytes([header[4], header[5]]));
        let expected_len = match declared_len {
            0 => None,
            len => Some(len.checked_sub(3 + header_len)?),
        };
        let len = expected_len.map_or(data.len(), |len| len.min(data.len()));
        Some(Self {
            stream,
            pts_90k,
            data: BytesMut::from(&data[..len]),
            expected_len,
        })
    }

    fn finish(self) -> Option<PesPayload> {
        if self.expected_len.is_some_and(|len| len != self.data.len()) {
            return None;
        }
        Some(PesPayload {
            stream: self.stream,
            pts_90k: self.pts_90k,
            data: self.data.freeze(),
        })
    }
}

/// Reassembles bounded PSI sections, including pointer-field continuations.
#[derive(Debug, Default)]
struct Sections {
    buf: Vec<u8>,
}

impl Sections {
    fn feed(&mut self, start: bool, payload: &[u8]) -> Vec<Vec<u8>> {
        let mut sections = Vec::new();
        let payload = if start {
            let Some((&pointer, rest)) = payload.split_first() else {
                return sections;
            };
            let Some((tail, rest)) = rest.split_at_checked(usize::from(pointer)) else {
                self.buf.clear();
                return sections;
            };
            if !self.buf.is_empty() {
                self.append(tail, &mut sections);
            }
            self.buf.clear();
            rest
        } else {
            if self.buf.is_empty() {
                return sections;
            }
            payload
        };
        self.append(payload, &mut sections);
        sections
    }

    fn append(&mut self, payload: &[u8], sections: &mut Vec<Vec<u8>>) {
        self.buf.extend_from_slice(payload);
        while let Some(length) = section_length(&self.buf) {
            let size = 3 + length;
            if self.buf[0] == 0xff || !(7..=1024).contains(&size) {
                self.buf.clear();
                break;
            }
            if self.buf.len() < size {
                break;
            }
            sections.push(self.buf.drain(..size).collect());
        }
    }
}

/// Incremental MPEG-TS demuxer: PAT/PMT PID discovery and PES
/// reassembly. Garbage between packets is skipped; the resync warning
/// logs once.
#[derive(Debug, Default)]
pub struct TsDemuxer {
    buf: BytesMut,
    pat_sections: Sections,
    pmt_sections: Sections,
    continuity: HashMap<u16, (u8, Vec<u8>)>,
    pmt_pid: Option<u16>,
    video_pid: Option<u16>,
    audio_pid: Option<u16>,
    pending_video: Option<PendingPes>,
    pending_audio: Option<PendingPes>,
    resync_logged: bool,
}

impl TsDemuxer {
    /// Feed one chunk; returns the PES payloads it completes. A PES
    /// completes only when the next PES starts, or at [`Self::finish`].
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<PesPayload> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();

        while let Some(&first) = self.buf.first() {
            if first != TS_SYNC {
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

    /// Flush the PES payloads still under reassembly at end of stream.
    pub fn finish(&mut self) -> Vec<PesPayload> {
        [self.pending_video.take(), self.pending_audio.take()]
            .into_iter()
            .flatten()
            .filter_map(PendingPes::finish)
            .collect()
    }

    fn handle_packet(&mut self, packet: &[u8], events: &mut Vec<PesPayload>) {
        debug_assert_eq!(packet.len(), TS_PACKET_LEN);
        let pusi = packet[1] & 0x40 != 0;
        let pid = (u16::from(packet[1] & 0x1f) << 8) | u16::from(packet[2]);
        let afc = (packet[3] >> 4) & 0x03;
        let mut idx = 4;
        if afc == 0 {
            return; // reserved/invalid
        }
        if afc >= 2 {
            // Adaptation field present: length byte + that many bytes.
            idx += 1 + usize::from(packet[4]);
            if afc == 2 {
                if idx <= TS_PACKET_LEN && packet[4] > 0 && packet[5] & 0x80 != 0 {
                    self.reset_pid(pid);
                    self.continuity.remove(&pid);
                }
                return; // adaptation only, no payload
            }
        }
        if idx > TS_PACKET_LEN {
            return;
        }
        if pid != 0
            && Some(pid) != self.pmt_pid
            && Some(pid) != self.video_pid
            && Some(pid) != self.audio_pid
        {
            return;
        }
        let cc = packet[3] & 0x0f;
        let discontinuity = afc == 3 && packet[4] > 0 && packet[5] & 0x80 != 0;
        let invalid = packet[1] & 0x80 != 0 || packet[3] & 0xc0 != 0;
        if let Some((previous, bytes)) = self.continuity.get(&pid) {
            if !discontinuity && *previous == cc && bytes == packet {
                return;
            }
            if discontinuity || invalid || cc != (previous + 1) % 16 {
                self.reset_pid(pid);
            }
        }
        if invalid {
            self.reset_pid(pid);
            return;
        }
        self.continuity.insert(pid, (cc, packet.to_vec()));
        let payload = &packet[idx..];
        if payload.is_empty() {
            return;
        }

        if pid == 0 {
            for section in self.pat_sections.feed(pusi, payload) {
                self.handle_pat(&section);
            }
        } else if Some(pid) == self.pmt_pid {
            for section in self.pmt_sections.feed(pusi, payload) {
                self.handle_pmt(&section);
            }
        } else if Some(pid) == self.video_pid {
            self.handle_pes(PesStream::Video, pusi, payload, events);
        } else if Some(pid) == self.audio_pid {
            self.handle_pes(PesStream::Audio, pusi, payload, events);
        }
    }

    fn reset_pid(&mut self, pid: u16) {
        if pid == 0 {
            self.pat_sections.buf.clear();
        }
        if Some(pid) == self.pmt_pid {
            self.pmt_sections.buf.clear();
        }
        if Some(pid) == self.video_pid {
            self.pending_video = None;
        }
        if Some(pid) == self.audio_pid {
            self.pending_audio = None;
        }
    }

    fn handle_pat(&mut self, section: &[u8]) {
        let Some(section) = table_section(section, 0) else {
            return;
        };
        let Some(entries) = section.get(8..) else {
            return;
        };
        for entry in entries.as_chunks::<4>().0 {
            let program_number = u16::from_be_bytes([entry[0], entry[1]]);
            if program_number == 0 {
                continue; // network PID entry
            }
            let pmt_pid = (u16::from(entry[2] & 0x1f) << 8) | u16::from(entry[3]);
            if self.pmt_pid != Some(pmt_pid) {
                self.pmt_pid = Some(pmt_pid);
                self.pmt_sections.buf.clear();
                self.continuity.retain(|pid, _| *pid == 0);
                self.video_pid = None;
                self.audio_pid = None;
                self.pending_video = None;
                self.pending_audio = None;
            }
            return; // first program is enough
        }
    }

    fn handle_pmt(&mut self, section: &[u8]) {
        let Some(section) = table_section(section, 2) else {
            return;
        };
        let Some(program_info_len_bytes) = section.get(10..12) else {
            return;
        };
        let program_info_len = (usize::from(program_info_len_bytes[0] & 0x0f) << 8)
            | usize::from(program_info_len_bytes[1]);
        let Some(mut rest) = section.get(12 + program_info_len..) else {
            return;
        };
        let mut video = None;
        let mut audio = None;
        while rest.len() >= 5 {
            let pid = (u16::from(rest[1] & 0x1f) << 8) | u16::from(rest[2]);
            let es_info_len = (usize::from(rest[3] & 0x0f) << 8) | usize::from(rest[4]);
            let Some(next) = rest.get(5 + es_info_len..) else {
                return;
            };
            match rest[0] {
                0x1b if video.is_none() => video = Some(pid),
                0x0f if audio.is_none() => audio = Some(pid),
                _ => {}
            }
            rest = next;
        }
        if video != self.video_pid {
            self.pending_video = None;
        }
        if audio != self.audio_pid {
            self.pending_audio = None;
        }
        self.video_pid = video;
        self.audio_pid = audio;
        self.continuity.retain(|pid, _| {
            *pid == 0 || Some(*pid) == self.pmt_pid || Some(*pid) == video || Some(*pid) == audio
        });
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
                let payload = &payload[..pending.expected_len.map_or(payload.len(), |len| {
                    len.saturating_sub(pending.data.len()).min(payload.len())
                })];
                if pending.data.len().saturating_add(payload.len()) > MAX_FRAME_LEN as usize {
                    *pending_slot = None;
                    warn!("discarding oversized PES");
                } else {
                    pending.data.extend_from_slice(payload);
                }
            }
            return;
        }

        // New PES starts: flush the one under reassembly for this stream.
        if let Some(pending) = pending_slot.take().and_then(PendingPes::finish) {
            events.push(pending);
        }

        *pending_slot = PendingPes::from_payload(stream, payload);
    }
}

/// Parses a 33-bit PTS from its 5-byte PES encoding (90 kHz).
fn parse_pts(b: &[u8; 5]) -> u64 {
    (u64::from(b[0] >> 1 & 0x07) << 30)
        | (u64::from(b[1]) << 22)
        | (u64::from(b[2] >> 1 & 0x7f) << 15)
        | (u64::from(b[3]) << 7)
        | u64::from(b[4] >> 1)
}

/// The section includes a three-byte prefix and a trailing four-byte CRC.
fn table_section(section: &[u8], table_id: u8) -> Option<&[u8]> {
    if section.first()? != &table_id {
        return None;
    }
    let end = (3 + section_length(section)?).checked_sub(4)?;
    section.get(..end)
}

/// Reads the 12-bit `section_length` field of a PSI section (bytes 1..3).
fn section_length(section: &[u8]) -> Option<usize> {
    let b = section.get(1..3)?;
    Some((usize::from(b[0] & 0x0f) << 8) | usize::from(b[1]))
}

/// A configuration change precedes the first frame that uses it.
#[derive(Debug, PartialEq, Eq)]
pub enum AdtsEvent {
    Config(AudioConfig),
    Frame(Bytes),
}

/// Splits an ADTS stream into ordered configuration changes and raw AAC frames.
#[derive(Debug, Default)]
pub struct AdtsSplitter {
    buf: BytesMut,
    /// (profile, `sampling_frequency_index`, channels) of the last header
    /// seen; the config is rebuilt only when this changes.
    config_key: Option<(u8, u8, u8)>,
}

impl AdtsSplitter {
    /// Reports whether the buffer contains input from a previous packet.
    pub fn has_pending_frame(&self) -> bool {
        !self.buf.is_empty()
    }

    /// Emits a configuration change before the first frame that uses it.
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<AdtsEvent> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();

        while self.buf.len() >= 2 {
            // ADTS starts with 12 sync bits.
            if self.buf[0] != 0xff || self.buf[1] & 0xf0 != 0xf0 {
                self.buf.advance(1);
                continue;
            }
            if self.buf.len() < 7 {
                break;
            }
            let protection_absent = self.buf[1] & 0x01 != 0;
            let profile = self.buf[2] >> 6;
            let sfi = (self.buf[2] >> 2) & 0x0f;
            let channels = ((self.buf[2] & 0x01) << 2) | (self.buf[3] >> 6);
            let frame_len = (usize::from(self.buf[3] & 0x03) << 11)
                | (usize::from(self.buf[4]) << 3)
                | usize::from(self.buf[5] >> 5);
            let header_len = if protection_absent { 7 } else { 9 };
            if profile != 1
                || !(2..AudioConfig::SAMPLE_RATES.len()).contains(&usize::from(sfi))
                || !(1..=7).contains(&channels)
                || self.buf[6] & 3 != 0
                || frame_len < header_len
            {
                self.buf.advance(1);
                continue;
            }
            if self.buf.len() < frame_len {
                break; // wait for the rest of the frame
            }
            let frame = self.buf.split_to(frame_len).freeze();
            if frame_len == header_len {
                continue;
            }

            // Derive/refresh the AudioSpecificConfig (ISO/IEC 14496-3):
            // audioObjectType = ADTS profile + 1. The config is fully
            // determined by (profile, sfi, channels), so rebuild it only
            // when those change instead of allocating one per frame.
            let key = (profile, sfi, channels);
            if self.config_key != Some(key) {
                self.config_key = Some(key);
                let object_type = profile + 1;
                let asc = vec![
                    (object_type << 3) | (sfi >> 1),
                    ((sfi & 0x01) << 7) | (channels << 3),
                ];
                events.push(AdtsEvent::Config(AudioConfig {
                    asc,
                    sample_rate: AudioConfig::SAMPLE_RATES[usize::from(sfi)],
                    channels: if channels == 7 { 8 } else { channels },
                }));
            }
            events.push(AdtsEvent::Frame(frame.slice(header_len..)));
        }
        events
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn psi_sections_span_packets_and_honor_pmt_pointer_fields() {
        let packet = pmt(0x100, &[(0x1b, 0x101), (0x0f, 0x102)]);
        let offset = 5 + usize::from(packet[4]);
        let section = &packet[offset + 1..];
        let mut first = vec![2, 0xff, 0xff];
        first.extend_from_slice(&section[..9]);
        let mut second = ts_packet(0x100, false, &section[9..]);
        second[3] |= 1;
        let mut demux = TsDemuxer::default();
        demux.feed(&pat(0x100));
        demux.feed(&ts_packet(0x100, true, &first));
        assert_eq!(demux.video_pid, None);
        demux.feed(&second);
        assert_eq!(demux.video_pid, Some(0x101));
        assert_eq!(demux.audio_pid, Some(0x102));
    }

    #[test]
    fn duplicate_packets_are_ignored_and_missing_packets_discard_pes() {
        let payload = vec![0xab; 500];
        let packets = packets_for(VIDEO_PID, &pes(0xe0, Some(42), &payload));
        let mut demux = TsDemuxer::default();
        demux.feed(&pat_pmt());
        demux.feed(&packets[..188]);
        demux.feed(&packets[..188]);
        demux.feed(&packets[188..]);
        assert_eq!(demux.finish()[0].data.as_ref(), payload);

        let mut demux = TsDemuxer::default();
        demux.feed(&pat_pmt());
        demux.feed(&packets[..188]);
        demux.feed(&packets[376..]);
        assert!(demux.finish().is_empty());
    }

    #[test]
    fn pes_start_requires_a_complete_header_and_valid_length() {
        let mut packet = pes(0xe0, Some(123), &[0xaa]);
        for end in 0..14 {
            assert!(PendingPes::from_payload(PesStream::Video, &packet[..end]).is_none());
        }
        // The two flag bytes, header length byte, and PTS require eight bytes.
        packet[5] = 7;
        assert!(PendingPes::from_payload(PesStream::Video, &packet).is_none());
    }

    #[test]
    fn incomplete_pes_is_not_flushed_at_eof() {
        let mut demux = TsDemuxer::default();
        demux.feed(&pat_pmt());
        let packets = packets_for(VIDEO_PID, &pes(0xe0, Some(42), &[0xab; 500]));
        demux.feed(&packets[..188]);
        assert!(demux.finish().is_empty());
    }

    #[test]
    fn pmt_changes_remove_old_streams() {
        let mut demux = TsDemuxer::default();
        feed_contiguous(&mut demux, &pat_pmt());
        feed_contiguous(&mut demux, &pmt(PMT_PID, &[(0x1b, 0x110)]));
        assert_eq!(demux.video_pid, Some(0x110));
        assert_eq!(demux.audio_pid, None);
    }

    // --- TS crafting helpers -------------------------------------------------

    fn ts_packet(pid: u16, pusi: bool, payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() <= 184);
        let mut v = vec![
            TS_SYNC,
            (u8::from(pusi) << 6) | (pid >> 8) as u8,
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
            v.extend(std::iter::repeat_n(0xff, afl.saturating_sub(1)));
        }
        v.extend_from_slice(payload);
        assert_eq!(v.len(), TS_PACKET_LEN);
        v
    }

    fn pat(pmt_pid: u16) -> Vec<u8> {
        let mut section = vec![
            0x00, // pointer field
            0x00, // table_id: PAT
            0xb0,
            13, // section_syntax + length (13 bytes after this field)
            0x00,
            0x01, // transport_stream_id
            0xc1, // version + current
            0x00,
            0x00, // section numbers
            0x00,
            0x01, // program_number 1
            (0xe0 | (pmt_pid >> 8)) as u8,
            pmt_pid as u8,
        ];
        section.extend([0; 4]); // CRC (unchecked)
        ts_packet(0, true, &section)
    }

    fn pmt(pmt_pid: u16, streams: &[(u8, u16)]) -> Vec<u8> {
        let mut body = vec![
            0x00, // pointer field
            0x02, // table_id: PMT
            0xb0, 0, // placeholder length
            0x00, 0x01, // program_number
            0xc1, 0x00, 0x00, 0xe0, // PCR pid hi (0x10 >> 8 == 0)
            0x10, // PCR pid lo
            0xf0, 0x00, // program_info_length 0
        ];
        for &(stream_type, pid) in streams {
            body.push(stream_type);
            body.push((0xe0 | (pid >> 8)) as u8);
            body.push(pid as u8);
            body.push(0xf0);
            body.push(0x00);
        }
        body.extend([0; 4]); // CRC
        let section_len = (body.len() - 4) as u8;
        body[3] = section_len;
        ts_packet(pmt_pid, true, &body)
    }

    fn pts_bytes(pts: u64) -> [u8; 5] {
        [
            (0x20 | (((pts >> 30) & 0x07) << 1) | 1) as u8,
            (pts >> 22) as u8,
            ((((pts >> 15) & 0x7f) << 1) | 1) as u8,
            (pts >> 7) as u8,
            (((pts & 0x7f) << 1) | 1) as u8,
        ]
    }

    fn pes(stream_id: u8, pts: Option<u64>, data: &[u8]) -> Vec<u8> {
        let mut v = vec![0, 0, 1, stream_id];
        let (flags2, hdr) = match pts {
            Some(p) => (0x80u8, pts_bytes(p).to_vec()),
            None => (0u8, Vec::new()),
        };
        let pes_len = 3 + hdr.len() + data.len();
        let pes_len = u16::try_from(pes_len).unwrap_or(0);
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
        for (index, chunk) in data.chunks(184).enumerate() {
            let mut packet = ts_packet(pid, index == 0, chunk);
            packet[3] |= (index % 16) as u8;
            out.extend(packet);
        }
        out
    }

    const VIDEO_PID: u16 = 0x101;
    const AUDIO_PID: u16 = 0x102;
    const PMT_PID: u16 = 0x100;

    pub(crate) fn video_ts() -> Vec<u8> {
        let mut stream = pat_pmt();
        let video = crate::ingest::tests::video_input();
        stream.extend(packets_for(VIDEO_PID, &pes(0xe0, Some(90_000), &video)));
        stream
    }

    /// A second PES releases the first one without closing the publisher.
    pub(crate) fn video_ts_with_next_pes() -> Vec<u8> {
        let mut stream = video_ts();
        let mut next = ts_packet(
            VIDEO_PID,
            true,
            &pes(0xe0, Some(99_000), &[0, 0, 1, 0x41, 0x80]),
        );
        next[3] |= 1; // continuity counter
        stream.extend(next);
        stream
    }

    fn pat_pmt() -> Vec<u8> {
        let mut v = pat(PMT_PID);
        v.extend(pmt(PMT_PID, &[(0x1b, VIDEO_PID), (0x0f, AUDIO_PID)]));
        v
    }

    fn feed_contiguous(demux: &mut TsDemuxer, data: &[u8]) -> Vec<PesPayload> {
        let mut output = Vec::new();
        for packet in data.as_chunks::<TS_PACKET_LEN>().0 {
            let mut packet = packet.to_vec();
            let pid = (u16::from(packet[1] & 31) << 8) | u16::from(packet[2]);
            let cc = demux
                .continuity
                .get(&pid)
                .map_or(0, |(cc, _)| (cc + 1) % 16);
            packet[3] = (packet[3] & 0xf0) | cc;
            output.extend(demux.feed(&packet));
        }
        output
    }

    #[test]
    fn pat_pmt_pid_discovery() {
        let mut demux = TsDemuxer::default();
        let events = demux.feed(&pat_pmt());
        assert!(events.is_empty());
        assert_eq!(demux.video_pid, Some(VIDEO_PID));
        assert_eq!(demux.audio_pid, Some(AUDIO_PID));
    }

    #[test]
    fn pes_reassembled_across_packets_with_pts() {
        let data: Vec<u8> = (0..500u32).map(|i| (i % 251) as u8).collect();
        let mut stream = pat_pmt();
        stream.extend(packets_for(VIDEO_PID, &pes(0xe0, Some(123_456_789), &data)));

        let mut demux = TsDemuxer::default();
        assert!(feed_contiguous(&mut demux, &stream).is_empty()); // emitted on NEXT PES start
        stream = packets_for(VIDEO_PID, &pes(0xe0, Some(999), &[0xaa]));
        let events = feed_contiguous(&mut demux, &stream);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].stream, PesStream::Video);
        assert_eq!(events[0].pts_90k, Some(123_456_789));
        assert_eq!(&events[0].data[..], &data[..]);
    }

    #[test]
    fn garbage_resync() {
        let mut stream = vec![0xde, 0xad, 0xbe, 0xef, 0x00, 0x11];
        stream.extend(pat_pmt());
        stream.extend(packets_for(AUDIO_PID, &pes(0xc0, Some(42), &[1, 2, 3])));
        stream.extend(packets_for(AUDIO_PID, &pes(0xc0, Some(84), &[4])));

        let mut demux = TsDemuxer::default();
        demux.feed(&stream[..6]);
        let events = feed_contiguous(&mut demux, &stream[6..]);
        assert_eq!(demux.audio_pid, Some(AUDIO_PID));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].pts_90k, Some(42));
        assert_eq!(&events[0].data[..], &[1, 2, 3]);
    }

    #[test]
    fn interleaved_video_and_audio() {
        let mut stream = pat_pmt();
        stream.extend(packets_for(VIDEO_PID, &pes(0xe0, Some(90_000), &[0x65])));
        stream.extend(packets_for(AUDIO_PID, &pes(0xc0, Some(88_000), &[0x21])));
        stream.extend(packets_for(VIDEO_PID, &pes(0xe0, Some(93_000), &[0x41])));

        let mut demux = TsDemuxer::default();
        let events = feed_contiguous(&mut demux, &stream);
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
            0xff,
            0xf1,                                    // sync, MPEG-4, layer 0, protection absent
            0x40 | (3 << 2),                         // profile 1 (LC), sfi 3 (48 kHz)
            0x80 | ((frame_len >> 11) & 0x03) as u8, // channels 2 | len hi
            (frame_len >> 3) as u8,
            (((frame_len & 0x07) << 5) | 0x1f) as u8,
            0xfc,
        ]
        .into_iter()
        .chain(payload.iter().copied())
        .collect()
    }

    #[test]
    fn adts_frames_split_and_asc_derived() {
        let mut stream = adts_frame(&[0xaa; 100]);
        stream.extend(adts_frame(&[0xbb; 50]));

        // Feed byte-at-a-time (chunk-split frames).
        let mut splitter = AdtsSplitter::default();
        let mut events = Vec::new();
        for byte in &stream {
            events.extend(splitter.feed(&[*byte]));
        }
        let [
            AdtsEvent::Config(config),
            AdtsEvent::Frame(first),
            AdtsEvent::Frame(second),
        ] = events.as_slice()
        else {
            panic!("unexpected events: {events:?}");
        };
        assert_eq!(first.as_ref(), &[0xaa; 100]);
        assert_eq!(second.as_ref(), &[0xbb; 50]);

        // AAC LC (AOT 2), 48 kHz (index 3), stereo → ASC 0x11 0x90.
        assert_eq!(config.asc, [0x11, 0x90]);
        assert_eq!(config.sample_rate, 48_000);
        assert_eq!(config.channels, 2);
    }

    #[test]
    fn adts_config_changes_are_independent_of_chunk_boundaries() {
        let first = adts_frame(&[1]);
        let mut second = adts_frame(&[2]);
        second[2] = 0x40 | (4 << 2); // 44.1 kHz
        let mut reference = AdtsSplitter::default();
        let mut expected = reference.feed(&first);
        expected.extend(reference.feed(&second));
        assert!(matches!(
            expected.as_slice(),
            [
                AdtsEvent::Config(AudioConfig {
                    sample_rate: 48_000,
                    ..
                }),
                AdtsEvent::Frame(_),
                AdtsEvent::Config(AudioConfig {
                    sample_rate: 44_100,
                    ..
                }),
                AdtsEvent::Frame(_),
            ]
        ));
        let stream = [first, second].concat();
        for split in 0..=stream.len() {
            let mut splitter = AdtsSplitter::default();
            let mut events = splitter.feed(&stream[..split]);
            events.extend(splitter.feed(&stream[split..]));
            assert_eq!(events, expected, "split at {split}");
        }
    }

    #[test]
    fn adts_skips_reserved_sample_rates_and_resumes_at_the_next_frame() {
        let mut stream = adts_frame(&[1]);
        stream[2] = 0x40 | (13 << 2);
        stream.extend(adts_frame(&[2]));

        let mut splitter = AdtsSplitter::default();
        let events = splitter.feed(&stream);
        assert!(matches!(
            events.as_slice(),
            [AdtsEvent::Config(_), AdtsEvent::Frame(frame)] if frame.as_ref() == [2]
        ));
    }

    #[test]
    fn adts_garbage_resync() {
        let mut stream = vec![0x00, 0x13, 0x37];
        stream.extend(adts_frame(&[0xcc; 10]));
        let mut splitter = AdtsSplitter::default();
        let events = splitter.feed(&stream);
        assert!(
            matches!(events.as_slice(), [AdtsEvent::Config(_), AdtsEvent::Frame(frame)] if frame.len() == 10)
        );
    }

    #[test]
    fn pat_accepts_nonzero_pointer_field() {
        let packet = pat(0x100);
        let offset = 5 + usize::from(packet[4]);
        let mut payload = vec![1, 0xff];
        payload.extend_from_slice(&packet[offset + 1..]);
        let mut demux = TsDemuxer::default();
        demux.feed(&ts_packet(0, true, &payload));
        assert_eq!(demux.pmt_pid, Some(0x100));
    }
}
