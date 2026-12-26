//! Demultiplexes MPEG-TS packets into H.264 video and AAC audio.
//!
//! [`TsDemuxer`] reads the PAT and PMT to identify the streams. It reassembles
//! PES payloads with their 90 kHz timestamps. Video goes to [`AuSplitter`].
//! [`AdtsSplitter`] removes ADTS headers and derives the AAC configuration for fMP4.
//!
//! [`AuSplitter`]: crate::annexb::AuSplitter

use std::fmt;

use adts_reader::{
    AdtsHeader, AdtsHeaderError, AudioObjectType, ChannelConfiguration, SamplingFrequencyIndex,
};
use bytes::{Buf, Bytes, BytesMut};
use memchr::memchr;
use mpeg2ts_reader::StreamType;
use mpeg2ts_reader::packet::{ContinuityCounter, Packet};
use mpeg2ts_reader::pes::{PesContents, PesError, PesHeader, PesLength, PtsDts};
use mpeg2ts_reader::psi::pat::{PAT_PID, PatSection, ProgramDescriptor};
use mpeg2ts_reader::psi::pmt::PmtSection;
use mpeg2ts_reader::psi::{
    BufferSectionSyntaxParser, CrcCheckWholeSectionSyntaxPayloadParser, CurrentNext,
    SectionCommonHeader, SectionPacketConsumer, SectionSyntaxSectionProcessor, TableSyntaxHeader,
    WholeSectionSyntaxPayloadParser,
};
use tracing::warn;

use indra_core::stream::{AudioConfig, MAX_FRAME_LEN};

const TS_PACKET_LEN: usize = Packet::SIZE;
const TS_SYNC: u8 = Packet::SYNC_BYTE;
const PSI_HEADER_LEN: usize = SectionCommonHeader::SIZE + TableSyntaxHeader::SIZE;
const PSI_CRC_LEN: usize = 4;

/// Offset of the third sync byte in a packet-aligned stream.
pub const TS_DETECT_LEN: usize = TS_PACKET_LEN * 2;

/// Checks the sync byte of the first three packets after buffering four packets.
pub fn looks_like_ts(buf: &[u8]) -> bool {
    buf.len() >= TS_DETECT_LEN * 2
        && Packet::is_sync_byte(buf[0])
        && Packet::is_sync_byte(buf[TS_PACKET_LEN])
        && Packet::is_sync_byte(buf[TS_DETECT_LEN])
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
        let header = PesHeader::from_bytes(payload)?;
        let PesContents::Parsed(Some(parsed)) = header.contents() else {
            return None;
        };
        let pts_90k = match parsed.pts_dts() {
            Ok(PtsDts::PtsOnly(Ok(pts)) | PtsDts::Both { pts: Ok(pts), .. }) => Some(pts.value()),
            Err(PesError::FieldNotPresent) => None,
            _ => return None,
        };
        let data = parsed.payload();
        let optional_header_len = payload.len() - 6 - data.len();
        let expected_len = match header.pes_packet_length() {
            PesLength::Unbounded => None,
            PesLength::Bounded(len) => usize::from(len.get()).checked_sub(optional_header_len),
        };
        if matches!(header.pes_packet_length(), PesLength::Bounded(_)) && expected_len.is_none() {
            return None;
        }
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

type PsiConsumer<P> = SectionPacketConsumer<
    SectionSyntaxSectionProcessor<
        BufferSectionSyntaxParser<CrcCheckWholeSectionSyntaxPayloadParser<P>>,
    >,
>;

fn new_psi_consumer<P: WholeSectionSyntaxPayloadParser>(parser: P) -> PsiConsumer<P> {
    SectionPacketConsumer::new(SectionSyntaxSectionProcessor::new(
        BufferSectionSyntaxParser::new(CrcCheckWholeSectionSyntaxPayloadParser::new(parser)),
    ))
}

struct PatHandler;

impl WholeSectionSyntaxPayloadParser for PatHandler {
    type Context = Option<u16>;

    fn section<'a>(
        &mut self,
        discovered_pmt: &mut Self::Context,
        header: &SectionCommonHeader,
        table_syntax_header: &TableSyntaxHeader<'a>,
        data: &'a [u8],
    ) {
        if header.table_id != 0x00
            || table_syntax_header.current_next_indicator() != CurrentNext::Current
        {
            return;
        }
        let Some(body) = data.get(PSI_HEADER_LEN..data.len().saturating_sub(PSI_CRC_LEN)) else {
            return;
        };
        for entry in PatSection::new(body).programs() {
            if let ProgramDescriptor::Program { pid, .. } = entry {
                *discovered_pmt = Some(u16::from(pid));
                return;
            }
        }
    }
}

struct PmtHandler;

impl WholeSectionSyntaxPayloadParser for PmtHandler {
    type Context = Option<(Option<u16>, Option<u16>)>;

    fn section<'a>(
        &mut self,
        discovered_streams: &mut Self::Context,
        header: &SectionCommonHeader,
        table_syntax_header: &TableSyntaxHeader<'a>,
        data: &'a [u8],
    ) {
        if header.table_id != 0x02
            || table_syntax_header.current_next_indicator() != CurrentNext::Current
        {
            return;
        }
        let Some(body) = data.get(PSI_HEADER_LEN..data.len().saturating_sub(PSI_CRC_LEN)) else {
            return;
        };
        let Ok(pmt) = PmtSection::from_bytes(body) else {
            return;
        };
        let mut video = None;
        let mut audio = None;
        for stream in pmt.streams() {
            let pid = u16::from(stream.elementary_pid());
            match stream.stream_type() {
                StreamType::H264 if video.is_none() => video = Some(pid),
                StreamType::ADTS if audio.is_none() => audio = Some(pid),
                _ => {}
            }
        }
        *discovered_streams = Some((video, audio));
    }
}

struct PidContinuity {
    pid: u16,
    cc: ContinuityCounter,
    packet: [u8; TS_PACKET_LEN],
}

/// Incremental MPEG-TS demuxer: PAT/PMT PID discovery and PES
/// reassembly. Garbage between packets is skipped; the resync warning
/// logs once.
pub struct TsDemuxer {
    buf: BytesMut,
    pat_sections: PsiConsumer<PatHandler>,
    pmt_sections: PsiConsumer<PmtHandler>,
    continuity: [Option<PidContinuity>; 4],
    pmt_pid: Option<u16>,
    video_pid: Option<u16>,
    audio_pid: Option<u16>,
    pending_video: Option<PendingPes>,
    pending_audio: Option<PendingPes>,
    resync_logged: bool,
}

impl Default for TsDemuxer {
    fn default() -> Self {
        Self {
            buf: BytesMut::new(),
            pat_sections: new_psi_consumer(PatHandler),
            pmt_sections: new_psi_consumer(PmtHandler),
            continuity: [None, None, None, None],
            pmt_pid: None,
            video_pid: None,
            audio_pid: None,
            pending_video: None,
            pending_audio: None,
            resync_logged: false,
        }
    }
}

impl fmt::Debug for TsDemuxer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TsDemuxer")
            .field("pmt_pid", &self.pmt_pid)
            .field("video_pid", &self.video_pid)
            .field("audio_pid", &self.audio_pid)
            .field("pending_video", &self.pending_video)
            .field("pending_audio", &self.pending_audio)
            .field("resync_logged", &self.resync_logged)
            .finish_non_exhaustive()
    }
}

impl TsDemuxer {
    /// Feed one chunk; returns the PES payloads it completes. A PES
    /// completes only when the next PES starts, or at [`Self::finish`].
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<PesPayload> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();

        while let Some(&first) = self.buf.first() {
            if !Packet::is_sync_byte(first) {
                if !self.resync_logged {
                    warn!("TS sync lost; dropping bytes to next sync");
                    self.resync_logged = true;
                }
                let skip = memchr(TS_SYNC, &self.buf).unwrap_or(self.buf.len());
                self.buf.advance(skip);
                continue;
            }
            let Some(&raw) = self.buf.first_chunk::<TS_PACKET_LEN>() else {
                break;
            };
            self.buf.advance(TS_PACKET_LEN);
            self.handle_packet(&raw, &mut events);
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

    fn handle_packet(&mut self, raw: &[u8; TS_PACKET_LEN], events: &mut Vec<PesPayload>) {
        let packet = Packet::new(raw);
        let pid = packet.pid();
        let raw_pid = u16::from(pid);
        let ac = packet.adaptation_control();
        if !ac.has_payload() && !ac.has_adaptation_field() {
            return;
        }
        if !ac.has_payload() {
            if packet
                .adaptation_field()
                .is_some_and(|af| af.discontinuity_indicator())
            {
                self.reset_pid(raw_pid);
                self.remove_continuity(raw_pid);
            }
            return;
        }
        let Some(payload) = packet.payload() else {
            return;
        };
        if pid != PAT_PID
            && Some(raw_pid) != self.pmt_pid
            && Some(raw_pid) != self.video_pid
            && Some(raw_pid) != self.audio_pid
        {
            return;
        }

        let cc = packet.continuity_counter();
        let discontinuity = packet
            .adaptation_field()
            .is_some_and(|af| af.discontinuity_indicator());
        let invalid = packet.transport_error_indicator()
            || packet.transport_scrambling_control().is_scrambled();
        if let Some(previous) = self.continuity_for(raw_pid) {
            if !discontinuity && previous.cc == cc && &previous.packet == raw {
                return;
            }
            if discontinuity || invalid || !cc.follows(previous.cc) {
                self.reset_pid(raw_pid);
            }
        }
        if invalid {
            self.reset_pid(raw_pid);
            return;
        }
        self.record_continuity(raw_pid, cc, raw);

        if pid == PAT_PID {
            let mut discovered_pmt = None;
            self.pat_sections.consume(&mut discovered_pmt, &packet);
            if let Some(pmt_pid) = discovered_pmt {
                self.apply_pmt_pid(pmt_pid);
            }
        } else if Some(raw_pid) == self.pmt_pid {
            let mut discovered_streams = None;
            self.pmt_sections.consume(&mut discovered_streams, &packet);
            if let Some((video, audio)) = discovered_streams {
                self.apply_streams(video, audio);
            }
        } else if Some(raw_pid) == self.video_pid {
            self.handle_pes(
                PesStream::Video,
                packet.payload_unit_start_indicator(),
                payload,
                events,
            );
        } else if Some(raw_pid) == self.audio_pid {
            self.handle_pes(
                PesStream::Audio,
                packet.payload_unit_start_indicator(),
                payload,
                events,
            );
        }
    }

    fn continuity_for(&self, pid: u16) -> Option<&PidContinuity> {
        self.continuity
            .iter()
            .flatten()
            .find(|entry| entry.pid == pid)
    }

    fn record_continuity(&mut self, pid: u16, cc: ContinuityCounter, raw: &[u8; TS_PACKET_LEN]) {
        if let Some(entry) = self
            .continuity
            .iter_mut()
            .flatten()
            .find(|entry| entry.pid == pid)
        {
            entry.cc = cc;
            entry.packet = *raw;
            return;
        }
        if let Some(slot) = self.continuity.iter_mut().find(|slot| slot.is_none()) {
            *slot = Some(PidContinuity {
                pid,
                cc,
                packet: *raw,
            });
        }
    }

    fn remove_continuity(&mut self, pid: u16) {
        for slot in &mut self.continuity {
            if slot.as_ref().is_some_and(|entry| entry.pid == pid) {
                *slot = None;
            }
        }
    }

    fn retain_continuity(&mut self, keep: impl Fn(u16) -> bool) {
        for slot in &mut self.continuity {
            if slot.as_ref().is_some_and(|entry| !keep(entry.pid)) {
                *slot = None;
            }
        }
    }

    fn reset_pid(&mut self, pid: u16) {
        if pid == u16::from(PAT_PID) {
            self.pat_sections = new_psi_consumer(PatHandler);
        }
        if Some(pid) == self.pmt_pid {
            self.pmt_sections = new_psi_consumer(PmtHandler);
        }
        if Some(pid) == self.video_pid {
            self.pending_video = None;
        }
        if Some(pid) == self.audio_pid {
            self.pending_audio = None;
        }
    }

    fn apply_pmt_pid(&mut self, pmt_pid: u16) {
        if self.pmt_pid != Some(pmt_pid) {
            self.pmt_pid = Some(pmt_pid);
            self.pmt_sections = new_psi_consumer(PmtHandler);
            self.retain_continuity(|pid| pid == u16::from(PAT_PID));
            self.video_pid = None;
            self.audio_pid = None;
            self.pending_video = None;
            self.pending_audio = None;
        }
    }

    fn apply_streams(&mut self, video: Option<u16>, audio: Option<u16>) {
        if video != self.video_pid {
            self.pending_video = None;
        }
        if audio != self.audio_pid {
            self.pending_audio = None;
        }
        self.video_pid = video;
        self.audio_pid = audio;
        let pmt_pid = self.pmt_pid;
        self.retain_continuity(|pid| {
            pid == u16::from(PAT_PID)
                || Some(pid) == pmt_pid
                || Some(pid) == video
                || Some(pid) == audio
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
    /// (`sampling_frequency_index`, `channel_configuration`) of the last AAC-LC
    /// header seen; the config is rebuilt only when this changes.
    config_key: Option<(SamplingFrequencyIndex, ChannelConfiguration)>,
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

        while !self.buf.is_empty() {
            if self.buf[0] != 0xff {
                let skip = memchr(0xff, &self.buf).unwrap_or(self.buf.len());
                self.buf.advance(skip);
                continue;
            }
            if self.buf.len() >= 2 && self.buf[1] & 0xf0 != 0xf0 {
                self.buf.advance(1);
                continue;
            }
            let header = match AdtsHeader::from_bytes(&self.buf) {
                Ok(header) => header,
                Err(AdtsHeaderError::NotEnoughData { .. }) => break,
                Err(
                    AdtsHeaderError::BadSyncWord(_)
                    | AdtsHeaderError::BadFrameLength { .. }
                    | AdtsHeaderError::BadSamplingFrequency(_),
                ) => {
                    self.buf.advance(1);
                    continue;
                }
            };

            let sfi = header.sampling_frequency();
            let channel_config = header.channel_configuration();
            let channels = match channel_config {
                ChannelConfiguration::MONO => 1,
                ChannelConfiguration::STEREO => 2,
                ChannelConfiguration::THREE => 3,
                ChannelConfiguration::FOUR => 4,
                ChannelConfiguration::FIVE => 5,
                ChannelConfiguration::FIVE_ONE => 6,
                ChannelConfiguration::SEVEN_ONE => 8,
                _ => {
                    self.buf.advance(1);
                    continue;
                }
            };
            let Some(sample_rate) = sfi.freq().filter(|&rate| rate <= u32::from(u16::MAX)) else {
                self.buf.advance(1);
                continue;
            };
            if header.audio_object_type() != AudioObjectType::AAC_LC
                || header.number_of_raw_data_blocks_in_frame() != 1
            {
                self.buf.advance(1);
                continue;
            }

            let frame_len = usize::from(header.frame_length());
            let Ok(payload) = header.payload() else {
                break; // wait for the rest of the frame
            };
            let payload_len = payload.len();
            let frame = self.buf.split_to(frame_len).freeze();
            if payload_len == 0 {
                continue;
            }

            let key = (sfi, channel_config);
            if self.config_key != Some(key) {
                self.config_key = Some(key);
                let object_type = u8::from(AudioObjectType::AAC_LC);
                let rate_index = u8::from(sfi);
                let channel_index = u8::from(channel_config);
                let asc = vec![
                    (object_type << 3) | (rate_index >> 1),
                    ((rate_index & 0x01) << 7) | (channel_index << 3),
                ];
                events.push(AdtsEvent::Config(AudioConfig {
                    asc,
                    sample_rate,
                    channels,
                }));
            }
            events.push(AdtsEvent::Frame(frame.slice(frame_len - payload_len..)));
        }
        events
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use mpeg2ts_reader::mpegts_crc;
    use mpeg2ts_reader::pes::Timestamp;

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
    fn psi_sections_with_corrupt_crc_are_rejected() {
        let mut corrupt_pat = pat(PMT_PID);
        *corrupt_pat.last_mut().unwrap() ^= 0xff;
        let mut demux = TsDemuxer::default();
        demux.feed(&corrupt_pat);
        assert_eq!(demux.pmt_pid, None);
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
        let crc = mpegts_crc::sum32(&section[1..]);
        section.extend_from_slice(&crc.to_be_bytes());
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
        body[3] = body.len() as u8;
        let crc = mpegts_crc::sum32(&body[1..]);
        body.extend_from_slice(&crc.to_be_bytes());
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
                .continuity_for(pid)
                .map_or(0, |entry| (entry.cc.count() + 1) % 16);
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
            assert_eq!(
                Timestamp::from_pts_bytes(&pts_bytes(pts)).unwrap().value(),
                pts
            );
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
