//! Splits H.264 Annex B input into access units (AUs) for files and live streams.
//!
//! A new AU starts at an access-unit delimiter (NAL type 9) or at a slice
//! NAL (type 1 or 5) whose `first_mb_in_slice` is 0. An IDR frame can contain
//! several type 5 slices. Keep these slices together and attach parameter sets
//! to the AU they precede.

use std::fs;
use std::io;
use std::iter;
use std::mem;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use tracing::info;

use indra_core::stream::{Codec, Frame, MAX_FRAME_LEN, Stream, StreamHeader};

use crate::source::FrameSource;

// NAL unit types (H.264 §7.4.1).
const NAL_SLICE_NON_IDR: u8 = 1;
const NAL_SLICE_IDR: u8 = 5;
pub(crate) const NAL_SPS: u8 = 7;
pub(crate) const NAL_PPS: u8 = 8;
const NAL_AUD: u8 = 9;

/// An H.264 Annex B file parsed into access units.
struct ParsedStream {
    /// Byte ranges of the access units (start codes included), in order.
    aus: Vec<Range<usize>>,
    /// First SPS NAL (from the NAL header byte, no start code).
    sps: Vec<u8>,
    /// First PPS NAL (from the NAL header byte, no start code).
    pps: Vec<u8>,
}

fn parse_annexb(data: &[u8]) -> ParsedStream {
    let mut splitter = AuSplitter::new();
    let mut offset = find_start_code(data, 0).map_or(0, |(offset, _)| offset);
    let mut aus = Vec::new();
    let mut record = |frame: Bytes| {
        aus.push(offset..offset + frame.len());
        offset += frame.len();
    };
    for chunk in data.chunks(64 * 1024) {
        splitter.feed(chunk).into_iter().for_each(&mut record);
    }
    if let Some(frame) = splitter.finish() {
        record(frame);
    }
    if splitter.overflowed {
        aus.clear();
    }
    let mut sps = Vec::new();
    let mut pps = Vec::new();
    for (_, range) in nal_ranges(data) {
        let nal = &data[range];
        match nal.first().map(|header| header & 0x1f) {
            Some(NAL_SPS) if sps.is_empty() => sps = nal.to_vec(),
            Some(NAL_PPS) if pps.is_empty() => pps = nal.to_vec(),
            _ => {}
        }
        if !sps.is_empty() && !pps.is_empty() {
            break;
        }
    }
    ParsedStream { aus, sps, pps }
}

/// Yields (start-code offset, NAL payload range) pairs for every NAL unit.
/// The payload range starts after the start code and ends at the next start
/// code or EOF, including trailing zero bytes. Allocation-free.
pub(crate) fn nal_ranges(data: &[u8]) -> impl Iterator<Item = (usize, Range<usize>)> + '_ {
    let mut current = find_start_code(data, 0);
    iter::from_fn(move || {
        let (off, sc_len) = current?;
        let next = find_start_code(data, off + sc_len);
        current = next;
        let end = next.map_or(data.len(), |(next_off, _)| next_off);
        Some((off, off + sc_len..end))
    })
}

/// Finds the next Annex B start code (`00 00 01` or `00 00 00 01`) at or
/// after `from`. Returns (offset, start-code length).
fn find_start_code(data: &[u8], from: usize) -> Option<(usize, usize)> {
    let mut i = from;
    while i + 3 <= data.len() {
        if data[i] == 0 && data[i + 1] == 0 {
            if data[i + 2] == 1 {
                return Some((i, 3));
            }
            if i + 4 <= data.len() && data[i + 2] == 0 && data[i + 3] == 1 {
                return Some((i, 4));
            }
        }
        i += 1;
    }
    None
}

/// Reads `first_mb_in_slice` (the first `ue(v)` of the slice header) from a
/// slice NAL. `nal` starts at the NAL header byte. Reads from the EBSP and
/// skips emulation-prevention bytes on the fly; no RBSP copy.
fn first_mb_in_slice(nal: &[u8]) -> Option<u32> {
    EbspBitReader::new(nal.get(1..)?).read_ue()
}

/// A chunk can end in any of these states. Only a picture can emit an AU.
#[derive(Debug, Default)]
enum PendingAu {
    #[default]
    Seeking,
    Prefix(Prefix),
    Picture(Picture),
}

#[derive(Debug)]
struct Prefix {
    scan_from: usize,
}

#[derive(Debug)]
struct Picture {
    scan_from: usize,
    /// Non-slice NALs after a slice may prefix the next access unit.
    tail_start: Option<usize>,
}

impl Prefix {
    fn first_slice(self) -> Picture {
        Picture {
            scan_from: self.scan_from,
            tail_start: None,
        }
    }
}

impl Picture {
    fn emit(self, buf: &mut BytesMut, boundary: usize) -> Bytes {
        buf.split_to(self.tail_start.unwrap_or(boundary)).freeze()
    }
}

impl PendingAu {
    fn scan_from(&self) -> usize {
        match self {
            Self::Seeking => 0,
            Self::Prefix(prefix) => prefix.scan_from,
            Self::Picture(picture) => picture.scan_from,
        }
    }

    /// Rebase the cursor whenever we discard leading junk or emit a picture.
    fn advance(
        self,
        buf: &mut BytesMut,
        offset: usize,
        len: usize,
        nal: Nal,
        emitted: &mut Vec<Bytes>,
    ) -> Self {
        let scan_from = offset + len;
        let prefix = match self {
            Self::Seeking => {
                buf.advance(offset);
                Prefix { scan_from: len }
            }
            Self::Prefix(_) => Prefix { scan_from },
            Self::Picture(picture) if matches!(nal, Nal::Delimiter | Nal::FirstSlice) => {
                let frame = picture.emit(buf, offset);
                let scan_from = scan_from - frame.len();
                emitted.push(frame);
                Prefix { scan_from }
            }
            Self::Picture(mut picture) => {
                picture.scan_from = scan_from;
                if matches!(nal, Nal::Continuation) {
                    picture.tail_start = None;
                } else {
                    picture.tail_start.get_or_insert(offset);
                }
                return Self::Picture(picture);
            }
        };
        match nal {
            Nal::FirstSlice | Nal::Continuation => Self::Picture(prefix.first_slice()),
            Nal::Delimiter | Nal::Other => Self::Prefix(prefix),
        }
    }
}

enum Nal {
    Delimiter,
    FirstSlice,
    Continuation,
    Other,
}

impl Nal {
    /// Wait for the header and, for slices, a complete first_mb_in_slice.
    fn classify(bytes: &[u8]) -> Option<Self> {
        Some(match bytes.first()? & 0x1f {
            NAL_AUD => Self::Delimiter,
            NAL_SLICE_IDR | NAL_SLICE_NON_IDR => match first_mb_in_slice(bytes)? {
                0 => Self::FirstSlice,
                _ => Self::Continuation,
            },
            _ => Self::Other,
        })
    }
}

/// Incremental Annex B AU splitter for live streams (e.g. stdin ingest).
///
/// Feed byte chunks with [`AuSplitter::feed`]. A complete AU is emitted when
/// the next AU's boundary becomes visible, even across chunk boundaries.
#[derive(Debug, Default)]
pub struct AuSplitter {
    /// Unprocessed bytes (current AU in progress + scanning tail).
    buf: BytesMut,
    pending: PendingAu,
    overflowed: bool,
}

impl AuSplitter {
    /// Creates a splitter that waits for the first Annex B start code.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds one chunk of the stream. Returns the AUs it completes (usually
    /// zero or one; large chunks can complete several).
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<Bytes> {
        if self.buf.len().saturating_add(chunk.len()) > MAX_FRAME_LEN as usize {
            tracing::warn!("discarding oversized incomplete Annex B input");
            *self = Self::default();
            self.overflowed = true;
            return Vec::new();
        }
        self.buf.extend_from_slice(chunk);
        let mut emitted = Vec::new();

        while let Some((offset, len)) = find_start_code(&self.buf, self.pending.scan_from()) {
            let Some(nal) = Nal::classify(&self.buf[offset + len..]) else {
                break;
            };
            self.pending =
                mem::take(&mut self.pending).advance(&mut self.buf, offset, len, nal, &mut emitted);
        }
        emitted
    }

    /// Flushes the final AU at end of stream, dropping any trailing prefix.
    pub fn finish(&mut self) -> Option<Bytes> {
        let mut buf = self.buf.split();
        let PendingAu::Picture(picture) = mem::take(&mut self.pending) else {
            return None;
        };
        let end = buf.len();
        let frame = picture.emit(&mut buf, end);
        info!(bytes = frame.len(), "flushing final AU at source EOF");
        Some(frame)
    }
}

/// Bit reader that skips emulation-prevention bytes (`00 00 03` → `00 00`)
/// on the fly, so short fields can be read without an RBSP copy.
struct EbspBitReader<'a> {
    ebsp: &'a [u8],
    byte_pos: usize,
    /// The byte currently being read, and the next unread bit within it.
    current: u8,
    bit_pos: u8,
    /// Consecutive zero bytes consumed, for emulation-prevention detection.
    zeros: u8,
}

impl<'a> EbspBitReader<'a> {
    fn new(ebsp: &'a [u8]) -> Self {
        Self {
            ebsp,
            byte_pos: 0,
            current: 0,
            bit_pos: 0,
            zeros: 0,
        }
    }

    fn read_bit(&mut self) -> Option<u32> {
        if self.bit_pos == 0 {
            // Pull the next RBSP byte, skipping emulation-prevention bytes.
            loop {
                let &b = self.ebsp.get(self.byte_pos)?;
                self.byte_pos += 1;
                if self.zeros >= 2 && b == 3 {
                    self.zeros = 0;
                    continue;
                }
                self.zeros = if b == 0 { self.zeros + 1 } else { 0 };
                self.current = b;
                break;
            }
        }
        let bit = (self.current >> (7 - self.bit_pos)) & 1;
        self.bit_pos = (self.bit_pos + 1) % 8;
        Some(u32::from(bit))
    }

    fn read_bits(&mut self, n: usize) -> Option<u32> {
        let mut value = 0;
        for _ in 0..n {
            value = (value << 1) | self.read_bit()?;
        }
        Some(value)
    }

    fn read_ue(&mut self) -> Option<u32> {
        let mut leading_zeros = 0;
        while self.read_bit()? == 0 {
            leading_zeros += 1;
            if leading_zeros > 31 {
                return None;
            }
        }
        let suffix = self.read_bits(leading_zeros)?;
        Some((1u32 << leading_zeros) - 1 + suffix)
    }

    fn read_se(&mut self) -> Option<i32> {
        let k = i64::from(self.read_ue()?);
        i32::try_from(if k % 2 == 0 { -k / 2 } else { (k + 1) / 2 }).ok()
    }

    /// Consumes the scaling lists in a sequence parameter set.
    fn skip_scaling_lists(&mut self, chroma_format_idc: u32) -> Option<()> {
        let count = if chroma_format_idc == 3 { 12 } else { 8 };
        for index in 0..count {
            if self.read_bit()? == 0 {
                continue;
            }
            let size = if index < 6 { 16 } else { 64 };
            let mut scale = 8i64;
            for _ in 0..size {
                scale = (scale + i64::from(self.read_se()?)).rem_euclid(256);
                // A zero scale ends the encoded deltas for this list.
                if scale == 0 {
                    break;
                }
            }
        }
        Some(())
    }
}

/// Returns `profile_idc` from an SPS NAL. `sps` starts at the NAL header
/// byte.
fn sps_profile_idc(sps: &[u8]) -> Option<u8> {
    if sps.first()? & 0x1f != NAL_SPS {
        return None;
    }
    sps.get(1).copied()
}

/// Logs a warning if the SPS shows a stream that browsers cannot decode via
/// MSE (anything but 8-bit 4:2:0: Baseline/Main/Extended/High). A common
/// cause is x11grab RGB input encoded by x264 as High 4:4:4 (profile 244).
/// Fix: `-pix_fmt yuv420p` on the ffmpeg command line.
pub fn warn_if_browser_incompatible(sps: &[u8]) {
    match sps_profile_idc(sps) {
        Some(66 | 77 | 88 | 100) => {}
        other => tracing::warn!(
            profile_idc = ?other,
            "SPS profile is not 8-bit 4:2:0 — browsers will not decode this \
             stream (ffprobe will). Re-encode with -pix_fmt yuv420p"
        ),
    }
}

/// Parses picture dimensions from an SPS NAL. `sps` starts at the NAL header
/// byte. Returns `(width, height)` in pixels.
pub fn parse_sps_dimensions(sps: &[u8]) -> Option<(u32, u32)> {
    if sps.first()? & 0x1f != NAL_SPS {
        return None;
    }
    let mut r = EbspBitReader::new(&sps[1..]);

    let profile_idc = r.read_bits(8)? as u8;
    r.read_bits(8)?; // constraint flags
    r.read_bits(8)?; // level_idc
    r.read_ue()?; // sps id

    let mut chroma_format_idc = 1u32; // default when not signalled (4:2:0)
    if matches!(
        profile_idc,
        100 | 110 | 122 | 244 | 44 | 83 | 86 | 118 | 128 | 138 | 139 | 134 | 135
    ) {
        chroma_format_idc = r.read_ue()?;
        if chroma_format_idc > 3 {
            return None;
        }
        if chroma_format_idc == 3 {
            r.read_bit()?; // separate_colour_plane_flag
        }
        r.read_ue()?; // bit_depth_luma_minus8
        r.read_ue()?; // bit_depth_chroma_minus8
        r.read_bit()?; // qpprime_y_zero_transform_bypass_flag
        if r.read_bit()? == 1 {
            r.skip_scaling_lists(chroma_format_idc)?;
        }
    }

    r.read_ue()?; // log2_max_frame_num_minus4
    match r.read_ue()? {
        // pic_order_cnt_type
        0 => {
            r.read_ue()?; // log2_max_pic_order_cnt_lsb_minus4
        }
        1 => {
            r.read_bit()?; // delta_pic_order_always_zero_flag
            r.read_se()?; // offset_for_non_ref_pic
            r.read_se()?; // offset_for_top_to_bottom_field
            let n = r.read_ue()?;
            for _ in 0..n {
                r.read_se()?; // offset_for_ref_frame[i]
            }
        }
        _ => {}
    }
    r.read_ue()?; // max_num_ref_frames
    r.read_bit()?; // gaps_in_frame_num_value_allowed_flag

    let width_mbs = r.read_ue()?.checked_add(1)?;
    let height_map_units = r.read_ue()?.checked_add(1)?;
    let frame_mbs_only = r.read_bit()?;
    if frame_mbs_only == 0 {
        r.read_bit()?; // mb_adaptive_frame_field_flag
    }
    r.read_bit()?; // direct_8x8_inference_flag

    let mut crop = [0u32; 4];
    if r.read_bit()? == 1 {
        for c in &mut crop {
            *c = r.read_ue()?;
        }
    }

    // Crop units (H.264 §7.4.2.1.1, 4:2:0 unless signaled otherwise).
    let (sub_width_c, sub_height_c) = match chroma_format_idc {
        0 => (1, 1), // monochrome
        1 => (2, 2), // 4:2:0
        2 => (2, 1), // 4:2:2
        _ => (1, 1), // 4:4:4
    };
    let frame_height_factor = 2 - frame_mbs_only;
    let crop_unit_x = sub_width_c;
    let crop_unit_y = sub_height_c * frame_height_factor;

    let width = width_mbs
        .checked_mul(16)?
        .checked_sub(crop[0].checked_add(crop[1])?.checked_mul(crop_unit_x)?)?;
    let height = height_map_units
        .checked_mul(16)?
        .checked_mul(frame_height_factor)?
        .checked_sub(crop[2].checked_add(crop[3])?.checked_mul(crop_unit_y)?)?;
    Some((width, height))
}

/// Serves an H.264 Annex B file as a live source: one [`Frame`] per access
/// unit, paced at `fps`, looping at EOF.
pub struct AnnexBSource {
    data: Bytes,
    aus: Vec<Range<usize>>,
    sps: Vec<u8>,
    pps: Vec<u8>,
    fps: u32,
    next_au: usize,
    seq: u64,
}

impl AnnexBSource {
    /// Reads and parses `path`. Errors if the file has no access units or
    /// no SPS/PPS (watchers could not configure a decoder).
    pub fn open(path: &Path, fps: u32) -> io::Result<Self> {
        if !(1..=240).contains(&fps) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fps must be between 1 and 240",
            ));
        }
        let data = Bytes::from(fs::read(path)?);
        let parsed = parse_annexb(&data);
        if parsed.aus.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "no access units found",
            ));
        }
        if parsed.sps.is_empty() || parsed.pps.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "no SPS/PPS found",
            ));
        }
        Ok(Self {
            data,
            aus: parsed.aus,
            sps: parsed.sps,
            pps: parsed.pps,
            fps,
            next_au: 0,
            seq: 0,
        })
    }

    /// Codec configuration for the subscription handshake.
    pub fn stream_header(&self) -> StreamHeader {
        StreamHeader {
            codec: Codec::H264,
            sps: self.sps.clone(),
            pps: self.pps.clone(),
            fps: self.fps,
            audio: None,
        }
    }

    /// Returns the number of access units in one pass through the file.
    pub fn au_count(&self) -> usize {
        self.aus.len()
    }
}

impl FrameSource for AnnexBSource {
    fn next_frame(&mut self) -> Frame {
        let range = self.aus[self.next_au].clone();
        self.next_au = (self.next_au + 1) % self.aus.len();
        let seq = self.seq;
        self.seq += 1;
        Frame {
            seq,
            timestamp_ms: seq * 1000 / u64::from(self.fps),
            stream: Stream::Video,
            // Slice of the file buffer: zero-copy per frame.
            payload: self.data.slice(range),
        }
    }

    fn interval(&self) -> Duration {
        Duration::from_secs_f64(1.0 / f64::from(self.fps))
    }
}

#[cfg(test)]
pub(crate) mod fixtures {
    /// Real x264 SPS from a 320x240 High-profile encode. Contains an
    /// emulation-prevention sequence that must be stripped.
    pub(crate) const SPS: &[u8] = &[
        0x67, 0x64, 0x00, 0x0d, 0xac, 0xb2, 0x02, 0x83, 0xf6, 0x02, 0x20, 0x00, 0x00, 0x03, 0x00,
        0x20, 0x00, 0x00, 0x07, 0x91, 0xe2, 0x85, 0x49,
    ];

    pub(crate) const PPS: &[u8] = &[0x68, 0xeb, 0xc3, 0xcb, 0x22, 0xc0];
}

#[cfg(test)]
mod tests {
    use super::fixtures::SPS;
    use super::*;

    fn nal(nal_type: u8, rbsp: &[u8]) -> Vec<u8> {
        let mut v = vec![0x00, 0x00, 0x00, 0x01, nal_type];
        v.extend_from_slice(rbsp);
        v
    }

    fn slice(first_mb: u32, idr: bool) -> Vec<u8> {
        // Encode first_mb_in_slice as ue(v).
        let value = first_mb + 1;
        let bits = 32 - value.leading_zeros();
        let mut bitstr = String::new();
        for _ in 0..bits - 1 {
            bitstr.push('0');
        }
        bitstr.push_str(&format!("{value:b}"));
        // Pad to byte boundary.
        while !bitstr.len().is_multiple_of(8) {
            bitstr.push('0');
        }
        let rbsp: Vec<u8> = (0..bitstr.len() / 8)
            .map(|i| u8::from_str_radix(&bitstr[i * 8..i * 8 + 8], 2).unwrap())
            .collect();
        nal(
            if idr {
                NAL_SLICE_IDR
            } else {
                NAL_SLICE_NON_IDR
            },
            &rbsp,
        )
    }

    #[test]
    fn ue_golomb_parsing() {
        assert_eq!(first_mb_in_slice(&slice(0, false)[4..]), Some(0));
        assert_eq!(first_mb_in_slice(&slice(1, false)[4..]), Some(1));
        assert_eq!(first_mb_in_slice(&slice(100, false)[4..]), Some(100));
        assert_eq!(first_mb_in_slice(&slice(299, false)[4..]), Some(299));
    }

    #[test]
    fn bit_reader_skips_emulation_prevention_bytes() {
        let mut reader = EbspBitReader::new(&[0, 0, 3, 0, 1]);
        for expected in [0, 0, 0, 1] {
            assert_eq!(reader.read_bits(8), Some(expected));
        }
        assert_eq!(reader.read_bit(), None);
    }

    #[test]
    fn zero_scale_ends_the_current_scaling_list() {
        // First list present, delta -8, seven absent lists, then the next SPS field.
        let mut reader = EbspBitReader::new(&[0b1000_0100, 0b0100_0000, 0b0100_0000]);
        assert_eq!(reader.skip_scaling_lists(1), Some(()));
        assert_eq!(reader.read_bit(), Some(1));
    }

    #[test]
    fn file_initialization_uses_first_parameter_sets() {
        let mut stream = nal(NAL_SPS, &[0xaa]);
        stream.extend(nal(NAL_PPS, &[0xbb]));
        stream.extend(slice(0, true));
        stream.extend(nal(NAL_SPS, &[0xcc]));
        stream.extend(nal(NAL_PPS, &[0xdd]));
        stream.extend(slice(0, true));
        let parsed = parse_annexb(&stream);
        assert_eq!(parsed.sps, [NAL_SPS, 0xaa]);
        assert_eq!(parsed.pps, [NAL_PPS, 0xbb]);
    }

    #[test]
    fn splitter_emits_au_only_after_next_boundary() {
        let mut splitter = AuSplitter::new();
        let sps = nal(NAL_SPS, &[0xaa]);
        let pps = nal(NAL_PPS, &[0xbb]);
        let frame1 = slice(0, false);
        let frame2 = slice(0, false);

        // Nothing emitted yet: no following boundary seen.
        assert!(splitter.feed(&sps).is_empty());
        assert!(splitter.feed(&pps).is_empty());
        assert!(splitter.feed(&frame1).is_empty());
        // The next frame's first slice is the boundary: frame 1 completes.
        let emitted = splitter.feed(&frame2);
        assert_eq!(emitted.len(), 1);
        let mut expected = sps;
        expected.extend(&pps);
        expected.extend(&frame1);
        assert_eq!(&emitted[0][..], &expected[..]);
    }

    #[test]
    fn splitter_handles_chunk_split_start_codes() {
        let mut stream = Vec::new();
        stream.extend(nal(NAL_AUD, &[0x10]));
        stream.extend(slice(0, false));
        stream.extend(nal(NAL_AUD, &[0x10]));
        stream.extend(slice(0, true));

        // Feed one byte at a time to test split start codes.
        let mut splitter = AuSplitter::new();
        let mut emitted = Vec::new();
        for byte in &stream {
            emitted.extend(splitter.feed(&[*byte]));
        }
        emitted.extend(splitter.finish());
        assert_eq!(emitted.len(), 2);
        // The two AUs together cover the whole stream.
        assert_eq!([emitted[0].as_ref(), emitted[1].as_ref()].concat(), stream);
    }

    #[test]
    fn splitter_keeps_multi_slice_idr_as_one_au() {
        let mut stream = Vec::new();
        stream.extend(slice(0, true));
        stream.extend(slice(100, true));
        stream.extend(slice(200, true));
        stream.extend(slice(0, false)); // boundary: next frame

        let mut splitter = AuSplitter::new();
        let emitted = splitter.feed(&stream);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].len(), stream.len() - slice(0, false).len());
    }

    #[test]
    fn splitter_flushes_final_au_on_eof() {
        let mut stream = Vec::new();
        stream.extend(nal(NAL_SPS, &[0xaa]));
        stream.extend(nal(NAL_PPS, &[0xbb]));
        stream.extend(slice(0, false));

        let mut splitter = AuSplitter::new();
        assert!(splitter.feed(&stream).is_empty());
        assert_eq!(splitter.finish().unwrap(), stream);
    }

    #[test]
    fn eof_drops_prefixes_and_only_emits_the_picture_once() {
        let mut splitter = AuSplitter::new();
        let prefix = nal(NAL_SPS, &[0xaa]);
        assert!(splitter.feed(&prefix).is_empty());
        assert!(splitter.finish().is_none());

        let picture = slice(0, true);
        assert!(splitter.feed(&picture).is_empty());
        assert!(splitter.feed(&prefix).is_empty());
        assert_eq!(splitter.finish().unwrap(), picture);
        assert!(splitter.finish().is_none());
    }

    #[test]
    fn splitter_skips_garbage_prefix() {
        let mut stream = vec![0xde, 0xad, 0xbe, 0xef];
        stream.extend(slice(0, false));
        stream.extend(slice(0, false));

        let mut splitter = AuSplitter::new();
        let emitted = splitter.feed(&stream);
        assert_eq!(emitted.len(), 1);
        assert_eq!(
            &emitted[0][..],
            &stream[4..stream.len() - slice(0, false).len()]
        );
    }

    #[test]
    fn prefix_before_slices_does_not_shift_trailing_parameter_sets() {
        let first = slice(0, true);
        let mut second = nal(NAL_SPS, &[0xaa]);
        second.extend(nal(NAL_PPS, &[0xbb]));
        second.extend(slice(0, false));
        let input = [&[0xde, 0xad, 0xbe, 0xef][..], &first, &second].concat();
        for split in 0..=input.len() {
            let mut splitter = AuSplitter::new();
            let mut frames = splitter.feed(&input[..split]);
            frames.extend(splitter.feed(&input[split..]));
            frames.extend(splitter.finish());
            assert_eq!(frames.len(), 2, "split at {split}");
            assert_eq!(frames[0], first, "split at {split}");
            assert_eq!(frames[1], second, "split at {split}");
        }
    }

    #[test]
    fn sps_dimensions_from_real_x264_sps() {
        assert_eq!(parse_sps_dimensions(SPS), Some((320, 240)));
    }

    #[test]
    fn au_splitting_with_aud() {
        let mut stream = Vec::new();
        stream.extend(nal(NAL_SPS, &[0xaa]));
        stream.extend(nal(NAL_PPS, &[0xbb]));
        stream.extend(nal(NAL_AUD, &[0x10]));
        stream.extend(slice(0, false));
        stream.extend(slice(100, false));
        stream.extend(nal(NAL_AUD, &[0x10]));
        stream.extend(slice(0, true));

        let parsed = parse_annexb(&stream);
        assert_eq!(parsed.aus.len(), 2);
        // First AU: SPS + PPS + AUD + two slices.
        assert_eq!(
            parsed.aus[0],
            0..stream.len() - nal(NAL_AUD, &[0x10]).len() - slice(0, true).len()
        );
        assert_eq!(parsed.sps[0], NAL_SPS);
        assert_eq!(parsed.pps[0], NAL_PPS);
    }

    #[test]
    fn au_splitting_without_aud_multi_slice_frames() {
        let mut stream = Vec::new();
        stream.extend(nal(NAL_SPS, &[0xaa]));
        stream.extend(nal(NAL_PPS, &[0xbb]));
        stream.extend(slice(0, false)); // frame 1, slice 1
        stream.extend(slice(100, false)); // frame 1, slice 2
        stream.extend(slice(200, false)); // frame 1, slice 3
        stream.extend(slice(0, false)); // frame 2, slice 1
        stream.extend(slice(0, true)); // frame 3 (IDR)

        let parsed = parse_annexb(&stream);
        assert_eq!(parsed.aus.len(), 3);
        // First AU starts at the SPS; SPS/PPS stay attached to frame 1.
        assert_eq!(parsed.aus[0].start, 0);
        let au1_end = parsed.aus[0].end;
        assert_eq!(au1_end, parsed.aus[1].start);
        assert_eq!(parsed.aus[1].end, parsed.aus[2].start);
        assert_eq!(parsed.aus[2].end, stream.len());
    }

    #[test]
    fn multi_slice_idr_frame_stays_one_au() {
        // x264 sliced-threads style: an IDR frame has three type-5 slices
        // (first_mb 0, 100, 200). They must not be split apart.
        let mut stream = Vec::new();
        stream.extend(nal(NAL_SPS, &[0xaa]));
        stream.extend(nal(NAL_PPS, &[0xbb]));
        stream.extend(slice(0, true));
        stream.extend(slice(100, true));
        stream.extend(slice(200, true));
        stream.extend(slice(0, false)); // next frame

        let parsed = parse_annexb(&stream);
        assert_eq!(parsed.aus.len(), 2);
        assert_eq!(parsed.aus[0].end, parsed.aus[1].start);
        assert_eq!(parsed.aus[1].end, stream.len());
    }

    #[test]
    fn sps_pps_between_frames_attach_to_next_au() {
        let mut stream = Vec::new();
        let sps = nal(NAL_SPS, &[0xaa]);
        stream.extend(slice(0, false));
        stream.extend_from_slice(&sps);
        stream.extend(slice(0, false));

        let parsed = parse_annexb(&stream);
        assert_eq!(parsed.aus.len(), 2);
        // AU 1 is only the first slice; the SPS prefixes AU 2.
        assert_eq!(parsed.aus[0].end, parsed.aus[1].start);
        assert_eq!(
            parsed.aus[1].end - parsed.aus[1].start,
            sps.len() + slice(0, false).len()
        );
    }

    #[test]
    fn source_paces_and_loops() {
        let path =
            std::env::temp_dir().join(format!("indra-annexb-test-{}.h264", std::process::id()));
        let mut stream = Vec::new();
        stream.extend(nal(NAL_SPS, &SPS[1..]));
        stream.extend(nal(NAL_PPS, &[0x68, 0xeb]));
        stream.extend(slice(0, true));
        stream.extend(slice(0, false));
        fs::write(&path, &stream).unwrap();

        let mut source = AnnexBSource::open(&path, 30).unwrap();
        fs::remove_file(&path).unwrap();
        assert_eq!(source.au_count(), 2);
        assert_eq!(source.interval(), Duration::from_secs_f64(1.0 / 30.0));
        assert_eq!(source.stream_header().fps, 30);

        let f0 = source.next_frame();
        let f1 = source.next_frame();
        let f2 = source.next_frame(); // loops back to the first AU
        assert_eq!((f0.seq, f1.seq, f2.seq), (0, 1, 2));
        assert_eq!(f0.payload, f2.payload);
        assert_eq!(f0.payload.len(), parse_annexb(&stream).aus[0].len());
    }

    #[test]
    fn truncated_golomb_is_rejected() {
        assert_eq!(EbspBitReader::new(&[0x01]).read_ue(), None);
    }

    #[test]
    fn live_and_file_splitters_agree() {
        let mut stream = slice(0, false);
        stream.extend(nal(NAL_SPS, &[0xaa]));
        stream.extend(slice(0, true));
        let expected = parse_annexb(&stream)
            .aus
            .into_iter()
            .map(|r| &stream[r])
            .collect::<Vec<_>>();
        let mut splitter = AuSplitter::new();
        let mut actual = splitter.feed(&stream);
        actual.extend(splitter.finish());
        assert_eq!(actual, expected);
    }
}
