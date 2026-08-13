//! H.264 Annex B elementary-stream reader: splits a `.h264` file into
//! access units (AUs), extracts SPS/PPS, and serves it as a [`FrameSource`].
//!
//! A new AU starts at an access-unit delimiter (NAL type 9) or at a slice
//! NAL (type 1 or 5) whose `first_mb_in_slice` is 0. Checking IDR-ness alone
//! is wrong for sliced encodes: the 2nd/3rd slices of an IDR frame are also
//! type 5 but belong to the same AU. Non-VCL NALs (SPS/PPS/SEI/AUD) attach
//! to the AU they precede. This handles AUD-delimited streams and
//! multi-slice-per-frame encodes (e.g. x264 sliced threads).

use std::{io, ops::Range, path::Path, time::Duration};

use bytes::{Buf, Bytes, BytesMut};
use indra_core::stream::{Codec, Frame, StreamHeader};
use tracing::info;

use crate::source::{FrameSource, now_ms};

// NAL unit types (H.264 §7.4.1).
const NAL_SLICE_NON_IDR: u8 = 1;
const NAL_SLICE_IDR: u8 = 5;
const NAL_SPS: u8 = 7;
const NAL_PPS: u8 = 8;
const NAL_AUD: u8 = 9;

/// An H.264 Annex B file parsed into access units.
pub struct ParsedStream {
    /// Byte ranges of the access units (start codes included), in order.
    pub aus: Vec<Range<usize>>,
    /// First SPS NAL (from the NAL header byte, no start code).
    pub sps: Vec<u8>,
    /// First PPS NAL (from the NAL header byte, no start code).
    pub pps: Vec<u8>,
}

pub fn parse_annexb(data: &[u8]) -> ParsedStream {
    let mut aus = Vec::new();
    let mut sps = Vec::new();
    let mut pps = Vec::new();

    let mut cur_start: Option<usize> = None;
    let mut tail_start: Option<usize> = None;
    let mut has_slices = false;

    for (sc_off, nal) in nal_ranges(data) {
        let Some(&header) = data.get(nal.start) else {
            continue;
        };
        let nal_data = &data[nal];
        let nal_type = header & 0x1F;

        if nal_type == NAL_SPS && sps.is_empty() {
            sps = nal_data.to_vec();
        }
        if nal_type == NAL_PPS && pps.is_empty() {
            pps = nal_data.to_vec();
        }

        let starts_new = match nal_type {
            NAL_AUD => true,
            NAL_SLICE_IDR | NAL_SLICE_NON_IDR => first_mb_in_slice(nal_data) == Some(0),
            _ => false,
        };

        if nal_type == NAL_AUD || nal_type == NAL_SLICE_IDR || nal_type == NAL_SLICE_NON_IDR {
            if starts_new && has_slices {
                // Trailing non-VCL NALs belong to the next AU, not this one.
                let cut = tail_start.unwrap_or(sc_off);
                aus.push(cur_start.unwrap()..cut);
                cur_start = Some(tail_start.unwrap_or(sc_off));
                tail_start = None;
                has_slices = false;
            }
            if cur_start.is_none() {
                cur_start = Some(sc_off);
            }
            if nal_type != NAL_AUD {
                has_slices = true;
            }
        } else {
            // Non-VCL NAL (SPS/PPS/SEI/...): prefix of the surrounding AU.
            if cur_start.is_none() {
                cur_start = Some(sc_off);
            } else if has_slices && tail_start.is_none() {
                tail_start = Some(sc_off);
            }
        }
    }
    if has_slices {
        aus.push(cur_start.unwrap()..tail_start.unwrap_or(data.len()));
    }

    ParsedStream { aus, sps, pps }
}

/// Yields (start-code offset, NAL payload range) pairs for every NAL unit.
/// The payload range starts after the start code and ends at the next start
/// code or EOF, including trailing zero bytes. Allocation-free.
pub(crate) fn nal_ranges(data: &[u8]) -> impl Iterator<Item = (usize, Range<usize>)> + '_ {
    let mut current = find_start_code(data, 0);
    std::iter::from_fn(move || {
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
pub fn first_mb_in_slice(nal: &[u8]) -> Option<u32> {
    EbspBitReader::new(nal.get(1..)?).read_ue()
}

/// Incremental Annex B AU splitter for live streams (e.g. stdin ingest).
///
/// Feed byte chunks with [`AuSplitter::feed`]. A complete AU is emitted when
/// the next AU's boundary start code becomes visible. Boundary rules match
/// [`parse_annexb`]. Start codes split across chunk boundaries are handled.
/// SPS/PPS are captured as they pass by; see
/// [`AuSplitter::take_codec_change`].
#[derive(Debug, Default)]
pub struct AuSplitter {
    /// Unprocessed bytes (current AU in progress + scanning tail).
    buf: BytesMut,
    /// Where the current AU starts; `None` before the first start code.
    au_start: Option<usize>,
    /// Resume position for start-code scanning. Advances only past fully
    /// processed start codes, so codes are never classified twice and split
    /// codes are re-found when complete.
    scan_from: usize,
    /// Start of the last fully processed start code (offset + length).
    last_sc: Option<(usize, usize)>,
    /// Whether the current AU contains a slice (i.e. is a real AU).
    has_slices: bool,
    sps: Option<Vec<u8>>,
    pps: Option<Vec<u8>>,
    codec_changed: bool,
}

impl AuSplitter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds one chunk of the stream. Returns the AUs it completes (usually
    /// zero or one; large chunks can complete several).
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<Bytes> {
        self.buf.extend_from_slice(chunk);
        let mut emitted_ranges = Vec::new();

        while let Some((sc_off, sc_len)) = find_start_code(&self.buf, self.scan_from) {
            // Classification needs at least the NAL header byte; slice NALs
            // need a few more for first_mb_in_slice. Wait for more data.
            let Some(&header) = self.buf.get(sc_off + sc_len) else {
                break;
            };
            let nal_type = header & 0x1F;
            let starts_new = match nal_type {
                NAL_AUD => true,
                NAL_SLICE_IDR | NAL_SLICE_NON_IDR => {
                    match first_mb_in_slice(&self.buf[sc_off + sc_len..]) {
                        Some(first_mb) => first_mb == 0,
                        // Probably truncated; wait for more bytes.
                        None => break,
                    }
                }
                _ => false,
            };

            // The previous NAL is now known to be complete; capture SPS/PPS.
            if let Some((prev_off, prev_len)) = self.last_sc {
                let prev = &self.buf[prev_off + prev_len..sc_off];
                if let Some(&prev_header) = prev.first() {
                    match prev_header & 0x1F {
                        NAL_SPS if self.sps.as_deref() != Some(prev) => {
                            self.sps = Some(prev.to_vec());
                            self.codec_changed = true;
                        }
                        NAL_PPS if self.pps.as_deref() != Some(prev) => {
                            self.pps = Some(prev.to_vec());
                            self.codec_changed = true;
                        }
                        _ => {}
                    }
                }
            }

            match self.au_start {
                None => self.au_start = Some(sc_off),
                Some(au_start) if starts_new && self.has_slices => {
                    emitted_ranges.push(au_start..sc_off);
                    self.au_start = Some(sc_off);
                    self.has_slices = false;
                }
                _ => {}
            }
            if nal_type == NAL_SLICE_IDR || nal_type == NAL_SLICE_NON_IDR {
                self.has_slices = true;
            }
            self.last_sc = Some((sc_off, sc_len));
            self.scan_from = sc_off + sc_len;
        }

        // Materialize the completed AUs (zero-copy slices of the buffer),
        // then drain the processed prefix.
        let mut emitted = Vec::with_capacity(emitted_ranges.len());
        let mut consumed = 0;
        for range in emitted_ranges {
            let au = self.buf.split_to(range.end - consumed).freeze();
            emitted.push(au.slice(range.start - consumed..));
            consumed = range.end;
        }
        self.scan_from -= consumed;
        self.last_sc = self.last_sc.map(|(off, len)| (off - consumed, len));
        self.au_start = self.au_start.map(|start| start - consumed);
        if let Some(au_start) = self.au_start.filter(|s| *s > 0) {
            self.buf.advance(au_start);
            self.scan_from -= au_start;
            self.last_sc = self.last_sc.map(|(off, len)| (off - au_start, len));
            self.au_start = Some(0);
        }
        emitted
    }

    /// Flushes the final AU at end of stream. Call on EOF. Do not use the
    /// splitter afterwards.
    pub fn finish(&mut self) -> Vec<Bytes> {
        let mut emitted = Vec::new();
        if self.has_slices
            && let Some(au_start) = self.au_start
        {
            // Capture a trailing SPS/PPS NAL before flushing.
            if let Some((prev_off, prev_len)) = self.last_sc {
                let prev = &self.buf[prev_off + prev_len..];
                if let Some(&header) = prev.first() {
                    match header & 0x1F {
                        NAL_SPS if self.sps.as_deref() != Some(prev) => {
                            self.sps = Some(prev.to_vec());
                            self.codec_changed = true;
                        }
                        NAL_PPS if self.pps.as_deref() != Some(prev) => {
                            self.pps = Some(prev.to_vec());
                            self.codec_changed = true;
                        }
                        _ => {}
                    }
                }
            }
            let tail = self.buf.split_off(au_start).freeze();
            info!(bytes = tail.len(), "flushing final AU at source EOF");
            emitted.push(tail);
        }
        emitted
    }

    /// Returns the current SPS/PPS once both are known, at most once per
    /// change. A mid-stream change (e.g. a resolution switch) is reported
    /// again. `None` until then.
    pub fn take_codec_change(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        if self.codec_changed
            && let (Some(sps), Some(pps)) = (&self.sps, &self.pps)
        {
            self.codec_changed = false;
            return Some((sps.clone(), pps.clone()));
        }
        None
    }
}

/// Strips emulation-prevention bytes (`00 00 03` → `00 00`).
fn ebsp_to_rbsp(ebsp: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(ebsp.len());
    let mut zeros = 0;
    for &b in ebsp {
        if zeros >= 2 && b == 3 {
            zeros = 0;
            continue;
        }
        zeros = if b == 0 { zeros + 1 } else { 0 };
        out.push(b);
    }
    out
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
        let suffix = self.read_bits(leading_zeros).unwrap_or(0);
        Some((1u32 << leading_zeros) - 1 + suffix)
    }
}

struct BitReader<'a> {
    bytes: &'a [u8],
    bit_pos: usize,
}

impl<'a> BitReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, bit_pos: 0 }
    }

    fn read_bit(&mut self) -> Option<u32> {
        let byte = *self.bytes.get(self.bit_pos / 8)?;
        let bit = (byte >> (7 - (self.bit_pos % 8))) & 1;
        self.bit_pos += 1;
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
        let suffix = self.read_bits(leading_zeros).unwrap_or(0);
        Some((1u32 << leading_zeros) - 1 + suffix)
    }

    fn read_se(&mut self) -> Option<i32> {
        let k = self.read_ue()? as i32;
        Some(if k % 2 == 0 { -k / 2 } else { (k + 1) / 2 })
    }
}

/// Returns `profile_idc` from an SPS NAL. `sps` starts at the NAL header
/// byte.
pub fn sps_profile_idc(sps: &[u8]) -> Option<u8> {
    if sps.first()? & 0x1F != NAL_SPS {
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
    if sps.first()? & 0x1F != NAL_SPS {
        return None;
    }
    let rbsp = ebsp_to_rbsp(&sps[1..]);
    let mut r = BitReader::new(&rbsp);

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
        if chroma_format_idc == 3 {
            r.read_bit()?; // separate_colour_plane_flag
        }
        r.read_ue()?; // bit_depth_luma_minus8
        r.read_ue()?; // bit_depth_chroma_minus8
        r.read_bit()?; // qpprime_y_zero_transform_bypass_flag
        if r.read_bit()? == 1 {
            // seq_scaling_matrix_present_flag: skip the scaling lists.
            let count = if chroma_format_idc == 3 { 12 } else { 8 };
            for i in 0..count {
                if r.read_bit()? == 1 {
                    let size = if i < 6 { 16 } else { 64 };
                    for _ in 0..size {
                        r.read_se()?; // delta_scale
                    }
                }
            }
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

    let width_mbs = r.read_ue()? + 1;
    let height_map_units = r.read_ue()? + 1;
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

    let width = width_mbs * 16 - (crop[0] + crop[1]) * crop_unit_x;
    let height = height_map_units * 16 * frame_height_factor - (crop[2] + crop[3]) * crop_unit_y;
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
        let data = Bytes::from(std::fs::read(path)?);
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

    /// Codec config for the `StreamMeta` broadcast.
    pub fn stream_header(&self) -> StreamHeader {
        StreamHeader {
            codec: Codec::H264,
            sps: self.sps.clone(),
            pps: self.pps.clone(),
            fps: self.fps,
            audio: None,
        }
    }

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
            timestamp_ms: now_ms(),
            stream: indra_core::stream::Stream::Video,
            // Slice of the file buffer: zero-copy per frame.
            payload: self.data.slice(range),
        }
    }

    fn interval(&self) -> Duration {
        Duration::from_secs_f64(1.0 / f64::from(self.fps))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Real x264 SPS from a 320x240 High-profile encode. Contains an
    /// emulation-prevention sequence that must be stripped.
    const X264_SPS: &[u8] = &[
        0x67, 0x64, 0x00, 0x0d, 0xac, 0xb2, 0x02, 0x83, 0xf6, 0x02, 0x20, 0x00, 0x00, 0x03, 0x00,
        0x20, 0x00, 0x00, 0x07, 0x91, 0xe2, 0x85, 0x49,
    ];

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
    fn epb_stripping() {
        assert_eq!(
            ebsp_to_rbsp(&[0x00, 0x00, 0x03, 0x00, 0x01]),
            vec![0x00, 0x00, 0x00, 0x01]
        );
        assert_eq!(ebsp_to_rbsp(&[0x41, 0x9a]), vec![0x41, 0x9a]);
    }

    #[test]
    fn splitter_emits_au_only_after_next_boundary() {
        let mut splitter = AuSplitter::new();
        let sps = nal(NAL_SPS, &[0xAA]);
        let pps = nal(NAL_PPS, &[0xBB]);
        let frame1 = slice(0, false);
        let frame2 = slice(0, false);

        // Nothing emitted yet: no following boundary seen.
        assert!(splitter.feed(&sps).is_empty());
        assert!(splitter.feed(&pps).is_empty());
        assert!(splitter.feed(&frame1).is_empty());
        // The next frame's first slice is the boundary: frame 1 completes.
        let emitted = splitter.feed(&frame2);
        assert_eq!(emitted.len(), 1);
        let mut expected = sps.clone();
        expected.extend(&pps);
        expected.extend(&frame1);
        assert_eq!(&emitted[0][..], &expected[..]);
        // SPS/PPS were captured along the way.
        let (sps, pps) = splitter.take_codec_change().unwrap();
        assert_eq!(sps[0], NAL_SPS);
        assert_eq!(pps[0], NAL_PPS);
        assert!(splitter.take_codec_change().is_none());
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
        stream.extend(nal(NAL_SPS, &[0xAA]));
        stream.extend(nal(NAL_PPS, &[0xBB]));
        stream.extend(slice(0, false));

        let mut splitter = AuSplitter::new();
        assert!(splitter.feed(&stream).is_empty());
        let emitted = splitter.finish();
        assert_eq!(emitted.len(), 1);
        assert_eq!(&emitted[0][..], &stream[..]);
        // Trailing SPS/PPS are captured at finish time too.
        assert!(splitter.take_codec_change().is_some());
    }

    #[test]
    fn splitter_skips_garbage_prefix() {
        let mut stream = vec![0xDE, 0xAD, 0xBE, 0xEF];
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
    fn sps_dimensions_from_real_x264_sps() {
        assert_eq!(parse_sps_dimensions(X264_SPS), Some((320, 240)));
    }

    #[test]
    fn au_splitting_with_aud() {
        let mut stream = Vec::new();
        stream.extend(nal(NAL_SPS, &[0xAA]));
        stream.extend(nal(NAL_PPS, &[0xBB]));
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
        stream.extend(nal(NAL_SPS, &[0xAA]));
        stream.extend(nal(NAL_PPS, &[0xBB]));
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
        stream.extend(nal(NAL_SPS, &[0xAA]));
        stream.extend(nal(NAL_PPS, &[0xBB]));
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
        let sps = nal(NAL_SPS, &[0xAA]);
        stream.extend(slice(0, false));
        stream.extend(sps.clone());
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
        let dir = std::env::temp_dir().join("indra-annexb-test.h264");
        let mut stream = Vec::new();
        stream.extend(nal(NAL_SPS, &X264_SPS[1..]));
        stream.extend(nal(NAL_PPS, &[0x68, 0xeb]));
        stream.extend(slice(0, true));
        stream.extend(slice(0, false));
        std::fs::write(&dir, &stream).unwrap();

        let mut source = AnnexBSource::open(&dir, 30).unwrap();
        assert_eq!(source.au_count(), 2);
        assert_eq!(source.interval(), Duration::from_secs_f64(1.0 / 30.0));
        assert_eq!(source.stream_header().fps, 30);

        let f0 = source.next_frame();
        let f1 = source.next_frame();
        let f2 = source.next_frame(); // loops back to the first AU
        assert_eq!((f0.seq, f1.seq, f2.seq), (0, 1, 2));
        assert_eq!(f0.payload, f2.payload);
        assert_eq!(f0.payload.len(), parse_annexb(&stream).aus[0].len());

        std::fs::remove_file(&dir).ok();
    }
}
