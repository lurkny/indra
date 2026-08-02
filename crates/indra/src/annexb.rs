//! H.264 Annex B elementary-stream reader: splits a `.h264` file into
//! access units (AUs), extracts SPS/PPS, and serves it as a [`FrameSource`].
//!
//! AU-splitting heuristic: a new AU starts at an access-unit delimiter
//! (NAL type 9) or at a slice NAL (type 1 or 5) whose `first_mb_in_slice`
//! is 0 — the first slice of a frame, IDR or not. (Checking IDR-ness alone
//! is wrong for sliced encodes: an IDR frame's 2nd/3rd slices are also
//! type 5 but belong to the same AU.) Non-VCL NALs (SPS/PPS/SEI/AUD) attach
//! to the AU they precede. This handles both AUD-delimited streams and
//! sliced multi-slice-per-frame encodes (e.g. x264 sliced threads).

use std::{io, ops::Range, path::Path, time::Duration};

use bytes::Bytes;
use indra_core::stream::{Codec, Frame, StreamHeader};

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

/// Parses an Annex B stream into access units and extracts SPS/PPS.
pub fn parse_annexb(data: &[u8]) -> ParsedStream {
    let nals = find_nals(data);

    let mut aus = Vec::new();
    let mut sps = Vec::new();
    let mut pps = Vec::new();

    let mut cur_start: Option<usize> = None;
    let mut tail_start: Option<usize> = None;
    let mut has_slices = false;

    for (sc_off, nal) in &nals {
        let sc_off = *sc_off;
        let Some(&header) = data.get(nal.start) else { continue };
        let nal_type = header & 0x1F;

        if nal_type == NAL_SPS && sps.is_empty() {
            sps = data[nal.clone()].to_vec();
        }
        if nal_type == NAL_PPS && pps.is_empty() {
            pps = data[nal.clone()].to_vec();
        }

        let starts_new = match nal_type {
            NAL_AUD => true,
            NAL_SLICE_IDR | NAL_SLICE_NON_IDR => {
                first_mb_in_slice(&data[nal.clone()]) == Some(0)
            }
            _ => false,
        };

        if nal_type == NAL_AUD || nal_type == NAL_SLICE_IDR || nal_type == NAL_SLICE_NON_IDR {
            if starts_new && has_slices {
                // Trailing non-VCL NALs (e.g. SPS/PPS after the last slice)
                // belong to the next AU, not this one.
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

/// Locates all NAL units: returns (start-code offset, NAL payload range)
/// pairs. The payload range starts after the start code and ends at the
/// next start code (or EOF), including any trailing zero bytes.
pub(crate) fn find_nals(data: &[u8]) -> Vec<(usize, Range<usize>)> {
    let mut starts = Vec::new();
    let mut i = 0;
    while i + 3 <= data.len() {
        if data[i] == 0 && data[i + 1] == 0 {
            if data[i + 2] == 1 {
                starts.push((i, 3));
                i += 3;
                continue;
            }
            if i + 4 <= data.len() && data[i + 2] == 0 && data[i + 3] == 1 {
                starts.push((i, 4));
                i += 4;
                continue;
            }
        }
        i += 1;
    }
    starts
        .iter()
        .enumerate()
        .map(|(idx, &(off, sc_len))| {
            let end = starts.get(idx + 1).map_or(data.len(), |&(next, _)| next);
            (off, off + sc_len..end)
        })
        .collect()
}

/// Reads `first_mb_in_slice` (the first `ue(v)` of the slice header) from a
/// slice NAL. `nal` starts at the NAL header byte.
pub fn first_mb_in_slice(nal: &[u8]) -> Option<u32> {
    let rbsp = ebsp_to_rbsp(&nal[1..]);
    BitReader::new(&rbsp).read_ue()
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

/// Minimal bit reader for Exp-Golomb coded fields.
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
        Some(bit as u32)
    }

    fn read_bits(&mut self, n: usize) -> Option<u32> {
        let mut value = 0;
        for _ in 0..n {
            value = (value << 1) | self.read_bit()?;
        }
        Some(value)
    }

    /// Reads an unsigned Exp-Golomb value `ue(v)`.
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

    /// Reads a signed Exp-Golomb value `se(v)`.
    fn read_se(&mut self) -> Option<i32> {
        let k = self.read_ue()? as i32;
        Some(if k % 2 == 0 { -k / 2 } else { (k + 1) / 2 })
    }
}

/// Whether an access unit contains an IDR slice NAL (i.e. starts a GOP).
pub(crate) fn au_contains_idr(au: &[u8]) -> bool {
    find_nals(au)
        .iter()
        .any(|(_, nal)| au.get(nal.start).is_some_and(|h| h & 0x1F == NAL_SLICE_IDR))
}

/// Parses picture dimensions from an SPS NAL (starting at the NAL header
/// byte). Returns `(width, height)` in pixels.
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
            let count = if chroma_format_idc != 3 { 8 } else { 12 };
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

    // Crop units (H.264 §7.4.2.1.1, 4:2:0 unless signalled otherwise).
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
        }
    }

    /// Number of access units in the file (one loop of the "stream").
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

    /// Real x264 SPS from a 320x240 High-profile encode (contains an
    /// emulation-prevention sequence that must be stripped).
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
        nal(if idr { NAL_SLICE_IDR } else { NAL_SLICE_NON_IDR }, &rbsp)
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
        assert_eq!(parsed.aus[0], 0..stream.len() - nal(NAL_AUD, &[0x10]).len() - slice(0, true).len());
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
        // x264 sliced-threads style: the IDR frame has three type-5 slices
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
        assert_eq!(parsed.aus[1].end - parsed.aus[1].start, sps.len() + slice(0, false).len());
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
