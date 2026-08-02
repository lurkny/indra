//! Minimal fMP4 (ISOBMFF) writer for H.264 live playback, built by hand to
//! stay dependency-free. Produces:
//!
//! - [`init_segment`]: `ftyp` + `moov` (with `mvex` for fragmented playback
//!   and an `avc1`/`avcC` sample entry built from SPS/PPS).
//! - [`media_segment`]: `styp` + `moof` (`mfhd`, `tfhd`, `tfdt`, `trun`) +
//!   `mdat`, one sample per access unit, AVCC (length-prefixed) NALs.
//!
//! Assumes no B-frames (DTS == PTS, e.g. `x264 -bf 0` / zerolatency-style
//! streams), so no composition-time offsets are signalled.

use bytes::Bytes;

use crate::annexb::find_nals;

/// Movie timescale used for `mdhd` and the `tfdt`/`trun` timestamps.
pub const TIMESCALE: u32 = 90000;

const NAL_AUD: u8 = 9;

/// Converts an Annex B access unit to AVCC: strips start codes, prefixes
/// each NAL with a 4-byte big-endian length, and drops access-unit
/// delimiters. Returns the number of bytes appended to `out`.
pub fn annexb_to_avcc(au: &[u8], out: &mut Vec<u8>) -> usize {
    let start = out.len();
    for (_, nal) in find_nals(au) {
        let Some(&header) = au.get(nal.start) else { continue };
        if header & 0x1F == NAL_AUD {
            continue;
        }
        out.extend_from_slice(&(nal.len() as u32).to_be_bytes());
        out.extend_from_slice(&au[nal]);
    }
    out.len() - start
}

/// Builds the fMP4 init segment for an H.264 stream.
pub fn init_segment(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Bytes {
    let mut out = Vec::with_capacity(1024);
    out.extend(ftyp(b"ftyp", b"iso6", &[b"iso6", b"dash", b"mp41"]));
    out.extend(bx(b"moov", &moov(sps, pps, width, height)));
    Bytes::from(out)
}

/// Builds one fMP4 media segment. `samples` are AVCC access units (one per
/// frame); each is given `sample_duration` timescale units, starting at
/// `base_dts`.
pub fn media_segment(
    sequence_number: u32,
    base_dts: u64,
    sample_duration: u32,
    samples: &[Bytes],
) -> Bytes {
    let moof = bx(b"moof", &moof_body(sequence_number, base_dts, sample_duration, samples, 0));
    // data_offset is relative to the start of the enclosing moof and points
    // at the first sample inside mdat (i.e. past the mdat header).
    let data_offset = (moof.len() + 8) as u32;
    let moof = bx(
        b"moof",
        &moof_body(sequence_number, base_dts, sample_duration, samples, data_offset),
    );

    let mut mdat_body = Vec::with_capacity(samples.iter().map(|s| s.len()).sum());
    for sample in samples {
        mdat_body.extend_from_slice(sample);
    }

    let mut out = Vec::with_capacity(moof.len() + mdat_body.len() + 40);
    out.extend(ftyp(b"styp", b"msdh", &[b"msdh", b"msix"]));
    out.extend(moof);
    out.extend(bx(b"mdat", &mdat_body));
    Bytes::from(out)
}

fn moov(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"mvhd", &mvhd()));
    out.extend(bx(b"trak", &trak(sps, pps, width, height)));
    out.extend(bx(b"mvex", &bx(b"trex", &trex())));
    out
}

fn moof_body(
    sequence_number: u32,
    base_dts: u64,
    sample_duration: u32,
    samples: &[Bytes],
    data_offset: u32,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"mfhd", &full(0, 0, &sequence_number.to_be_bytes())));

    let mut traf = Vec::new();
    // tfhd: default-base-is-moof (no base-data-offset, no per-sample defaults).
    let mut tfhd = Vec::new();
    tfhd.extend_from_slice(&1u32.to_be_bytes()); // track_ID
    traf.extend(bx(b"tfhd", &full(0, 0x020000, &tfhd)));
    // tfdt: baseMediaDecodeTime (64-bit).
    traf.extend(bx(b"tfdt", &full(1, 0, &base_dts.to_be_bytes())));
    // trun: data-offset | sample-duration | sample-size.
    let mut trun = Vec::new();
    trun.extend_from_slice(&(samples.len() as u32).to_be_bytes());
    trun.extend_from_slice(&data_offset.to_be_bytes());
    for sample in samples {
        trun.extend_from_slice(&sample_duration.to_be_bytes());
        trun.extend_from_slice(&(sample.len() as u32).to_be_bytes());
    }
    traf.extend(bx(b"trun", &full(0, 0x000301, &trun)));

    out.extend(bx(b"traf", &traf));
    out
}

fn mvhd() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    body.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    body.extend_from_slice(&1000u32.to_be_bytes()); // timescale
    body.extend_from_slice(&0u32.to_be_bytes()); // duration (live: 0)
    body.extend_from_slice(&0x00010000u32.to_be_bytes()); // rate 1.0
    body.extend_from_slice(&0x0100u16.to_be_bytes()); // volume 1.0
    body.extend_from_slice(&[0; 10]); // reserved
    body.extend(matrix());
    body.extend_from_slice(&[0; 24]); // pre_defined
    body.extend_from_slice(&2u32.to_be_bytes()); // next_track_ID
    full(0, 0, &body)
}

fn trak(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"tkhd", &tkhd(width, height)));
    out.extend(bx(b"mdia", &mdia(sps, pps, width, height)));
    out
}

fn tkhd(width: u32, height: u32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    body.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    body.extend_from_slice(&1u32.to_be_bytes()); // track_ID
    body.extend_from_slice(&0u32.to_be_bytes()); // reserved
    body.extend_from_slice(&0u32.to_be_bytes()); // duration
    body.extend_from_slice(&[0; 8]); // reserved
    body.extend_from_slice(&[0; 4]); // layer + alternate_group
    body.extend_from_slice(&[0; 4]); // volume + reserved
    body.extend(matrix());
    body.extend_from_slice(&(width << 16).to_be_bytes());
    body.extend_from_slice(&(height << 16).to_be_bytes());
    full(0, 0x000003, &body) // track_enabled | track_in_movie
}

fn mdia(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();

    let mut mdhd = Vec::new();
    mdhd.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    mdhd.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    mdhd.extend_from_slice(&TIMESCALE.to_be_bytes());
    mdhd.extend_from_slice(&0u32.to_be_bytes()); // duration
    mdhd.extend_from_slice(&0x55c4u16.to_be_bytes()); // language "und"
    mdhd.extend_from_slice(&0u16.to_be_bytes()); // pre_defined
    out.extend(bx(b"mdhd", &full(0, 0, &mdhd)));

    let mut hdlr = Vec::new();
    hdlr.extend_from_slice(&0u32.to_be_bytes()); // pre_defined
    hdlr.extend_from_slice(b"vide");
    hdlr.extend_from_slice(&[0; 12]); // reserved
    hdlr.extend_from_slice(b"VideoHandler\0");
    out.extend(bx(b"hdlr", &full(0, 0, &hdlr)));

    out.extend(bx(b"minf", &minf(sps, pps, width, height)));
    out
}

fn minf(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();

    let mut vmhd = Vec::new();
    vmhd.extend_from_slice(&[0; 8]); // graphicsmode + opcolor
    out.extend(bx(b"vmhd", &full(0, 1, &vmhd)));

    let url = bx(b"url ", &full(0, 1, &[])); // self-contained
    let mut dref = Vec::new();
    dref.extend_from_slice(&1u32.to_be_bytes()); // entry_count
    dref.extend(url);
    out.extend(bx(b"dinf", &bx(b"dref", &full(0, 0, &dref))));

    out.extend(bx(b"stbl", &stbl(sps, pps, width, height)));
    out
}

fn stbl(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();

    let mut stsd = Vec::new();
    stsd.extend_from_slice(&1u32.to_be_bytes()); // entry_count
    stsd.extend(bx(b"avc1", &avc1(sps, pps, width, height)));
    out.extend(bx(b"stsd", &full(0, 0, &stsd)));

    out.extend(bx(b"stts", &full(0, 0, &0u32.to_be_bytes())));
    out.extend(bx(b"stsc", &full(0, 0, &0u32.to_be_bytes())));
    let mut stsz = Vec::new();
    stsz.extend_from_slice(&0u32.to_be_bytes()); // sample_size
    stsz.extend_from_slice(&0u32.to_be_bytes()); // sample_count
    out.extend(bx(b"stsz", &full(0, 0, &stsz)));
    out.extend(bx(b"stco", &full(0, 0, &0u32.to_be_bytes())));
    out
}

fn avc1(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&[0; 6]); // reserved
    out.extend_from_slice(&1u16.to_be_bytes()); // data_reference_index
    out.extend_from_slice(&[0; 16]); // pre_defined + reserved
    out.extend_from_slice(&(width as u16).to_be_bytes());
    out.extend_from_slice(&(height as u16).to_be_bytes());
    out.extend_from_slice(&0x00480000u32.to_be_bytes()); // horizresolution 72dpi
    out.extend_from_slice(&0x00480000u32.to_be_bytes()); // vertresolution 72dpi
    out.extend_from_slice(&[0; 4]); // reserved
    out.extend_from_slice(&1u16.to_be_bytes()); // frame_count
    out.extend_from_slice(&[0; 32]); // compressorname
    out.extend_from_slice(&0x0018u16.to_be_bytes()); // depth 24
    out.extend_from_slice(&(-1i16).to_be_bytes()); // pre_defined
    out.extend(bx(b"avcC", &avcc(sps, pps)));
    out
}

/// AVCDecoderConfigurationRecord (ISO/IEC 14496-15 §5.2.4.1), 4-byte NAL
/// length mode matching [`annexb_to_avcc`].
fn avcc(sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(1); // configurationVersion
    out.extend_from_slice(&sps[1..4]); // profile, compatibility, level
    out.push(0xFC | 3); // lengthSizeMinusOne = 3 (4-byte lengths)
    out.push(0xE0 | 1); // numOfSequenceParameterSets = 1
    out.extend_from_slice(&(sps.len() as u16).to_be_bytes());
    out.extend_from_slice(sps);
    out.push(1); // numOfPictureParameterSets
    out.extend_from_slice(&(pps.len() as u16).to_be_bytes());
    out.extend_from_slice(pps);
    out
}

fn trex() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&1u32.to_be_bytes()); // track_ID
    body.extend_from_slice(&1u32.to_be_bytes()); // default_sample_description_index
    body.extend_from_slice(&0u32.to_be_bytes()); // default_sample_duration
    body.extend_from_slice(&0u32.to_be_bytes()); // default_sample_size
    body.extend_from_slice(&0u32.to_be_bytes()); // default_sample_flags
    full(0, 0, &body)
}

fn matrix() -> Vec<u8> {
    let mut m = Vec::with_capacity(36);
    for value in [0x00010000u32, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000] {
        m.extend_from_slice(&value.to_be_bytes());
    }
    m
}

/// Box header + body: `size u32 | name | body`.
fn bx(name: &[u8; 4], body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + body.len());
    out.extend_from_slice(&((body.len() + 8) as u32).to_be_bytes());
    out.extend_from_slice(name);
    out.extend_from_slice(body);
    out
}

/// FullBox header (version + 24-bit flags) + body content.
fn full(version: u8, flags: u32, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + body.len());
    out.push(version);
    out.extend_from_slice(&flags.to_be_bytes()[1..]);
    out.extend_from_slice(body);
    out
}

fn ftyp(name: &[u8; 4], major: &[u8; 4], compatible: &[&[u8; 4]]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(major);
    body.extend_from_slice(&1u32.to_be_bytes()); // minor_version
    for brand in compatible {
        body.extend_from_slice(*brand);
    }
    bx(name, &body)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPS: &[u8] = &[
        0x67, 0x64, 0x00, 0x0d, 0xac, 0xb2, 0x02, 0x83, 0xf6, 0x02, 0x20, 0x00, 0x00, 0x03, 0x00,
        0x20, 0x00, 0x00, 0x07, 0x91, 0xe2, 0x85, 0x49,
    ];
    const PPS: &[u8] = &[0x68, 0xeb, 0xc3, 0xcb, 0x22, 0xc0];

    /// Walks top-level boxes, returning (name, body-range) pairs.
    fn top_level_boxes(data: &[u8]) -> Vec<([u8; 4], std::ops::Range<usize>)> {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos + 8 <= data.len() {
            let size = u32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
            assert!(size >= 8 && pos + size <= data.len(), "bad box at {pos}");
            let name: [u8; 4] = data[pos + 4..pos + 8].try_into().unwrap();
            out.push((name, pos + 8..pos + size));
            pos += size;
        }
        assert_eq!(pos, data.len(), "trailing bytes after boxes");
        out
    }

    fn find_box<'a>(data: &'a [u8], name: &[u8; 4]) -> Option<&'a [u8]> {
        top_level_boxes(data)
            .into_iter()
            .find(|(n, _)| *n == *name)
            .map(|(_, r)| &data[r])
    }

    #[test]
    fn avcc_conversion_strips_start_codes_and_aud() {
        let mut au = Vec::new();
        au.extend([0, 0, 0, 1, 0x09, 0x10]); // AUD (dropped)
        au.extend([0, 0, 0, 1, 0x65, 0xAA, 0xBB]); // IDR slice
        au.extend([0, 0, 1, 0x41, 0xCC]); // non-IDR slice, 3-byte start code
        let mut out = Vec::new();
        let len = annexb_to_avcc(&au, &mut out);
        // 4+3 for the IDR, 4+2 for the slice; AUD dropped.
        assert_eq!(len, 4 + 3 + 4 + 2);
        assert_eq!(
            out,
            vec![0, 0, 0, 3, 0x65, 0xAA, 0xBB, 0, 0, 0, 2, 0x41, 0xCC]
        );
    }

    #[test]
    fn init_segment_structure() {
        let init = init_segment(SPS, PPS, 320, 240);
        let names: Vec<[u8; 4]> = top_level_boxes(&init).iter().map(|b| b.0).collect();
        assert_eq!(names, [*b"ftyp", *b"moov"]);

        // Walk into moov/trak/mdia/minf/stbl/stsd to find the avcC.
        let moov = find_box(&init, b"moov").unwrap();
        let trak = find_box(moov, b"trak").unwrap();
        let mdia = find_box(trak, b"mdia").unwrap();
        let minf = find_box(mdia, b"minf").unwrap();
        let stbl = find_box(minf, b"stbl").unwrap();
        let stsd = find_box(stbl, b"stsd").unwrap();
        // stsd body: fullbox header (4) + entry_count (4), then the avc1 box.
        let avc1 = find_box(&stsd[8..], b"avc1").unwrap();
        // avc1 sample entry is 78 bytes of fixed fields, then avcC.
        let avcc = find_box(&avc1[78..], b"avcC").unwrap();

        assert_eq!(avcc[0], 1); // configurationVersion
        assert_eq!(&avcc[1..4], &SPS[1..4]); // profile/compat/level from SPS
        assert_eq!(avcc[4] & 3, 3); // 4-byte NAL lengths
        assert_eq!(avcc[5] & 0x1F, 1); // one SPS
        let sps_len = u16::from_be_bytes(avcc[6..8].try_into().unwrap()) as usize;
        assert_eq!(&avcc[8..8 + sps_len], SPS);
        let pps_off = 8 + sps_len;
        assert_eq!(avcc[pps_off], 1); // one PPS
        let pps_len =
            u16::from_be_bytes(avcc[pps_off + 1..pps_off + 3].try_into().unwrap()) as usize;
        assert_eq!(&avcc[pps_off + 3..pps_off + 3 + pps_len], PPS);

        // Dimensions land in the avc1 entry (offsets 24..28 within the entry).
        let w = u16::from_be_bytes(avc1[24..26].try_into().unwrap());
        let h = u16::from_be_bytes(avc1[26..28].try_into().unwrap());
        assert_eq!((w, h), (320, 240));
    }

    #[test]
    fn media_segment_structure() {
        let samples = vec![
            Bytes::from(vec![0, 0, 0, 3, 0x65, 0xAA, 0xBB]),
            Bytes::from(vec![0, 0, 0, 2, 0x41, 0xCC]),
        ];
        let seg = media_segment(7, 123_456, 3000, &samples);

        let names: Vec<[u8; 4]> = top_level_boxes(&seg).iter().map(|b| b.0).collect();
        assert_eq!(names, [*b"styp", *b"moof", *b"mdat"]);

        let moof = find_box(&seg, b"moof").unwrap();
        let mfhd = find_box(moof, b"mfhd").unwrap();
        assert_eq!(
            u32::from_be_bytes(mfhd[4..8].try_into().unwrap()),
            7 // sequence_number
        );
        let traf = find_box(moof, b"traf").unwrap();
        let tfdt = find_box(traf, b"tfdt").unwrap();
        assert_eq!(
            u64::from_be_bytes(tfdt[4..12].try_into().unwrap()),
            123_456 // baseMediaDecodeTime
        );
        let trun = find_box(traf, b"trun").unwrap();
        let flags = u32::from_be_bytes(trun[0..4].try_into().unwrap()) & 0xFFFFFF;
        assert_eq!(flags, 0x000301);
        let sample_count = u32::from_be_bytes(trun[4..8].try_into().unwrap()) as usize;
        assert_eq!(sample_count, 2);
        let data_offset = u32::from_be_bytes(trun[8..12].try_into().unwrap()) as usize;
        // data_offset is relative to the start of moof and must land exactly
        // on the first sample (moof box + mdat header).
        assert_eq!(data_offset, moof.len() + 8 + 8);
        let mut total = 0;
        for (i, sample) in samples.iter().enumerate() {
            let base = 12 + i * 8;
            let duration = u32::from_be_bytes(trun[base..base + 4].try_into().unwrap());
            let size = u32::from_be_bytes(trun[base + 4..base + 8].try_into().unwrap()) as usize;
            assert_eq!(duration, 3000);
            assert_eq!(size, sample.len());
            total += size;
        }
        let mdat = find_box(&seg, b"mdat").unwrap();
        assert_eq!(mdat.len(), total);
        assert_eq!(&mdat[..samples[0].len()], &samples[0][..]);
    }
}
