//! Minimal fMP4 (ISOBMFF) writer for H.264+AAC live playback, written by
//! hand to stay dependency-free.
//!
//! - [`init_segment`]: `ftyp` + `moov` (`mvex` for fragmented playback, an
//!   `avc1`/`avcC` video trak, and an `mp4a`/`esds` audio trak if audio
//!   config exists).
//! - [`media_segment`]: `styp` + `moof` (`mfhd` + one `traf` per track) +
//!   `mdat`. mdat layout: audio samples first, then video samples. Each
//!   traf's `data_offset` points at its track's first sample.
//!
//! Assumes no B-frames (DTS == PTS, e.g. `x264 -bf 0`), so no
//! composition-time offsets.

use bytes::Bytes;

use crate::annexb::nal_ranges;

/// Video timescale. Audio uses its sample rate, with 1024 ticks per AAC frame.
pub const TIMESCALE: u32 = 90000;

pub const VIDEO_TRACK_ID: u32 = 1;
pub const AUDIO_TRACK_ID: u32 = 2;

const NAL_AUD: u8 = 9;
const NAL_SLICE_IDR: u8 = 5;

#[derive(Debug, Clone, Copy)]
pub struct AudioTrackInfo<'a> {
    /// AAC `AudioSpecificConfig`; goes into the esds `DecoderSpecificInfo`.
    pub asc: &'a [u8],
    pub sample_rate: u32,
    pub channels: u8,
}

#[derive(Debug)]
pub struct TrackSamples<'a> {
    /// 1 = video, 2 = audio.
    pub track_id: u32,
    /// DTS of the first sample in its track timescale.
    pub base_dts: u64,
    /// (duration in track timescale units, payload) per sample.
    pub samples: &'a [(u32, Bytes)],
}

/// Converts an Annex B AU to AVCC: strips start codes, prefixes each NAL
/// with a 4-byte big-endian length, and drops AUDs. Returns the bytes
/// appended to `out` and whether the AU contains an IDR slice, both from
/// a single scan.
pub fn annexb_to_avcc(au: &[u8], out: &mut Vec<u8>) -> (usize, bool) {
    let start = out.len();
    let mut is_idr = false;
    for (_, nal) in nal_ranges(au) {
        let Some(&header) = au.get(nal.start) else {
            continue;
        };
        match header & 0x1F {
            NAL_AUD => continue,
            NAL_SLICE_IDR => is_idr = true,
            _ => {}
        }
        out.extend_from_slice(&(nal.len() as u32).to_be_bytes());
        out.extend_from_slice(&au[nal]);
    }
    (out.len() - start, is_idr)
}

pub fn init_segment(
    sps: &[u8],
    pps: &[u8],
    width: u32,
    height: u32,
    audio: Option<AudioTrackInfo>,
) -> anyhow::Result<Bytes> {
    anyhow::ensure!(
        (4..=65535).contains(&sps.len()) && !pps.is_empty() && pps.len() <= 65535,
        "invalid AVC parameter sets"
    );
    anyhow::ensure!(
        width > 0 && height > 0 && width <= u16::MAX.into() && height <= u16::MAX.into(),
        "invalid video dimensions"
    );
    if let Some(audio) = audio {
        anyhow::ensure!(
            (1..=65535).contains(&audio.sample_rate),
            "unsupported audio sample rate"
        );
    }
    let mut out = Vec::with_capacity(1024);
    out.extend(ftyp(b"ftyp", b"iso6", &[b"iso6", b"dash", b"mp41"]));
    out.extend(bx(b"moov", &moov(sps, pps, width, height, audio)));
    Ok(Bytes::from(out))
}

pub fn media_segment(
    sequence_number: u32,
    video: TrackSamples,
    audio: Option<TrackSamples>,
) -> Bytes {
    let audio_len: usize = audio
        .as_ref()
        .map_or(0, |a| a.samples.iter().map(|(_, s)| s.len()).sum());

    let build_moof = |video_offset: u32, audio_offset: u32| {
        let mut body = Vec::new();
        body.extend(bx(b"mfhd", &full(0, 0, &sequence_number.to_be_bytes())));
        if let Some(audio) = &audio {
            body.extend(bx(b"traf", &traf(audio, audio_offset)));
        }
        body.extend(bx(b"traf", &traf(&video, video_offset)));
        bx(b"moof", &body)
    };

    // data_offset is relative to the start of the enclosing moof. mdat
    // layout: audio samples first, then video samples.
    let placeholder = build_moof(0, 0);
    let audio_offset = (placeholder.len() + 8) as u32;
    let video_offset = audio_offset + audio_len as u32;
    let moof = build_moof(video_offset, audio_offset);

    let mdat_len = audio_len
        + video
            .samples
            .iter()
            .map(|(_, sample)| sample.len())
            .sum::<usize>();
    let mut out = Vec::with_capacity(moof.len() + mdat_len + 40);
    out.extend(ftyp(b"styp", b"msdh", &[b"msdh", b"msix"]));
    out.extend(moof);
    out.extend_from_slice(
        &u32::try_from(mdat_len + 8)
            .expect("bounded media segment")
            .to_be_bytes(),
    );
    out.extend_from_slice(b"mdat");
    if let Some(audio) = audio {
        for (_, sample) in audio.samples {
            out.extend_from_slice(sample);
        }
    }
    for (_, sample) in video.samples {
        out.extend_from_slice(sample);
    }
    Bytes::from(out)
}

/// tfhd + tfdt + trun for one track.
fn traf(track: &TrackSamples, data_offset: u32) -> Vec<u8> {
    let mut out = Vec::new();
    // tfhd: default-base-is-moof (no base-data-offset, no per-sample defaults).
    out.extend(bx(
        b"tfhd",
        &full(0, 0x020000, &track.track_id.to_be_bytes()),
    ));
    // tfdt: baseMediaDecodeTime (64-bit).
    out.extend(bx(b"tfdt", &full(1, 0, &track.base_dts.to_be_bytes())));
    // trun: data-offset | sample-duration | sample-size.
    let mut trun = Vec::new();
    trun.extend_from_slice(&(track.samples.len() as u32).to_be_bytes());
    trun.extend_from_slice(&data_offset.to_be_bytes());
    for (duration, sample) in track.samples {
        trun.extend_from_slice(&duration.to_be_bytes());
        trun.extend_from_slice(&(sample.len() as u32).to_be_bytes());
    }
    out.extend(bx(b"trun", &full(0, 0x000301, &trun)));
    out
}

fn moov(sps: &[u8], pps: &[u8], width: u32, height: u32, audio: Option<AudioTrackInfo>) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"mvhd", &mvhd()));
    out.extend(bx(b"trak", &video_trak(sps, pps, width, height)));
    if let Some(audio) = audio {
        out.extend(bx(b"trak", &audio_trak(audio)));
    }
    let mut mvex = Vec::new();
    mvex.extend(bx(b"trex", &trex(VIDEO_TRACK_ID)));
    if audio.is_some() {
        mvex.extend(bx(b"trex", &trex(AUDIO_TRACK_ID)));
    }
    out.extend(bx(b"mvex", &mvex));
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
    body.extend_from_slice(&3u32.to_be_bytes()); // next_track_ID
    full(0, 0, &body)
}

fn video_trak(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"tkhd", &tkhd(VIDEO_TRACK_ID, width, height, 0)));
    out.extend(bx(b"mdia", &video_mdia(sps, pps, width, height)));
    out
}

fn audio_trak(info: AudioTrackInfo) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"tkhd", &tkhd(AUDIO_TRACK_ID, 0, 0, 0x0100)));
    out.extend(bx(b"mdia", &audio_mdia(info)));
    out
}

fn tkhd(track_id: u32, width: u32, height: u32, volume: u16) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    body.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    body.extend_from_slice(&track_id.to_be_bytes());
    body.extend_from_slice(&0u32.to_be_bytes()); // reserved
    body.extend_from_slice(&0u32.to_be_bytes()); // duration
    body.extend_from_slice(&[0; 8]); // reserved
    body.extend_from_slice(&[0; 4]); // layer + alternate_group
    body.extend_from_slice(&volume.to_be_bytes());
    body.extend_from_slice(&[0; 2]); // reserved
    body.extend(matrix());
    body.extend_from_slice(&(width << 16).to_be_bytes());
    body.extend_from_slice(&(height << 16).to_be_bytes());
    full(0, 0x000003, &body) // track_enabled | track_in_movie
}

fn mdhd(timescale: u32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    body.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    body.extend_from_slice(&timescale.to_be_bytes());
    body.extend_from_slice(&0u32.to_be_bytes()); // duration
    body.extend_from_slice(&0x55c4u16.to_be_bytes()); // language "und"
    body.extend_from_slice(&0u16.to_be_bytes()); // pre_defined
    full(0, 0, &body)
}

fn hdlr(kind: &[u8; 4], name: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0u32.to_be_bytes()); // pre_defined
    body.extend_from_slice(kind);
    body.extend_from_slice(&[0; 12]); // reserved
    body.extend_from_slice(name);
    full(0, 0, &body)
}

fn dinf() -> Vec<u8> {
    let url = bx(b"url ", &full(0, 1, &[])); // self-contained
    let mut dref = Vec::new();
    dref.extend_from_slice(&1u32.to_be_bytes()); // entry_count
    dref.extend(url);
    bx(b"dinf", &bx(b"dref", &full(0, 0, &dref)))
}

fn empty_stbl_tail(out: &mut Vec<u8>) {
    out.extend(bx(b"stts", &full(0, 0, &0u32.to_be_bytes())));
    out.extend(bx(b"stsc", &full(0, 0, &0u32.to_be_bytes())));
    let mut stsz = Vec::new();
    stsz.extend_from_slice(&0u32.to_be_bytes()); // sample_size
    stsz.extend_from_slice(&0u32.to_be_bytes()); // sample_count
    out.extend(bx(b"stsz", &full(0, 0, &stsz)));
    out.extend(bx(b"stco", &full(0, 0, &0u32.to_be_bytes())));
}

fn video_mdia(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"mdhd", &mdhd(TIMESCALE)));
    out.extend(bx(b"hdlr", &hdlr(b"vide", b"VideoHandler\0")));

    let mut minf = Vec::new();
    let mut vmhd = Vec::new();
    vmhd.extend_from_slice(&[0; 8]); // graphicsmode + opcolor
    minf.extend(bx(b"vmhd", &full(0, 1, &vmhd)));
    minf.extend(dinf());

    let mut stbl = Vec::new();
    let mut stsd = Vec::new();
    stsd.extend_from_slice(&1u32.to_be_bytes()); // entry_count
    stsd.extend(bx(b"avc1", &avc1(sps, pps, width, height)));
    stbl.extend(bx(b"stsd", &full(0, 0, &stsd)));
    empty_stbl_tail(&mut stbl);
    minf.extend(bx(b"stbl", &stbl));

    out.extend(bx(b"minf", &minf));
    out
}

fn audio_mdia(info: AudioTrackInfo) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(bx(b"mdhd", &mdhd(info.sample_rate)));
    out.extend(bx(b"hdlr", &hdlr(b"soun", b"SoundHandler\0")));

    let mut minf = Vec::new();
    let mut smhd = Vec::new();
    smhd.extend_from_slice(&[0; 4]); // balance + reserved
    minf.extend(bx(b"smhd", &full(0, 0, &smhd)));
    minf.extend(dinf());

    let mut stbl = Vec::new();
    let mut stsd = Vec::new();
    stsd.extend_from_slice(&1u32.to_be_bytes()); // entry_count
    stsd.extend(bx(b"mp4a", &mp4a(info)));
    stbl.extend(bx(b"stsd", &full(0, 0, &stsd)));
    empty_stbl_tail(&mut stbl);
    minf.extend(bx(b"stbl", &stbl));

    out.extend(bx(b"minf", &minf));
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

/// `AVCDecoderConfigurationRecord` (ISO/IEC 14496-15 §5.2.4.1), 4-byte NAL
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

/// mp4a sample entry (ISO/IEC 14496-14) with an esds carrying the
/// `AudioSpecificConfig`.
fn mp4a(info: AudioTrackInfo) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&[0; 6]); // reserved
    out.extend_from_slice(&1u16.to_be_bytes()); // data_reference_index
    out.extend_from_slice(&[0; 8]); // version + revision + vendor
    out.extend_from_slice(&u16::from(info.channels).to_be_bytes());
    out.extend_from_slice(&16u16.to_be_bytes()); // samplesize
    out.extend_from_slice(&[0; 4]); // pre_defined + reserved
    out.extend_from_slice(&(info.sample_rate << 16).to_be_bytes()); // 16.16 fixed
    out.extend(bx(b"esds", &esds(info.asc)));
    out
}

/// `ESDescriptor` for MPEG-4 AAC carrying the `AudioSpecificConfig`.
fn esds(asc: &[u8]) -> Vec<u8> {
    let dec_specific = descriptor(0x05, asc);
    let mut dec_config_body = vec![
        0x40, // objectTypeIndication: MPEG-4 AAC
        0x15, // streamType: audio (0x05 << 2), reserved bit set
        0, 0, 0, // bufferSizeDB
    ];
    dec_config_body.extend_from_slice(&0u32.to_be_bytes()); // maxBitrate
    dec_config_body.extend_from_slice(&0u32.to_be_bytes()); // avgBitrate
    dec_config_body.extend(dec_specific);
    let dec_config = descriptor(0x04, &dec_config_body);
    let sl_config = descriptor(0x06, &[0x02]);

    let mut es_body = vec![0, 2, 0]; // ES_ID = 2, flags = 0
    es_body.extend(dec_config);
    es_body.extend(sl_config);
    let es = descriptor(0x03, &es_body);
    full(0, 0, &es)
}

/// MPEG-4 descriptor: tag + length (short form, or 4-byte extended form)
/// + body.
fn descriptor(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    if body.len() < 0x80 {
        out.push(body.len() as u8);
    } else {
        out.extend_from_slice(&[
            0x83,
            (body.len() >> 16) as u8,
            (body.len() >> 8) as u8,
            body.len() as u8,
        ]);
    }
    out.extend_from_slice(body);
    out
}

fn trex(track_id: u32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&track_id.to_be_bytes());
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

/// `FullBox` header (version + 24-bit flags) + body content.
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
    const ASC: &[u8] = &[0x11, 0x90]; // AAC LC, 48 kHz, stereo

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

    fn trak_by_id(moov: &[u8], track_id: u32) -> Option<&[u8]> {
        for (name, range) in top_level_boxes(moov) {
            if &name != b"trak" {
                continue;
            }
            let trak = &moov[range];
            if let Some(tkhd) = find_box(trak, b"tkhd")
                && u32::from_be_bytes(tkhd[12..16].try_into().unwrap()) == track_id
            {
                return Some(trak);
            }
        }
        None
    }

    #[test]
    fn avcc_conversion_strips_start_codes_and_aud() {
        let mut au = Vec::new();
        au.extend([0, 0, 0, 1, 0x09, 0x10]); // AUD (dropped)
        au.extend([0, 0, 0, 1, 0x65, 0xAA, 0xBB]); // IDR slice
        au.extend([0, 0, 1, 0x41, 0xCC]); // non-IDR slice, 3-byte start code
        let mut out = Vec::new();
        let (len, is_idr) = annexb_to_avcc(&au, &mut out);
        // 4+3 for the IDR, 4+2 for the slice; AUD dropped.
        assert_eq!(len, 4 + 3 + 4 + 2);
        assert!(is_idr);
        assert_eq!(
            out,
            vec![0, 0, 0, 3, 0x65, 0xAA, 0xBB, 0, 0, 0, 2, 0x41, 0xCC]
        );
    }

    #[test]
    fn init_segment_video_only_structure() {
        let init = init_segment(SPS, PPS, 320, 240, None).unwrap();
        let names: Vec<[u8; 4]> = top_level_boxes(&init).iter().map(|b| b.0).collect();
        assert_eq!(names, [*b"ftyp", *b"moov"]);

        // Walk into moov/trak/mdia/minf/stbl/stsd to find the avcC.
        let moov = find_box(&init, b"moov").unwrap();
        let trak = trak_by_id(moov, VIDEO_TRACK_ID).unwrap();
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

        // Video-only: exactly one trak, one trex.
        assert!(trak_by_id(moov, AUDIO_TRACK_ID).is_none());
        let mvex = find_box(moov, b"mvex").unwrap();
        assert_eq!(top_level_boxes(mvex).len(), 1);
    }

    #[test]
    fn init_segment_with_audio_has_mp4a_and_esds() {
        let init = init_segment(
            SPS,
            PPS,
            320,
            240,
            Some(AudioTrackInfo {
                asc: ASC,
                sample_rate: 48000,
                channels: 2,
            }),
        )
        .unwrap();
        let moov = find_box(&init, b"moov").unwrap();
        let trak = trak_by_id(moov, AUDIO_TRACK_ID).unwrap();
        let mdia = find_box(trak, b"mdia").unwrap();
        // Audio uses its native sample rate, avoiding per-frame rounding.
        let mdhd = find_box(mdia, b"mdhd").unwrap();
        assert_eq!(u32::from_be_bytes(mdhd[12..16].try_into().unwrap()), 48_000);
        let minf = find_box(mdia, b"minf").unwrap();
        assert!(find_box(minf, b"smhd").is_some());
        let stbl = find_box(minf, b"stbl").unwrap();
        let stsd = find_box(stbl, b"stsd").unwrap();
        let mp4a = find_box(&stsd[8..], b"mp4a").unwrap();
        // channelcount / samplesize / samplerate in the mp4a entry.
        assert_eq!(u16::from_be_bytes(mp4a[16..18].try_into().unwrap()), 2);
        assert_eq!(u16::from_be_bytes(mp4a[18..20].try_into().unwrap()), 16);
        assert_eq!(
            u32::from_be_bytes(mp4a[24..28].try_into().unwrap()),
            48000 << 16
        );
        // esds with the AudioSpecificConfig inside.
        let esds = find_box(&mp4a[28..], b"esds").unwrap();
        let pos = esds.windows(ASC.len()).position(|w| w == ASC);
        assert!(pos.is_some(), "ASC not found in esds");

        // mvex has a trex per track.
        let mvex = find_box(moov, b"mvex").unwrap();
        assert_eq!(top_level_boxes(mvex).len(), 2);
    }

    #[test]
    fn media_segment_two_trafs() {
        let video_samples = vec![
            (3000u32, Bytes::from(vec![0, 0, 0, 3, 0x65, 0xAA, 0xBB])),
            (3000u32, Bytes::from(vec![0, 0, 0, 2, 0x41, 0xCC])),
        ];
        let audio_samples = vec![
            (1920u32, Bytes::from(vec![0x21, 0x10])),
            (1920u32, Bytes::from(vec![0x22, 0x20, 0x30])),
        ];
        let seg = media_segment(
            7,
            TrackSamples {
                track_id: VIDEO_TRACK_ID,
                base_dts: 123_456,
                samples: &video_samples,
            },
            Some(TrackSamples {
                track_id: AUDIO_TRACK_ID,
                base_dts: 999,
                samples: &audio_samples,
            }),
        );

        let names: Vec<[u8; 4]> = top_level_boxes(&seg).iter().map(|b| b.0).collect();
        assert_eq!(names, [*b"styp", *b"moof", *b"mdat"]);

        let moof = find_box(&seg, b"moof").unwrap();
        let trafs: Vec<std::ops::Range<usize>> = top_level_boxes(moof)
            .into_iter()
            .filter(|(n, _)| n == b"traf")
            .map(|(_, r)| r)
            .collect();
        assert_eq!(trafs.len(), 2);

        let audio_total: usize = audio_samples.iter().map(|(_, s)| s.len()).sum();
        for (i, range) in trafs.iter().enumerate() {
            let traf = &moof[range.clone()];
            let tfhd = find_box(traf, b"tfhd").unwrap();
            let track_id = u32::from_be_bytes(tfhd[4..8].try_into().unwrap());
            let trun = find_box(traf, b"trun").unwrap();
            let count = u32::from_be_bytes(trun[4..8].try_into().unwrap()) as usize;
            let data_offset = u32::from_be_bytes(trun[8..12].try_into().unwrap()) as usize;
            let tfdt = find_box(traf, b"tfdt").unwrap();
            let base_dts = u64::from_be_bytes(tfdt[4..12].try_into().unwrap());
            if i == 0 {
                // Audio traf first, pointing at mdat start.
                assert_eq!(track_id, AUDIO_TRACK_ID);
                assert_eq!(count, 2);
                assert_eq!(base_dts, 999);
                assert_eq!(data_offset, moof.len() + 8 + 8);
            } else {
                // Video traf, pointing past the audio samples.
                assert_eq!(track_id, VIDEO_TRACK_ID);
                assert_eq!(count, 2);
                assert_eq!(base_dts, 123_456);
                assert_eq!(data_offset, moof.len() + 8 + 8 + audio_total);
            }
        }

        // mdat: audio samples first, then video samples.
        let mdat = find_box(&seg, b"mdat").unwrap();
        assert_eq!(&mdat[..2], &audio_samples[0].1[..]);
        let video_start = audio_total;
        assert_eq!(&mdat[video_start..video_start + 7], &video_samples[0].1[..]);
        assert_eq!(mdat.len(), audio_total + 7 + 6);
    }

    #[test]
    fn media_segment_video_only() {
        let samples = vec![(3000u32, Bytes::from(vec![0, 0, 0, 3, 0x65, 0xAA, 0xBB]))];
        let seg = media_segment(
            1,
            TrackSamples {
                track_id: VIDEO_TRACK_ID,
                base_dts: 0,
                samples: &samples,
            },
            None,
        );
        let moof = find_box(&seg, b"moof").unwrap();
        let trafs: Vec<_> = top_level_boxes(moof)
            .into_iter()
            .filter(|(n, _)| n == b"traf")
            .collect();
        assert_eq!(trafs.len(), 1);
        let trun = find_box(&moof[trafs[0].1.clone()], b"trun").unwrap();
        assert_eq!(u32::from_be_bytes(trun[4..8].try_into().unwrap()), 1);
        assert_eq!(
            u32::from_be_bytes(trun[12..16].try_into().unwrap()),
            3000 // per-sample duration
        );
    }
}
