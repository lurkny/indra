//! Fragmented MP4 writer for live H.264 video and optional AAC audio.
//!
//! [`init_segment`] describes the tracks and their codec settings. Each
//! [`media_fragment`] contains a `traf` per track. In `mdat`, audio samples
//! precede video samples. Each `data_offset` points to the first sample
//! of the corresponding track.
//!
//! The writer assumes equal decode and presentation timestamps. Disable
//! B-frames in the encoder (for example, `x264 -bf 0`).

use bytes::{BufMut, Bytes, BytesMut};
use mp4_atom::{
    Atom, Audio, Avc1, Avcc, Dinf, Dref, Encode, Esds, Ftyp, Hdlr, Header, Mdat, Mdhd, Mdia, Mfhd,
    Minf, Moof, Moov, Mp4a, Mvex, Mvhd, Smhd, Stbl, Stco, Stsd, Styp, Tfdt, Tfhd, Tkhd, Traf, Trak,
    Trex, Trun, TrunEntry, TrunSamples, Url, Visual, Vmhd, esds,
};

use crate::annexb;

/// Video timescale. Audio uses its sample rate, with 1024 ticks per AAC frame.
pub const TIMESCALE: u32 = 90_000;

pub const VIDEO_TRACK_ID: u32 = 1;
pub const AUDIO_TRACK_ID: u32 = 2;

const NAL_AUD: u8 = 9;
const NAL_SLICE_IDR: u8 = 5;

const SYNC_SAMPLE_FLAGS: u32 = 0x0200_0000;
const NON_SYNC_SAMPLE_FLAGS: u32 = 0x0101_0000;

/// AAC settings for the audio sample entry in the initialization segment.
#[derive(Debug, Clone, Copy)]
pub struct AudioTrackInfo<'a> {
    /// The `AudioSpecificConfig` bytes for the `esds` box.
    pub asc: &'a [u8],
    pub sample_rate: u32,
    pub channels: u8,
}

/// Samples from one track in decode order, with durations in track ticks.
#[derive(Debug)]
pub struct TrackSamples<'a> {
    /// Either [`VIDEO_TRACK_ID`] or [`AUDIO_TRACK_ID`].
    pub track_id: u32,
    /// DTS of the first sample in its track timescale.
    pub base_dts: u64,
    /// (duration in track timescale units, payload) per sample.
    pub samples: &'a [(u32, Bytes)],
}

/// Multiple pending video samples can share one allocation. Once the
/// muxer consumes them all, the next conversion can reuse the entire slab.
#[derive(Default)]
pub struct AvccBuffer {
    bytes: BytesMut,
}

impl AvccBuffer {
    /// Replaces Annex B start codes with lengths and drops access unit delimiters.
    /// Returns the AVCC sample and whether it contains an IDR slice.
    pub fn convert(&mut self, au: &[u8]) -> (Bytes, bool) {
        // Each three-byte start code can grow by one byte and must have at
        // least one payload byte. Reserve the worst case before writing.
        let required = au.len() + au.len() / 4;
        if !self.bytes.try_reclaim(required) {
            self.bytes = BytesMut::with_capacity(required.max(128 * 1024));
        }
        let mut is_idr = false;
        for (_, range) in annexb::nal_ranges(au) {
            let nal = &au[range];
            let Some(&header) = nal.first() else {
                continue;
            };
            match header & 0x1f {
                NAL_AUD => continue,
                NAL_SLICE_IDR => is_idr = true,
                _ => {}
            }
            self.bytes.put_u32(nal.len() as u32);
            self.bytes.extend_from_slice(nal);
        }
        (self.bytes.split().freeze(), is_idr)
    }
}

/// Writes the `ftyp` and `moov` boxes for one playback session.
///
/// # Errors
///
/// Returns an error for invalid AVC parameter set lengths, video dimensions,
/// or audio sample rates that cannot fit in the MP4 sample entry.
pub fn init_segment(
    sps: &[u8],
    pps: &[u8],
    width: u32,
    height: u32,
    audio: Option<AudioTrackInfo>,
) -> anyhow::Result<Bytes> {
    anyhow::ensure!(
        (4..=usize::from(u16::MAX)).contains(&sps.len())
            && (1..=usize::from(u16::MAX)).contains(&pps.len()),
        "invalid AVC parameter sets"
    );
    let width = u16::try_from(width)
        .ok()
        .filter(|&w| w > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid video dimensions"))?;
    let height = u16::try_from(height)
        .ok()
        .filter(|&h| h > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid video dimensions"))?;
    let audio_rate = match audio {
        Some(info) => Some(
            u16::try_from(info.sample_rate)
                .ok()
                .filter(|&r| r > 0)
                .ok_or_else(|| anyhow::anyhow!("unsupported audio sample rate"))?,
        ),
        None => None,
    };

    let mut trak = Vec::with_capacity(1 + usize::from(audio.is_some()));
    let mut trex = Vec::with_capacity(1 + usize::from(audio.is_some()));

    trak.push(video_trak(sps, pps, width, height)?);
    trex.push(default_trex(VIDEO_TRACK_ID));
    if let (Some(info), Some(sample_rate)) = (audio, audio_rate) {
        trak.push(audio_trak(info, sample_rate));
        trex.push(default_trex(AUDIO_TRACK_ID));
    }

    let ftyp = Ftyp {
        major_brand: b"iso6".into(),
        minor_version: 1,
        compatible_brands: vec![b"iso6".into(), b"dash".into(), b"mp41".into()],
    };
    let moov = Moov {
        mvhd: Mvhd {
            timescale: 1000,
            duration: Some(0),
            rate: 1.into(),
            volume: 1.into(),
            next_track_id: 3,
            ..Default::default()
        },
        mvex: Some(Mvex { mehd: None, trex }),
        trak,
        ..Default::default()
    };

    let mut out = BytesMut::with_capacity(1024);
    ftyp.encode(&mut out)?;
    moov.encode(&mut out)?;
    Ok(out.freeze())
}

/// Writes one fragment directly into the final buffer. The sample offsets
/// are relative to `moof` and are filled in before writing `mdat`.
///
/// # Panics
///
/// Panics if a box length or a sample offset exceeds the 32-bit format limit.
#[must_use]
pub fn media_fragment(
    sequence_number: u32,
    video: TrackSamples,
    audio: Option<TrackSamples>,
    starts_with_idr: bool,
) -> Bytes {
    let traf_len = |track: &TrackSamples, first_sync: bool| {
        let first_flags = first_sync && !track.samples.is_empty();
        68 + 4 * usize::from(first_flags) + track.samples.len() * 8
    };
    let sample_bytes = |track: &TrackSamples| -> usize {
        track.samples.iter().map(|(_, sample)| sample.len()).sum()
    };

    let audio_traf_len = audio.as_ref().map_or(0, |a| traf_len(a, false));
    let video_traf_len = traf_len(&video, starts_with_idr);
    let moof_len = 8 + 16 + audio_traf_len + video_traf_len;

    let audio_bytes = audio.as_ref().map_or(0, sample_bytes);
    let video_bytes = sample_bytes(&video);
    let mdat_payload = audio_bytes + video_bytes;
    assert!(
        mdat_payload <= u32::MAX as usize - 8,
        "fragment sizes and offsets must fit in 32 bits"
    );

    let mut traf = Vec::with_capacity(1 + usize::from(audio.is_some()));
    if let Some(audio) = &audio {
        let offset =
            i32::try_from(moof_len + 8).expect("fragment sizes and offsets must fit in 32 bits");
        traf.push(build_traf(audio, offset, false));
    }
    let video_offset = i32::try_from(moof_len + 8 + audio_bytes)
        .expect("fragment sizes and offsets must fit in 32 bits");
    traf.push(build_traf(&video, video_offset, starts_with_idr));

    let total_size = 24 + moof_len + 8 + mdat_payload;
    let mut out = BytesMut::with_capacity(total_size);
    Styp {
        major_brand: b"msdh".into(),
        minor_version: 1,
        compatible_brands: vec![b"msdh".into(), b"msix".into()],
    }
    .encode(&mut out)
    .expect("fragment sizes and offsets must fit in 32 bits");

    let moof_start = out.len();
    Moof {
        mfhd: Mfhd { sequence_number },
        traf,
    }
    .encode(&mut out)
    .expect("fragment sizes and offsets must fit in 32 bits");
    debug_assert_eq!(out.len() - moof_start, moof_len);

    Header {
        kind: Mdat::KIND,
        size: Some(mdat_payload),
    }
    .encode(&mut out)
    .expect("fragment sizes and offsets must fit in 32 bits");

    if let Some(audio) = &audio {
        for (_, sample) in audio.samples {
            out.extend_from_slice(sample);
        }
    }
    for (_, sample) in video.samples {
        out.extend_from_slice(sample);
    }
    debug_assert_eq!(out.len(), total_size);
    out.freeze()
}

fn build_traf(track: &TrackSamples, data_offset: i32, starts_with_idr: bool) -> Traf {
    // All AAC samples are independent. Video samples depend on previous
    // samples unless trun explicitly marks the initial IDR as independent.
    let default_flags = if track.track_id == VIDEO_TRACK_ID {
        NON_SYNC_SAMPLE_FLAGS
    } else {
        SYNC_SAMPLE_FLAGS
    };
    let entries = track
        .samples
        .iter()
        .enumerate()
        .map(|(index, (duration, sample))| TrunEntry {
            duration: Some(*duration),
            size: Some(
                u32::try_from(sample.len())
                    .expect("fragment sizes and offsets must fit in 32 bits"),
            ),
            flags: (starts_with_idr && index == 0).then_some(SYNC_SAMPLE_FLAGS),
            cts: None,
        })
        .collect();

    Traf {
        tfhd: Tfhd {
            track_id: track.track_id,
            default_sample_flags: Some(default_flags),
            default_base_is_moof: true,
            ..Default::default()
        },
        tfdt: Some(Tfdt {
            base_media_decode_time: track.base_dts,
        }),
        trun: vec![Trun {
            data_offset: Some(data_offset),
            samples: TrunSamples::Explicit(entries),
        }],
        ..Default::default()
    }
}

fn video_trak(sps: &[u8], pps: &[u8], width: u16, height: u16) -> anyhow::Result<Trak> {
    Ok(Trak {
        tkhd: Tkhd {
            track_id: VIDEO_TRACK_ID,
            duration: Some(0),
            enabled: true,
            in_movie: true,
            width: width.into(),
            height: height.into(),
            ..Default::default()
        },
        mdia: Mdia {
            mdhd: Mdhd {
                timescale: TIMESCALE,
                duration: Some(0),
                language: "und".into(),
                ..Default::default()
            },
            hdlr: Hdlr {
                handler: b"vide".into(),
                name: "VideoHandler".into(),
            },
            minf: Minf {
                vmhd: Some(Vmhd::default()),
                dinf: self_contained_dinf(),
                stbl: empty_stbl(
                    Avc1 {
                        visual: Visual {
                            data_reference_index: 1,
                            width,
                            height,
                            ..Default::default()
                        },
                        avcc: Avcc::new(sps, pps)?,
                        ..Default::default()
                    }
                    .into(),
                ),
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    })
}

fn audio_trak(info: AudioTrackInfo, sample_rate: u16) -> Trak {
    Trak {
        tkhd: Tkhd {
            track_id: AUDIO_TRACK_ID,
            duration: Some(0),
            enabled: true,
            in_movie: true,
            volume: 1.into(),
            ..Default::default()
        },
        mdia: Mdia {
            mdhd: Mdhd {
                timescale: info.sample_rate,
                duration: Some(0),
                language: "und".into(),
                ..Default::default()
            },
            hdlr: Hdlr {
                handler: b"soun".into(),
                name: "SoundHandler".into(),
            },
            minf: Minf {
                smhd: Some(Smhd::default()),
                dinf: self_contained_dinf(),
                stbl: empty_stbl(
                    Mp4a {
                        audio: Audio {
                            data_reference_index: 1,
                            channel_count: u16::from(info.channels),
                            sample_size: 16,
                            sample_rate: sample_rate.into(),
                        },
                        esds: Esds {
                            es_desc: esds::EsDescriptor {
                                es_id: 2,
                                dec_config: esds::DecoderConfig {
                                    object_type_indication: 0x40,
                                    stream_type: 0x05,
                                    dec_specific: Some(esds::DecoderSpecific {
                                        raw: info.asc.to_vec(),
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                },
                                sl_config: esds::SLConfig::default(),
                                ..Default::default()
                            },
                        },
                        btrt: None,
                        taic: None,
                    }
                    .into(),
                ),
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    }
}

fn self_contained_dinf() -> Dinf {
    Dinf {
        dref: Dref {
            entries: vec![Url::default().into()],
        },
    }
}

/// Each track has one sample description. The other tables are empty
/// because the fragments carry sample timing and sizes.
fn empty_stbl(codec: mp4_atom::Codec) -> Stbl {
    Stbl {
        stsd: Stsd {
            codecs: vec![codec],
        },
        stco: Some(Stco::default()),
        ..Default::default()
    }
}

fn default_trex(track_id: u32) -> Trex {
    Trex {
        track_id,
        default_sample_description_index: 1,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use mp4_atom::Decode as _;

    use super::*;
    use crate::annexb::fixtures::{PPS, SPS};

    const ASC: &[u8] = &[0x11, 0x90]; // AAC LC, 48 kHz, stereo

    #[test]
    fn avcc_conversion_strips_start_codes_and_aud() {
        let mut au = Vec::new();
        au.extend([0, 0, 1]); // Empty NAL (dropped).
        au.extend([0, 0, 0, 1, 0x09, 0x10]); // AUD (dropped)
        au.extend([0, 0, 0, 1, 0x65, 0xaa, 0xbb]); // IDR slice
        au.extend([0, 0, 1, 0x41, 0xcc]); // non-IDR slice, 3-byte start code
        let (out, is_idr) = AvccBuffer::default().convert(&au);
        // 4+3 for the IDR, 4+2 for the slice; AUD dropped.
        assert_eq!(out.len(), 4 + 3 + 4 + 2);
        assert!(is_idr);
        assert_eq!(
            out,
            vec![0, 0, 0, 3, 0x65, 0xaa, 0xbb, 0, 0, 0, 2, 0x41, 0xcc]
        );
    }

    #[test]
    fn avcc_samples_share_a_slab_and_survive_a_refill() {
        let mut buffer = AvccBuffer::default();
        let (first, idr) = buffer.convert(&[0, 0, 1, 0x65]);
        assert!(idr);
        let (second, idr) = buffer.convert(&[0, 0, 1, 0x41]);
        assert!(!idr);
        assert_eq!(first.as_ptr().wrapping_add(first.len()), second.as_ptr());

        let mut large = vec![0x55; 256 * 1024];
        large[..4].copy_from_slice(&[0, 0, 1, 0x41]);
        let (third, _) = buffer.convert(&large);
        assert_eq!(&third[4..], &large[3..]);
        assert_eq!(&first[..], &[0, 0, 0, 1, 0x65]);
        assert_eq!(&second[..], &[0, 0, 0, 1, 0x41]);

        let base = third.as_ptr();
        drop(third);
        let (fourth, _) = buffer.convert(&large);
        assert_eq!(base, fourth.as_ptr());
    }

    #[test]
    fn init_segment_video_only_structure() {
        let init = init_segment(SPS, PPS, 320, 240, None).unwrap();
        let mut cursor = init.as_ref();
        let ftyp = Ftyp::decode(&mut cursor).unwrap();
        assert_eq!(ftyp.major_brand, b"iso6".into());
        let moov = Moov::decode(&mut cursor).unwrap();
        assert!(cursor.is_empty());

        assert_eq!(moov.trak.len(), 1);
        let trak = &moov.trak[0];
        assert_eq!(trak.tkhd.track_id, VIDEO_TRACK_ID);
        let mp4_atom::Codec::Avc1(avc1) = &trak.mdia.minf.stbl.stsd.codecs[0] else {
            panic!("expected avc1 sample entry");
        };
        assert_eq!((avc1.visual.width, avc1.visual.height), (320, 240));
        assert_eq!(avc1.avcc.configuration_version, 1);
        assert_eq!(avc1.avcc.avc_profile_indication, SPS[1]);
        assert_eq!(avc1.avcc.profile_compatibility, SPS[2]);
        assert_eq!(avc1.avcc.avc_level_indication, SPS[3]);
        assert_eq!(avc1.avcc.length_size, 4);
        assert_eq!(avc1.avcc.sequence_parameter_sets, vec![SPS.to_vec()]);
        assert_eq!(avc1.avcc.picture_parameter_sets, vec![PPS.to_vec()]);

        let mvex = moov.mvex.unwrap();
        assert_eq!(mvex.trex.len(), 1);
        assert_eq!(mvex.trex[0].track_id, VIDEO_TRACK_ID);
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
                sample_rate: 48_000,
                channels: 2,
            }),
        )
        .unwrap();
        let mut cursor = init.as_ref();
        let _ = Ftyp::decode(&mut cursor).unwrap();
        let moov = Moov::decode(&mut cursor).unwrap();
        assert!(cursor.is_empty());

        let trak = moov
            .trak
            .iter()
            .find(|t| t.tkhd.track_id == AUDIO_TRACK_ID)
            .unwrap();
        // Audio uses its native sample rate, avoiding per-frame rounding.
        assert_eq!(trak.mdia.mdhd.timescale, 48_000);
        assert!(trak.mdia.minf.smhd.is_some());
        let mp4_atom::Codec::Mp4a(mp4a) = &trak.mdia.minf.stbl.stsd.codecs[0] else {
            panic!("expected mp4a sample entry");
        };
        assert_eq!(mp4a.audio.channel_count, 2);
        assert_eq!(mp4a.audio.sample_size, 16);
        assert_eq!(mp4a.audio.sample_rate.integer(), 48_000);
        let specific = mp4a.esds.es_desc.dec_config.dec_specific.as_ref().unwrap();
        assert_eq!(specific.raw, ASC);

        let mvex = moov.mvex.unwrap();
        assert_eq!(mvex.trex.len(), 2);
    }

    #[test]
    fn media_fragment_two_trafs() {
        let video_samples = vec![
            (3000u32, Bytes::from(vec![0, 0, 0, 3, 0x65, 0xaa, 0xbb])),
            (3000u32, Bytes::from(vec![0, 0, 0, 2, 0x41, 0xcc])),
        ];
        let audio_samples = vec![
            (1920u32, Bytes::from(vec![0x21, 0x10])),
            (1920u32, Bytes::from(vec![0x22, 0x20, 0x30])),
        ];
        let seg = media_fragment(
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
            true,
        );

        let mut cursor = seg.as_ref();
        let styp = Styp::decode(&mut cursor).unwrap();
        assert_eq!(styp.major_brand, b"msdh".into());
        let before_moof = cursor.len();
        let moof = Moof::decode(&mut cursor).unwrap();
        let moof_wire_len = before_moof - cursor.len();
        let mdat = Mdat::decode(&mut cursor).unwrap();
        assert!(cursor.is_empty());

        assert_eq!(moof.mfhd.sequence_number, 7);
        assert_eq!(moof.traf.len(), 2);

        let audio_total: usize = audio_samples.iter().map(|(_, s)| s.len()).sum();

        // Audio traf first, pointing at mdat payload start (moof_wire_len + 8-byte mdat header).
        let audio_traf = &moof.traf[0];
        assert_eq!(audio_traf.tfhd.track_id, AUDIO_TRACK_ID);
        assert!(audio_traf.tfhd.default_base_is_moof);
        assert_eq!(
            audio_traf.tfhd.default_sample_flags,
            Some(SYNC_SAMPLE_FLAGS)
        );
        assert_eq!(
            audio_traf.tfdt.as_ref().unwrap().base_media_decode_time,
            999
        );
        let audio_trun = &audio_traf.trun[0];
        assert_eq!(audio_trun.data_offset, Some((moof_wire_len + 8) as i32));
        let audio_entries: Vec<_> = audio_trun.samples.iter().collect();
        assert_eq!(audio_entries.len(), 2);
        assert!(audio_entries.iter().all(|e| e.flags.is_none()));

        // Video traf, pointing past the audio samples.
        let video_traf = &moof.traf[1];
        assert_eq!(video_traf.tfhd.track_id, VIDEO_TRACK_ID);
        assert!(video_traf.tfhd.default_base_is_moof);
        assert_eq!(
            video_traf.tfhd.default_sample_flags,
            Some(NON_SYNC_SAMPLE_FLAGS)
        );
        assert_eq!(
            video_traf.tfdt.as_ref().unwrap().base_media_decode_time,
            123_456
        );
        let video_trun = &video_traf.trun[0];
        assert_eq!(
            video_trun.data_offset,
            Some((moof_wire_len + 8 + audio_total) as i32)
        );
        let video_entries: Vec<_> = video_trun.samples.iter().collect();
        assert_eq!(video_entries.len(), 2);
        assert_eq!(video_entries[0].flags, Some(SYNC_SAMPLE_FLAGS));
        assert_eq!(video_entries[1].flags, None);

        // mdat: audio samples first, then video samples.
        assert_eq!(&mdat.data[..2], &audio_samples[0].1[..]);
        assert_eq!(
            &mdat.data[audio_total..audio_total + 7],
            &video_samples[0].1[..]
        );
        assert_eq!(mdat.data.len(), audio_total + 7 + 6);
    }

    #[test]
    fn media_fragment_video_only() {
        let samples = vec![(3000u32, Bytes::from(vec![0, 0, 0, 3, 0x65, 0xaa, 0xbb]))];
        let seg = media_fragment(
            1,
            TrackSamples {
                track_id: VIDEO_TRACK_ID,
                base_dts: 0,
                samples: &samples,
            },
            None,
            true,
        );
        let mut cursor = seg.as_ref();
        let _ = Styp::decode(&mut cursor).unwrap();
        let moof = Moof::decode(&mut cursor).unwrap();
        assert_eq!(moof.traf.len(), 1);
        let entries: Vec<_> = moof.traf[0].trun[0].samples.iter().collect();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].duration, Some(3000));
        assert_eq!(entries[0].flags, Some(SYNC_SAMPLE_FLAGS));
    }

    #[test]
    fn mid_gop_fragment_has_no_sync_sample_override() {
        let samples = [(3000, Bytes::from_static(&[0, 0, 0, 2, 0x41, 0xcc]))];
        let fragment = media_fragment(
            2,
            TrackSamples {
                track_id: VIDEO_TRACK_ID,
                base_dts: 9000,
                samples: &samples,
            },
            None,
            false,
        );
        let mut cursor = fragment.as_ref();
        let _ = Styp::decode(&mut cursor).unwrap();
        let before_moof = cursor.len();
        let moof = Moof::decode(&mut cursor).unwrap();
        let moof_wire_len = before_moof - cursor.len();
        let mdat = Mdat::decode(&mut cursor).unwrap();
        assert!(cursor.is_empty());

        let traf = &moof.traf[0];
        assert!(traf.tfhd.default_base_is_moof);
        assert_eq!(traf.tfhd.default_sample_flags, Some(NON_SYNC_SAMPLE_FLAGS));
        let trun = &traf.trun[0];
        assert_eq!(trun.data_offset, Some((moof_wire_len + 8) as i32));
        let entries: Vec<_> = trun.samples.iter().collect();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].duration, Some(3000));
        assert_eq!(entries[0].flags, None);
        assert_eq!(mdat.data, samples[0].1);
    }
}
