//! Subscriptions and media frames for the `/indra/stream/1` protocol.
//!
//! A [`Subscribe`] request consists of a 32-byte root public key and an
//! eight-byte epoch. The parent replies with a [`StreamSession`] and frames.
//!
//! ## Frame format (v2)
//!
//! Each frame has a 24-byte header followed by the payload. Integers use big-endian order.
//!
//! | Byte offset | Size in bytes | Field |
//! | --- | --- | --- |
//! | 0 | 8 | Sequence number within the audio or video stream |
//! | 8 | 8 | Media timestamp in milliseconds |
//! | 16 | 4 | Payload length, at most [`MAX_FRAME_LEN`] |
//! | 20 | 1 | [`Stream`] tag (0 for video, 1 for audio) |
//! | 21 | 3 | Reserved, all zero |
//!
//! Use [`parse_header`] to check the length before allocating a payload buffer.
//! [`Frame::decode`] reuses the input buffer without copying the payload.

use std::error::Error;
use std::fmt;

use bytes::{Bytes, BytesMut};
use iroh_base::EndpointId;
use mpeg4_audio_const::{AudioObjectType, ChannelConfiguration, SamplingFrequencyIndex};
use serde::{Deserialize, Serialize};
use zerocopy::{BigEndian, FromBytes, Immutable, IntoBytes, KnownLayout, U32, U64, Unaligned};

/// Maximum accepted frame payload size (16 MiB).
pub const MAX_FRAME_LEN: u32 = 16 * 1024 * 1024;

/// Number of bytes before the payload in each frame.
pub const FRAME_HEADER_LEN: usize = 24;

/// Size of the complete subscription request in bytes.
pub const SUBSCRIBE_LEN: usize = 40;

/// Elementary stream a frame belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Stream {
    /// H.264 video (one access unit per frame).
    Video = 0,
    /// AAC audio (one raw AAC frame per frame).
    Audio = 1,
}

impl Stream {
    fn from_u8(value: u8) -> Result<Self, FrameError> {
        match value {
            0 => Ok(Self::Video),
            1 => Ok(Self::Audio),
            _ => Err(FrameError::Codec),
        }
    }

    /// Returns the tag used in [`FrameHeader::stream`].
    #[must_use]
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Fixed-size frame header, in wire (big-endian) representation.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, KnownLayout, Immutable, FromBytes, IntoBytes, Unaligned,
)]
#[repr(C)]
pub struct FrameHeader {
    /// Monotonically increasing sequence number, per stream.
    pub seq: U64<BigEndian>,
    /// Media timestamp in milliseconds (source PTS in TS ingest mode).
    pub timestamp_ms: U64<BigEndian>,
    /// Number of bytes after this header in the frame.
    pub payload_len: U32<BigEndian>,
    /// Stream tag: 0 = video, 1 = audio.
    pub stream: u8,
    /// Reserved, must be 0.
    pub reserved: [u8; 3],
}

impl FrameHeader {
    fn new(seq: u64, timestamp_ms: u64, payload_len: u32, stream: Stream) -> Self {
        Self {
            seq: U64::new(seq),
            timestamp_ms: U64::new(timestamp_ms),
            payload_len: U32::new(payload_len),
            stream: stream.as_u8(),
            reserved: [0; 3],
        }
    }
}

/// Parses a frame header in place (zero-copy) from the front of `bytes`.
///
/// The payload can be absent or incomplete.
///
/// # Examples
///
/// Read the payload length before the rest of the frame arrives.
///
/// ```
/// use indra_core::stream::{self, FRAME_HEADER_LEN};
///
/// let mut bytes = [0; FRAME_HEADER_LEN];
/// bytes[16..20].copy_from_slice(&1024_u32.to_be_bytes());
/// let header = stream::parse_header(&bytes)?;
/// assert_eq!(header.payload_len.get(), 1024);
/// # Ok::<(), stream::FrameError>(())
/// ```
///
/// # Errors
///
/// Returns [`FrameError::Incomplete`] for a short header, [`FrameError::TooLong`]
/// for an oversized payload, or [`FrameError::Codec`] for an invalid tag or reserved byte.
pub fn parse_header(bytes: &[u8]) -> Result<&FrameHeader, FrameError> {
    let (header, _) = FrameHeader::ref_from_prefix(bytes).map_err(|_| FrameError::Incomplete)?;
    let payload_len = header.payload_len.get();
    if payload_len > MAX_FRAME_LEN {
        return Err(FrameError::TooLong {
            len: payload_len as usize,
        });
    }
    Stream::from_u8(header.stream)?;
    if header.reserved != [0; 3] {
        return Err(FrameError::Codec);
    }
    Ok(header)
}

/// One media frame on the data plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Monotonically increasing sequence number, per stream, from 0.
    pub seq: u64,
    /// Media timestamp in milliseconds (source PTS in TS ingest mode,
    /// nominal source time for Annex B, wall-clock for synthetic data).
    pub timestamp_ms: u64,
    /// The elementary stream that carries this frame.
    pub stream: Stream,
    /// Encoded access unit or synthetic data, without the frame header.
    pub payload: Bytes,
}

impl Frame {
    /// Writes the header and payload into one buffer.
    ///
    /// # Panics
    ///
    /// Panics if the payload exceeds [`MAX_FRAME_LEN`].
    #[must_use]
    pub fn encode(&self) -> Bytes {
        assert!(
            self.payload.len() <= MAX_FRAME_LEN as usize,
            "payload exceeds MAX_FRAME_LEN"
        );
        let header = FrameHeader::new(
            self.seq,
            self.timestamp_ms,
            self.payload.len() as u32,
            self.stream,
        );
        let mut buf = BytesMut::with_capacity(FRAME_HEADER_LEN + self.payload.len());
        buf.extend_from_slice(header.as_bytes());
        buf.extend_from_slice(&self.payload);
        buf.freeze()
    }

    /// Decodes one frame and reuses the input buffer for its payload.
    ///
    /// # Errors
    ///
    /// Returns a [`parse_header`] error for an invalid header, [`FrameError::Incomplete`]
    /// for a short payload, or [`FrameError::Trailing`] for extra bytes.
    pub fn decode(mut bytes: Bytes) -> Result<Self, FrameError> {
        use bytes::Buf as _;

        let header = *parse_header(&bytes)?;
        let payload_len = header.payload_len.get() as usize;
        let total = FRAME_HEADER_LEN + payload_len;
        if bytes.len() < total {
            return Err(FrameError::Incomplete);
        }
        if bytes.len() > total {
            return Err(FrameError::Trailing {
                len: bytes.len() - total,
            });
        }
        bytes.advance(FRAME_HEADER_LEN);
        Ok(Self {
            seq: header.seq.get(),
            timestamp_ms: header.timestamp_ms.get(),
            stream: Stream::from_u8(header.stream)?,
            payload: bytes,
        })
    }
}

/// Header a watcher sends when it opens a stream subscription.
///
/// The [`SUBSCRIBE_LEN`]-byte request contains the root public key followed by the epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe {
    /// The stream root (source) to subscribe to.
    pub root: EndpointId,
    /// The requested stream epoch. Zero selects the current epoch.
    pub epoch: u64,
}

impl Subscribe {
    /// Encodes the root and epoch as a fixed-size request.
    #[must_use]
    pub fn encode(&self) -> [u8; SUBSCRIBE_LEN] {
        let mut out = [0u8; SUBSCRIBE_LEN];
        out[..32].copy_from_slice(self.root.as_bytes());
        out[32..].copy_from_slice(&self.epoch.to_be_bytes());
        out
    }

    /// Decodes exactly one subscription request.
    ///
    /// # Errors
    ///
    /// Returns [`FrameError::Incomplete`] or [`FrameError::Trailing`] if the length
    /// differs from [`SUBSCRIBE_LEN`], or [`FrameError::Codec`] for an invalid root.
    pub fn decode(bytes: &[u8]) -> Result<Self, FrameError> {
        let (key, rest) = bytes.split_first_chunk().ok_or(FrameError::Incomplete)?;
        let (epoch, trailing) = rest.split_first_chunk().ok_or(FrameError::Incomplete)?;
        if !trailing.is_empty() {
            return Err(FrameError::Trailing {
                len: trailing.len(),
            });
        }
        let root = EndpointId::from_bytes(key).map_err(|_| FrameError::Codec)?;
        let epoch = u64::from_be_bytes(*epoch);
        Ok(Self { root, epoch })
    }
}

/// Video codec carried in a [`StreamHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Codec {
    /// H.264/AVC video in Annex B access units.
    H264,
}

/// Audio codec configuration, when the stream carries audio.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudioConfig {
    /// AAC `AudioSpecificConfig` (ISO/IEC 14496-3), from the first ADTS header.
    pub asc: Vec<u8>,
    /// Sampling frequency in hertz.
    pub sample_rate: u32,
    /// Number of audio channels.
    pub channels: u8,
}

impl AudioConfig {
    /// AAC sampling frequencies indexed by the ADTS or AudioSpecificConfig rate field.
    pub const SAMPLE_RATES: [u32; 13] = [
        96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025,
        8_000, 7_350,
    ];

    // The two-byte AAC-LC configuration must agree with the advertised audio track.
    fn validate(&self) -> Result<(), FrameError> {
        let &[first, second] = self.asc.as_slice() else {
            return Err(FrameError::Codec);
        };
        let object_type = AudioObjectType::try_from(first >> 3).map_err(|_| FrameError::Codec)?;
        let rate = SamplingFrequencyIndex::try_from(((first & 7) << 1) | (second >> 7))
            .ok()
            .and_then(|index| index.freq())
            .ok_or(FrameError::Codec)?;
        let channels = match ChannelConfiguration::try_from((second >> 3) & 15)
            .map_err(|_| FrameError::Codec)?
        {
            ChannelConfiguration::MONO => 1,
            ChannelConfiguration::STEREO => 2,
            ChannelConfiguration::THREE => 3,
            ChannelConfiguration::FOUR => 4,
            ChannelConfiguration::FIVE => 5,
            ChannelConfiguration::FIVE_ONE => 6,
            ChannelConfiguration::SEVEN_ONE => 8,
            _ => return Err(FrameError::Codec),
        };
        if object_type != AudioObjectType::AAC_LC
            || second & 7 != 0
            || self.sample_rate > u32::from(u16::MAX)
            || self.sample_rate != rate
            || self.channels != channels
        {
            return Err(FrameError::Codec);
        }
        Ok(())
    }
}

/// Codec configuration carried directly in [`StreamSession`]. Watchers
/// validate it before building an fMP4 initialization segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamHeader {
    /// Video codec for this session.
    pub codec: Codec,
    /// H.264 SPS NAL bytes (starting at the NAL header byte, no start code).
    pub sps: Vec<u8>,
    /// H.264 PPS NAL bytes (starting at the NAL header byte, no start code).
    pub pps: Vec<u8>,
    /// Nominal frames (access units) per second.
    pub fps: u32,
    /// A video-only stream has no audio configuration.
    pub audio: Option<AudioConfig>,
}

impl StreamHeader {
    /// Rejects unsupported or inconsistent codec settings before playback.
    ///
    /// # Errors
    ///
    /// Returns [`FrameError::Codec`] for invalid AVC parameter-set lengths,
    /// frame rates, or unsupported AAC-LC configuration.
    pub fn validate(&self) -> Result<(), FrameError> {
        if !(1..=240).contains(&self.fps)
            || !(4..=usize::from(u16::MAX)).contains(&self.sps.len())
            || self.sps[0] & 31 != 7
            || self.pps.is_empty()
            || self.pps.len() > usize::from(u16::MAX)
            || self.pps[0] & 31 != 8
        {
            return Err(FrameError::Codec);
        }
        if let Some(audio) = &self.audio {
            audio.validate()?;
        }
        Ok(())
    }
}

/// Subscription response sent once before the media frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamSession {
    /// Identity of the stream host.
    pub root: EndpointId,
    /// Nonzero identifier for the active source session.
    pub epoch: u64,
    /// Codec settings, or `None` for a synthetic source.
    pub header: Option<StreamHeader>,
}

impl StreamSession {
    /// Serializes the session for the subscription handshake.
    ///
    /// # Errors
    ///
    /// Returns a serialization error if postcard cannot encode the session.
    pub fn encode(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_stdvec(self)
    }

    /// Decodes a session. Callers must validate the root, epoch and codec settings.
    ///
    /// # Errors
    ///
    /// Returns a serialization error for malformed input.
    pub fn decode(bytes: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// A malformed frame, subscription request, or codec configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// The buffer does not yet hold a complete header or frame.
    Incomplete,
    /// The announced payload length exceeds [`MAX_FRAME_LEN`].
    TooLong {
        /// Announced payload size in bytes.
        len: usize,
    },
    /// Trailing bytes after the end of the frame.
    Trailing {
        /// Number of extra bytes.
        len: usize,
    },
    /// The bytes are not valid (e.g. an invalid public key).
    Codec,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomplete => write!(f, "incomplete frame"),
            Self::TooLong { len } => write!(f, "payload length {len} exceeds {MAX_FRAME_LEN}"),
            Self::Trailing { len } => write!(f, "{len} trailing bytes after frame"),
            Self::Codec => write!(f, "frame codec error"),
        }
    }
}

impl Error for FrameError {}

#[cfg(test)]
mod tests {
    use iroh_base::SecretKey;

    use super::*;

    #[test]
    fn frame_roundtrip() {
        for stream in [Stream::Video, Stream::Audio] {
            let frame = Frame {
                seq: 7,
                timestamp_ms: 1_234_567,
                stream,
                payload: Bytes::from(vec![0xab; 3000]),
            };
            let encoded = frame.encode();
            assert_eq!(encoded.len(), FRAME_HEADER_LEN + 3000);
            assert_eq!(Frame::decode(encoded).unwrap(), frame);
        }
    }

    #[test]
    fn decode_is_zero_copy() {
        let frame = Frame {
            seq: 3,
            timestamp_ms: 42,
            stream: Stream::Audio,
            payload: Bytes::from(vec![7u8; 2048]),
        };
        let wire = frame.encode();
        // The decoded payload must share the wire buffer's allocation:
        // same start pointer (header skipped), same length, no copy.
        let expected_payload_ptr = wire.as_ptr().wrapping_add(FRAME_HEADER_LEN);
        let decoded = Frame::decode(wire).unwrap();
        assert_eq!(decoded.payload.as_ptr(), expected_payload_ptr);
        assert_eq!(decoded.payload.len(), 2048);
    }

    #[test]
    fn parse_header_peeks_without_decoding() {
        let frame = Frame {
            seq: 99,
            timestamp_ms: 5,
            stream: Stream::Audio,
            payload: Bytes::from_static(b"hello"),
        };
        let wire = frame.encode();
        let header = parse_header(&wire).unwrap();
        assert_eq!(header.seq.get(), 99);
        assert_eq!(header.timestamp_ms.get(), 5);
        assert_eq!(header.payload_len.get(), 5);
        assert_eq!(header.stream, 1);
        assert_eq!(header.reserved, [0; 3]);
        // A header-only prefix parses fine (used when peeking).
        let header = parse_header(&wire[..FRAME_HEADER_LEN]).unwrap();
        assert_eq!(header.payload_len.get(), 5);
        // Fewer bytes than a header is incomplete.
        assert_eq!(
            parse_header(&wire[..FRAME_HEADER_LEN - 1]),
            Err(FrameError::Incomplete)
        );
    }

    fn empty_video_frame() -> Vec<u8> {
        Frame {
            seq: 0,
            timestamp_ms: 0,
            stream: Stream::Video,
            payload: Bytes::new(),
        }
        .encode()
        .to_vec()
    }

    #[test]
    fn unknown_stream_tag_is_rejected() {
        let mut wire = empty_video_frame();
        wire[20] = 9; // stream byte
        assert_eq!(Frame::decode(Bytes::from(wire)), Err(FrameError::Codec));
    }

    #[test]
    fn oversized_payload_len_is_rejected_before_trust() {
        let mut wire = empty_video_frame();
        // Forge a payload_len above the cap.
        wire[16..20].copy_from_slice(&(MAX_FRAME_LEN + 1).to_be_bytes());
        assert_eq!(
            parse_header(&wire),
            Err(FrameError::TooLong {
                len: (MAX_FRAME_LEN + 1) as usize,
            })
        );
        assert!(matches!(
            Frame::decode(Bytes::from(wire)),
            Err(FrameError::TooLong { .. })
        ));
    }

    #[test]
    fn decode_rejects_truncated_and_trailing() {
        let wire = Frame {
            seq: 1,
            timestamp_ms: 1,
            stream: Stream::Video,
            payload: Bytes::from_static(b"abc"),
        }
        .encode();
        assert_eq!(
            Frame::decode(wire.slice(..wire.len() - 1)),
            Err(FrameError::Incomplete)
        );
        let mut longer = wire.to_vec();
        longer.push(0);
        assert_eq!(
            Frame::decode(Bytes::from(longer)),
            Err(FrameError::Trailing { len: 1 })
        );
    }

    #[test]
    fn subscribe_roundtrip() {
        let header = Subscribe {
            root: SecretKey::generate().public(),
            epoch: 42,
        };
        let wire = header.encode();
        assert_eq!(&wire[..32], header.root.as_bytes());
        assert_eq!(&wire[32..], &header.epoch.to_be_bytes());
        let decoded = Subscribe::decode(&wire).unwrap();
        assert_eq!(decoded, header);
    }

    #[test]
    fn subscription_requires_exactly_one_key_and_epoch() {
        for len in 0..SUBSCRIBE_LEN {
            assert_eq!(
                Subscribe::decode(&[0; SUBSCRIBE_LEN][..len]),
                Err(FrameError::Incomplete),
                "accepted a {len}-byte subscription"
            );
        }
        assert_eq!(
            Subscribe::decode(&[0; SUBSCRIBE_LEN + 3]),
            Err(FrameError::Trailing { len: 3 })
        );
    }

    #[test]
    fn aac_channel_configuration_seven_means_eight_channels() {
        let mut audio = AudioConfig {
            asc: vec![0x11, 0xb8],
            sample_rate: 48_000,
            channels: 8,
        };
        assert_eq!(audio.validate(), Ok(()));
        audio.channels = 7;
        assert_eq!(audio.validate(), Err(FrameError::Codec));
    }

    #[test]
    fn aac_sample_rate_must_match_the_configuration() {
        let audio = AudioConfig {
            asc: vec![0x11, 0x90], // 48 kHz stereo
            sample_rate: 44_100,
            channels: 2,
        };
        assert_eq!(audio.validate(), Err(FrameError::Codec));
    }
}
