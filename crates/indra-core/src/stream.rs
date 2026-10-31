//! Data plane: the `indra/stream/1` stream protocol.
//!
//! ## Wire format (v2)
//!
//! A frame is a fixed-size 24-byte header followed by the payload. The
//! header carries the payload length, so no outer length prefix is needed:
//!
//! ```text
//! offset  0              8                    16                   20   24
//!         +--------------+--------------------+--------------------+-----+====== ...
//!         | seq: u64 BE  | timestamp_ms: u64 BE | payload_len: u32 BE | stream: u8 | reserved: 3 | payload |
//!         +--------------+--------------------+--------------------+-----+-----------+====== ...
//! ```
//!
//! - `seq`: monotonically increasing sequence number, PER STREAM, from 0.
//! - `timestamp_ms`: media timestamp in milliseconds. In MPEG-TS ingest
//!   mode this is the source PES PTS / 90 — the A/V sync clock. In Annex
//!   B mode it is the nominal source time; synthetic mode uses wall-clock time.
//! - `payload_len`: payload byte length. Must not exceed [`MAX_FRAME_LEN`].
//!   Check it before any allocation trusts it.
//! - `stream`: [`Stream`] tag (0 = video, 1 = audio). `reserved` must be 0.
//!
//! Parsing uses [`zerocopy`] in place, so decoding from a [`Bytes`] is
//! allocation-free: the payload is a `Bytes::slice` of the input. Encoding
//! does exactly one allocation (header + payload in a single `BytesMut`).
//!
//! The [`Subscribe`] header has its own fixed-size 40-byte wire form
//! (`root: [u8; 32] || epoch: u64 BE`).

use bytes::{Bytes, BytesMut};
use iroh_base::EndpointId;
use serde::{Deserialize, Serialize};
use zerocopy::{BigEndian, FromBytes, Immutable, IntoBytes, KnownLayout, U32, U64, Unaligned};

/// Maximum accepted frame payload size (16 MiB).
pub const MAX_FRAME_LEN: u32 = 16 * 1024 * 1024;

pub const FRAME_HEADER_LEN: usize = 24;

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
/// Checks the payload length against [`MAX_FRAME_LEN`] so callers can trust
/// it before they allocate or wait for more data.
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
    pub stream: Stream,
    pub payload: Bytes,
}

impl Frame {
    /// Encodes the frame for the wire. One allocation: header and payload in
    /// a single `BytesMut`.
    ///
    /// # Panics
    ///
    /// Panics if the payload exceeds [`MAX_FRAME_LEN`].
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

    /// Decodes a [`Bytes`] that holds exactly one frame. Zero-copy: the
    /// payload is a `Bytes::slice` of the input (a refcount bump, not a copy).
    pub fn decode(bytes: Bytes) -> Result<Self, FrameError> {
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
        let payload = bytes.slice(FRAME_HEADER_LEN..);
        Ok(Self {
            seq: header.seq.get(),
            timestamp_ms: header.timestamp_ms.get(),
            stream: Stream::from_u8(header.stream)?,
            payload,
        })
    }
}

/// Header a watcher sends when it opens a stream subscription.
///
/// Fixed-size wire form: `root` (32 raw public-key bytes) followed by
/// `epoch` (big-endian u64) — [`SUBSCRIBE_LEN`] bytes total.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe {
    /// The stream root (source) to subscribe to.
    pub root: EndpointId,
    /// The stream epoch the watcher wants; zero requests the current epoch.
    pub epoch: u64,
}

impl Subscribe {
    #[must_use]
    pub fn encode(&self) -> [u8; SUBSCRIBE_LEN] {
        let mut out = [0u8; SUBSCRIBE_LEN];
        out[..32].copy_from_slice(self.root.as_bytes());
        out[32..].copy_from_slice(&self.epoch.to_be_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, FrameError> {
        if bytes.len() < SUBSCRIBE_LEN {
            return Err(FrameError::Incomplete);
        }
        if bytes.len() > SUBSCRIBE_LEN {
            return Err(FrameError::Trailing {
                len: bytes.len() - SUBSCRIBE_LEN,
            });
        }
        let raw: [u8; 32] = bytes[..32].try_into().unwrap();
        let root = EndpointId::from_bytes(&raw).map_err(|_| FrameError::Codec)?;
        let epoch = u64::from_be_bytes(bytes[32..SUBSCRIBE_LEN].try_into().unwrap());
        Ok(Self { root, epoch })
    }
}

/// Video codec carried in a [`StreamHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Codec {
    /// H.264/AVC; payloads are Annex B access units.
    H264,
}

/// Audio codec configuration, when the stream carries audio.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudioConfig {
    /// AAC `AudioSpecificConfig` (ISO/IEC 14496-3), from the first ADTS header.
    pub asc: Vec<u8>,
    pub sample_rate: u32,
    pub channels: u8,
}

/// Codec configuration carried directly in [`StreamSession`]. Watchers
/// validate it before building an fMP4 initialization segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamHeader {
    pub codec: Codec,
    /// H.264 SPS NAL bytes (starting at the NAL header byte, no start code).
    pub sps: Vec<u8>,
    /// H.264 PPS NAL bytes (starting at the NAL header byte, no start code).
    pub pps: Vec<u8>,
    /// Nominal frames (access units) per second.
    pub fps: u32,
    /// Audio configuration; `None` for video-only streams.
    pub audio: Option<AudioConfig>,
}

impl StreamHeader {
    /// Rejects unsupported or inconsistent codec settings before playback.
    ///
    /// # Errors
    /// Returns [`FrameError::Codec`] for invalid AVC parameter-set lengths,
    /// frame rates, or unsupported AAC-LC configuration.
    pub fn validate(&self) -> Result<(), FrameError> {
        if !(1..=240).contains(&self.fps)
            || !(4..=65535).contains(&self.sps.len())
            || self.sps[0] & 31 != 7
            || self.pps.is_empty()
            || self.pps.len() > 65535
            || self.pps[0] & 31 != 8
        {
            return Err(FrameError::Codec);
        }
        if let Some(audio) = &self.audio {
            const RATES: [u32; 13] = [
                96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000,
                7350,
            ];
            let [a, b] = audio.asc.as_slice() else {
                return Err(FrameError::Codec);
            };
            let index = usize::from(((a & 7) << 1) | (b >> 7));
            let channel_config = (b >> 3) & 15;
            let channels = if channel_config == 7 {
                8
            } else {
                channel_config
            };
            if audio.sample_rate > 65535
                || a >> 3 != 2
                || b & 7 != 0
                || channel_config == 0
                || channel_config > 7
                || RATES.get(index) != Some(&audio.sample_rate)
                || audio.channels != channels
            {
                return Err(FrameError::Codec);
            }
        }
        Ok(())
    }
}

/// Subscription response. Epoch zero is reserved for requesting the latest session.
/// `None` identifies a synthetic stream; codec settings are serialized only once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamSession {
    pub root: EndpointId,
    pub epoch: u64,
    pub header: Option<StreamHeader>,
}

impl StreamSession {
    /// Serializes the session for the subscription handshake.
    ///
    /// # Errors
    /// Returns a serialization error if postcard cannot encode the session.
    pub fn encode(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_stdvec(self)
    }

    /// Decodes a session. Callers must validate the root, epoch and codec settings.
    ///
    /// # Errors
    /// Returns a serialization error for malformed input.
    pub fn decode(bytes: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// Errors from frame (de)coding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// The buffer does not yet hold a complete header or frame.
    Incomplete,
    /// The announced payload length exceeds [`MAX_FRAME_LEN`].
    TooLong { len: usize },
    /// Trailing bytes after the end of the frame.
    Trailing { len: usize },
    /// The bytes are not valid (e.g. an invalid public key).
    Codec,
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Incomplete => write!(f, "incomplete frame"),
            Self::TooLong { len } => write!(f, "payload length {len} exceeds {MAX_FRAME_LEN}"),
            Self::Trailing { len } => write!(f, "{len} trailing bytes after frame"),
            Self::Codec => write!(f, "frame codec error"),
        }
    }
}

impl std::error::Error for FrameError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_roundtrip() {
        for stream in [Stream::Video, Stream::Audio] {
            let frame = Frame {
                seq: 7,
                timestamp_ms: 1_234_567,
                stream,
                payload: Bytes::from(vec![0xAB; 3000]),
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

    #[test]
    fn unknown_stream_tag_is_rejected() {
        let mut wire = Frame {
            seq: 0,
            timestamp_ms: 0,
            stream: Stream::Video,
            payload: Bytes::new(),
        }
        .encode()
        .to_vec();
        wire[20] = 9; // stream byte
        assert_eq!(Frame::decode(Bytes::from(wire)), Err(FrameError::Codec));
    }

    #[test]
    fn oversized_payload_len_is_rejected_before_trust() {
        let mut wire = Frame {
            seq: 0,
            timestamp_ms: 0,
            stream: Stream::Video,
            payload: Bytes::new(),
        }
        .encode()
        .to_vec();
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
            root: iroh_base::SecretKey::generate().public(),
            epoch: 42,
        };
        let wire = header.encode();
        let decoded = Subscribe::decode(&wire).unwrap();
        assert_eq!(decoded, header);
        assert_eq!(
            Subscribe::decode(&wire[..SUBSCRIBE_LEN - 1]),
            Err(FrameError::Incomplete)
        );
    }
}
