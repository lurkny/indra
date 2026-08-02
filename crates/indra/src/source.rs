//! Frame sources for the host role.
//!
//! [`FrameSource`] abstracts where media frames come from; for M2 the only
//! implementation is [`SyntheticSource`], which generates patterned bytes so
//! receivers can verify seq continuity and payload integrity. Real capture
//! plugs in later behind the same trait.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use indra_core::stream::Frame;

/// Produces media frames for distribution.
pub trait FrameSource {
    /// Returns the next frame.
    fn next_frame(&mut self) -> Frame;

    /// How often [`Self::next_frame`] should be called.
    fn interval(&self) -> Duration;
}

/// Generates one patterned frame per interval.
///
/// The payload is a deterministic function of `seq`, so receivers can verify
/// integrity with [`verify_synthetic_payload`].
pub struct SyntheticSource {
    interval: Duration,
    payload_len: usize,
    seq: u64,
}

impl SyntheticSource {
    /// Creates a source producing frames of `payload_len` bytes every `interval`.
    pub fn new(interval: Duration, payload_len: usize) -> Self {
        Self {
            interval,
            payload_len,
            seq: 0,
        }
    }
}

impl FrameSource for SyntheticSource {
    fn next_frame(&mut self) -> Frame {
        let seq = self.seq;
        self.seq += 1;
        Frame {
            seq,
            timestamp_ms: now_ms(),
            stream: indra_core::stream::Stream::Video,
            payload: synthetic_payload(seq, self.payload_len),
        }
    }

    fn interval(&self) -> Duration {
        self.interval
    }
}

/// Deterministic patterned payload derived from `seq`, built directly in a
/// `BytesMut` (no intermediate `Vec`).
pub fn synthetic_payload(seq: u64, len: usize) -> Bytes {
    let mut payload = BytesMut::with_capacity(len);
    payload.resize(len, 0);
    for (i, byte) in payload.iter_mut().enumerate() {
        *byte = pattern_byte(seq, i);
    }
    payload.freeze()
}

/// Checks `payload` against the expected pattern for `seq`.
pub fn verify_synthetic_payload(seq: u64, payload: &[u8]) -> bool {
    payload
        .iter()
        .enumerate()
        .all(|(i, &b)| b == pattern_byte(seq, i))
}

fn pattern_byte(seq: u64, i: usize) -> u8 {
    (seq.wrapping_mul(31).wrapping_add(i as u64) % 251) as u8
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seq_increments_from_zero() {
        let mut source = SyntheticSource::new(Duration::from_millis(100), 1024);
        for expected in 0..10 {
            assert_eq!(source.next_frame().seq, expected);
        }
    }

    #[test]
    fn payload_integrity_roundtrip() {
        let mut source = SyntheticSource::new(Duration::from_millis(100), 2048);
        for _ in 0..10 {
            let frame = source.next_frame();
            assert_eq!(frame.payload.len(), 2048);
            assert!(verify_synthetic_payload(frame.seq, &frame.payload));
        }
    }

    #[test]
    fn pattern_detects_corruption_and_wrong_seq() {
        let payload = synthetic_payload(5, 1024);
        assert!(verify_synthetic_payload(5, &payload));
        assert!(!verify_synthetic_payload(6, &payload));

        let mut corrupted = payload.to_vec();
        corrupted[100] ^= 0xFF;
        assert!(!verify_synthetic_payload(5, &corrupted));
    }

    #[test]
    fn timestamps_are_monotonic() {
        let mut source = SyntheticSource::new(Duration::from_millis(100), 16);
        let mut last = 0;
        for _ in 0..5 {
            let frame = source.next_frame();
            assert!(frame.timestamp_ms >= last);
            last = frame.timestamp_ms;
        }
    }
}
