//! Core wire types and protocol constants for indra, a p2p live-video
//! distribution system built on iroh.
//!
//! - [`control`]: control-plane gossip topic derivation and message types.
//! - [`stream`]: data-plane stream protocol (subscribe header, frames, framing).
//! - [`tree`]: parent-candidate tracking and parent selection.

pub mod control;
pub mod stream;
pub mod tree;

/// ALPN for the indra data-plane stream protocol.
pub const STREAM_ALPN: &[u8] = b"/indra/stream/1";
