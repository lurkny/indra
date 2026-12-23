//! Wire types and routing rules for Indra, a peer-to-peer video streaming system.
//!
//! - [`control`] defines the gossip topic and messages for each stream.
//! - [`stream`] encodes and decodes subscriptions, sessions, and media frames.
//! - [`tree`] tracks candidates and selects a parent for a watcher.

#![deny(missing_docs)]

pub mod control;
pub mod stream;
pub mod tree;

/// Application protocol identifier for Indra media connections.
pub const STREAM_ALPN: &[u8] = b"/indra/stream/1";
