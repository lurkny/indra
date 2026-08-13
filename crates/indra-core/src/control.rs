//! Control plane: one gossip topic carrying tree-management messages.

use iroh_base::EndpointId;
use iroh_gossip::proto::TopicId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Seed string hashed with SHA-256 to derive the control gossip topic id.
pub const CONTROL_TOPIC_SEED: &str = "indra.control.v1";

/// Derives the control-plane gossip [`TopicId`] as `sha256("indra.control.v1")`.
#[must_use]
pub fn control_topic() -> TopicId {
    let digest = Sha256::digest(CONTROL_TOPIC_SEED.as_bytes());
    TopicId::from_bytes(digest.into())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ControlMessage {
    /// A node announces itself and its position in the tree.
    Announce {
        endpoint_id: EndpointId,
        /// Maximum number of children this node will serve.
        capacity: u32,
        /// Hop distance from the stream root.
        depth: u32,
        parent: Option<EndpointId>,
        /// Changes on every heartbeat so gossip does not deduplicate
        /// otherwise-identical announcements.
        heartbeat_nonce: u64,
    },
    /// The root publishes static stream information.
    StreamMeta {
        root: EndpointId,
        /// Bumped on stream restart.
        epoch: u64,
        /// Opaque codec/container header. Receivers need it to decode the stream.
        header: Vec<u8>,
    },
    /// Hint that a node's parent went down. Triggers re-parenting.
    ParentDown {
        /// The endpoint that reports the loss.
        endpoint_id: EndpointId,
        parent: EndpointId,
    },
}

pub fn encode(message: &ControlMessage) -> Result<Vec<u8>, postcard::Error> {
    postcard::to_stdvec(message)
}

pub fn decode(bytes: &[u8]) -> Result<ControlMessage, postcard::Error> {
    postcard::from_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_id_is_stable() {
        assert_eq!(
            control_topic().as_bytes(),
            &[
                0xaf, 0x75, 0x8d, 0xf1, 0x73, 0xd6, 0x39, 0xdb, 0x2a, 0x64, 0x10, 0x0b, 0x21, 0x49,
                0xaa, 0x1b, 0x4d, 0x7f, 0x70, 0xea, 0x0c, 0xa4, 0x64, 0xd8, 0x36, 0x2f, 0x62, 0x6d,
                0x07, 0x78, 0xfb, 0xbc,
            ]
        );
    }

    #[test]
    fn message_roundtrip() {
        let endpoint_id = iroh_base::SecretKey::generate().public();
        let message = ControlMessage::Announce {
            endpoint_id,
            capacity: 8,
            depth: 0,
            parent: None,
            heartbeat_nonce: 42,
        };
        let bytes = encode(&message).unwrap();
        let decoded = decode(&bytes).unwrap();
        assert!(matches!(
            decoded,
            ControlMessage::Announce {
                capacity: 8,
                heartbeat_nonce: 42,
                ..
            }
        ));
    }

    #[test]
    fn heartbeat_nonce_changes_encoded_announcement() {
        let endpoint_id = iroh_base::SecretKey::generate().public();
        let announcement = |heartbeat_nonce| ControlMessage::Announce {
            endpoint_id,
            capacity: 8,
            depth: 0,
            parent: None,
            heartbeat_nonce,
        };

        assert_ne!(
            encode(&announcement(1)).unwrap(),
            encode(&announcement(2)).unwrap()
        );
    }
}
