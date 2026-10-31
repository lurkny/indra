//! Control plane: one gossip topic carrying tree-management messages.

use iroh_base::EndpointId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Seed string hashed with SHA-256 to derive the control gossip topic id.
pub const CONTROL_TOPIC_SEED: &str = "indra.control.v1";

/// Derives the control-plane gossip topic identifier as a domain-separated hash of the root identity.
#[must_use]
pub fn control_topic(root: &EndpointId) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(CONTROL_TOPIC_SEED.as_bytes());
    hash.update(root.as_bytes());
    let digest = hash.finalize();
    digest.into()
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
    fn topics_are_stable_and_isolated_by_root() {
        let a = iroh_base::SecretKey::from_bytes(&[1; 32]).public();
        let b = iroh_base::SecretKey::from_bytes(&[2; 32]).public();
        assert_eq!(control_topic(&a), control_topic(&a));
        assert_ne!(control_topic(&a), control_topic(&b));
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
