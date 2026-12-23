//! Each stream uses one gossip topic to announce routes and report lost parents.

use iroh_base::EndpointId;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

/// Prefix for the hash that identifies the control topic.
pub const CONTROL_TOPIC_SEED: &str = "indra.control.v1";

/// Derives the control topic from [`CONTROL_TOPIC_SEED`] and the root's public key.
#[must_use]
pub fn control_topic(root: &EndpointId) -> [u8; 32] {
    use sha2::Digest as _;

    let mut hash = Sha256::new();
    hash.update(CONTROL_TOPIC_SEED.as_bytes());
    hash.update(root.as_bytes());
    hash.finalize().into()
}

/// A topology update on the stream's control topic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControlMessage {
    /// A node announces itself and its position in the tree.
    Announce {
        /// The node that sent the announcement.
        endpoint_id: EndpointId,
        /// Number of additional children this node can serve.
        capacity: u32,
        /// Hop distance from the stream root.
        depth: u32,
        /// Current upstream node, if connected. The root has no parent.
        parent: Option<EndpointId>,
        /// Changes on every heartbeat so gossip does not deduplicate
        /// otherwise-identical announcements.
        heartbeat_nonce: u64,
    },
    /// A node lost its connection to its parent.
    ParentDown {
        /// The endpoint that reports the loss.
        endpoint_id: EndpointId,
        /// The former parent.
        parent: EndpointId,
    },
}

/// Encodes one topology update for broadcast.
///
/// # Errors
///
/// Returns the serialization error if postcard cannot encode the message.
pub fn encode(message: &ControlMessage) -> Result<Vec<u8>, postcard::Error> {
    postcard::to_stdvec(message)
}

/// Decodes a topology update from a gossip message.
///
/// # Errors
///
/// Returns the deserialization error if the bytes do not contain a valid update.
pub fn decode(bytes: &[u8]) -> Result<ControlMessage, postcard::Error> {
    postcard::from_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use iroh_base::SecretKey;

    use super::*;

    #[test]
    fn topics_are_stable_and_isolated_by_root() {
        let a = SecretKey::from_bytes(&[1; 32]).public();
        let b = SecretKey::from_bytes(&[2; 32]).public();
        assert_eq!(control_topic(&a), control_topic(&a));
        assert_ne!(control_topic(&a), control_topic(&b));
    }

    #[test]
    fn message_roundtrip() {
        let endpoint_id = SecretKey::generate().public();
        let parent = SecretKey::generate().public();
        for message in [
            ControlMessage::Announce {
                endpoint_id,
                capacity: 8,
                depth: 1,
                parent: Some(parent),
                heartbeat_nonce: 42,
            },
            ControlMessage::ParentDown {
                endpoint_id,
                parent,
            },
        ] {
            let bytes = encode(&message).unwrap();
            assert_eq!(decode(&bytes).unwrap(), message);
        }
    }

    #[test]
    fn heartbeat_nonce_changes_encoded_announcement() {
        let endpoint_id = SecretKey::generate().public();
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
