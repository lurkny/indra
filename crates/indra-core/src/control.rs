//! Control plane: one gossip topic carrying tree-management messages.

use iroh_base::EndpointId;
use iroh_gossip::proto::TopicId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Seed string hashed with SHA-256 to derive the control gossip topic id.
pub const CONTROL_TOPIC_SEED: &str = "indra.control.v0";

/// Derives the control-plane gossip [`TopicId`] as `sha256("indra.control.v0")`.
pub fn control_topic() -> TopicId {
    let digest = Sha256::digest(CONTROL_TOPIC_SEED.as_bytes());
    TopicId::from_bytes(digest.into())
}

/// Messages exchanged on the control gossip topic.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ControlMessage {
    /// A node announces itself and its position in the distribution tree.
    Announce {
        /// The announcing endpoint.
        endpoint_id: EndpointId,
        /// How many children this node is willing to serve.
        capacity: u32,
        /// Hop distance from the stream root.
        depth: u32,
        /// Current parent in the tree, if any.
        parent: Option<EndpointId>,
    },
    /// The root publishes static information about the stream.
    StreamMeta {
        /// The stream root (source) endpoint.
        root: EndpointId,
        /// Stream epoch, bumped on stream restart.
        epoch: u64,
        /// Opaque codec/container header needed to decode the stream.
        header: Vec<u8>,
    },
    /// Hint that a node's parent went down, prompting re-parenting.
    ParentDown {
        /// The endpoint reporting the loss.
        endpoint_id: EndpointId,
        /// The parent that is considered down.
        parent: EndpointId,
    },
}

/// Encodes a control message for broadcast on the gossip topic.
pub fn encode(message: &ControlMessage) -> Result<Vec<u8>, postcard::Error> {
    postcard::to_stdvec(message)
}

/// Decodes a control message received from the gossip topic.
pub fn decode(bytes: &[u8]) -> Result<ControlMessage, postcard::Error> {
    postcard::from_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_id_is_stable() {
        assert_eq!(control_topic(), control_topic());
        assert_eq!(control_topic().as_bytes().len(), 32);
    }

    #[test]
    fn message_roundtrip() {
        let endpoint_id = iroh_base::SecretKey::generate().public();
        let message = ControlMessage::Announce {
            endpoint_id,
            capacity: 8,
            depth: 0,
            parent: None,
        };
        let bytes = encode(&message).unwrap();
        let decoded = decode(&bytes).unwrap();
        assert!(matches!(
            decoded,
            ControlMessage::Announce { capacity: 8, .. }
        ));
    }
}
