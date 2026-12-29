// Later tasks use the mesh's settings.
#[allow(dead_code)]
mod config;
// Later tasks use the mesh's keys.
#[allow(dead_code)]
mod keys;
// Later tasks send and receive the wire messages.
#[allow(dead_code)]
pub(crate) mod wire;
// Later tasks run links over peer sockets.
#[allow(dead_code)]
mod socket;
// Later tasks authenticate links with the handshake.
#[allow(dead_code)]
mod handshake;

use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// A mesh node's identity: 32 random hex characters, new on every start.
#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub(crate) struct NodeId(Arc<str>);

#[allow(dead_code)]
impl NodeId {
    pub(crate) fn random() -> NodeId {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).expect("the operating system's random number generator is unavailable");
        NodeId(hex::encode(bytes).into())
    }
}

impl From<String> for NodeId {
    fn from(id: String) -> NodeId {
        NodeId(id.into())
    }
}

impl From<NodeId> for String {
    fn from(id: NodeId) -> String {
        id.0.to_string()
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
