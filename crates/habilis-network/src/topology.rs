//! A read-only snapshot of the connections of a node and of the multihop graph.

mod own_net;
#[cfg(not(target_arch = "wasm32"))]
mod own_networks;
mod path_facts;
mod path_label;
mod path_place;
mod peer_link;
mod peer_link_path;
mod topology_graph;
mod topology_link;
mod topology_snapshot;

pub(crate) use own_net::OwnNet;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use own_networks::OwnNetworks;
pub(crate) use path_facts::{OpenPath, PathFacts};
pub use path_label::PathLabel;
pub use path_place::PathPlace;
pub use peer_link::PeerLink;
pub use peer_link_path::PeerLinkPath;
pub use topology_graph::TopologyGraph;
pub use topology_link::TopologyLink;
pub use topology_snapshot::TopologySnapshot;

#[cfg(test)]
mod wire_vectors;
