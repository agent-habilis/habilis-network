//! The mDNS service that an endpoint speaks in.

use iroh_gossip::proto::TopicId;

/// The mDNS service that an endpoint speaks in, when its lookups have mDNS. The nodes of a service answer for each
/// other, so a mesh has a service of its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum LanService {
    /// The service of the endpoints that belong to no mesh, as a blob server and a stream node do.
    #[default]
    NoMesh,
    /// The service of the mesh with this topic.
    Mesh(TopicId),
    /// None at the bind: [`lan_contacts`](super::lan_contacts) opens the service of the mesh on the endpoint of a
    /// member. An injected endpoint can carry more than 1 mesh, and is bound before any of them. With no mesh it
    /// speaks in no service, so nobody finds it through mDNS, and it finds nobody.
    OfTheMember,
}

#[cfg(all(feature = "host", feature = "mdns"))]
impl LanService {
    /// The name of the service, or `None` when the endpoint speaks in none at its bind. DNS-SD takes at most 15
    /// characters. The topic already folds in the name, the config and the password of the mesh, so 2 rooms with the
    /// same name and different passwords have 2 services.
    #[must_use]
    pub(super) fn name(self) -> Option<String> {
        use std::fmt::Write as _;

        use sha2::{Digest as _, Sha256};

        let topic = match self {
            Self::NoMesh => return Some("hn1-no-mesh".to_owned()),
            Self::Mesh(topic) => topic,
            Self::OfTheMember => return None,
        };
        let label = Sha256::new().chain_update(b"habilis-network/lan-service/1");
        let digest = label.chain_update(topic.as_bytes()).finalize();
        let mut name = String::from("hn1");
        for byte in &digest[..6] {
            let _ = write!(name, "{byte:02x}");
        }
        Some(name)
    }
}
