//! What names the place of the paths to one peer.

use std::net::IpAddr;

use habilis_network_iroh_webrtc_transport::SelectedRemote;
use iroh::endpoint::Path;

use super::kinds;
use super::path_kind::PathKind;
use crate::topology::{OwnNet, PathPlace};

/// What the node knows about where the paths to one peer go.
#[derive(Default)]
pub(crate) struct Places<'own> {
    /// The addresses of the own interfaces, or `None` where the node does not know them.
    pub(crate) own: Option<&'own [OwnNet]>,
    /// Where the `WebRTC` session to the peer sends, when the node knows it.
    pub(crate) session: Option<SelectedRemote>,
}

impl Places<'_> {
    /// The place of the far end of `path`. `None` for a route through other members, and where
    /// the node cannot tell.
    pub(super) fn of(&self, path: &Path<'_>) -> Option<PathPlace> {
        match kinds::kind_of(path) {
            PathKind::Relay => Some(PathPlace::Internet),
            PathKind::Udp => {
                let iroh::TransportAddr::Ip(address) = path.remote_addr() else {
                    return None;
                };
                self.of_address(address.ip())
            }
            PathKind::WebRtc => {
                let session = self.session?;
                if session.is_relayed() {
                    Some(PathPlace::Internet)
                } else {
                    self.of_address(session.address().ip())
                }
            }
            PathKind::Multihop => None,
        }
    }

    fn of_address(&self, remote: IpAddr) -> Option<PathPlace> {
        self.own.map(|own| PathPlace::of(remote, own))
    }
}
