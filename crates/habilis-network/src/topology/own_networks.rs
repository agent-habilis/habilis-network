//! The addresses that the interfaces of this computer hold now.

use netwatch::interfaces::{Interface, IpNet};
use netwatch::netmon::Monitor;

use super::OwnNet;

/// Watches the interfaces. The operating system says when they change, so a read costs no
/// system call.
#[derive(Debug)]
pub(crate) struct OwnNetworks {
    monitor: Monitor,
}

impl OwnNetworks {
    /// Starts the watch. `None` where the operating system gives none: the node then names the
    /// place of no direct path.
    pub(crate) async fn watch() -> Option<Self> {
        match Monitor::new().await {
            Ok(monitor) => Some(Self { monitor }),
            Err(error) => {
                tracing::debug!(target: "habilis_network::transport", %error, "no interface watch");
                None
            }
        }
    }

    /// The addresses of the interfaces that are up.
    pub(crate) fn read(&self) -> Vec<OwnNet> {
        use iroh::Watcher as _;

        let state = self.monitor.interface_state().get();
        let up = state
            .interfaces
            .values()
            .filter(|interface| interface.is_up());
        up.flat_map(Interface::addrs)
            .map(|network| own_net(&network))
            .collect()
    }
}

fn own_net(network: &IpNet) -> OwnNet {
    match network {
        IpNet::V4(net) => OwnNet::new(net.addr().into(), net.prefix_len()),
        IpNet::V6 { net, .. } => OwnNet::new(net.addr().into(), net.prefix_len()),
    }
}
