#[cfg(all(feature = "host", feature = "mdns"))]
use std::collections::HashMap;
#[cfg(not(all(feature = "host", feature = "mdns")))]
use std::convert::Infallible;

#[cfg(all(feature = "host", feature = "mdns"))]
use iroh::EndpointId;
#[cfg(all(feature = "host", feature = "mdns"))]
use iroh::address_lookup::EndpointInfo;
#[cfg(all(feature = "host", feature = "mdns"))]
use tokio::sync::watch;
// Only the `host` loopback bind names a socket address; a browser has no IP
// stack to bind one on.

/// The handle of the mDNS address lookup of an endpoint, kept so that the endpoint can hear the
/// other members of its mesh on the LAN. An uninhabited type where mDNS is not compiled in.
///
/// # Examples
///
/// The mDNS handle finds peers on the local network. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::runtime::MdnsHandle;
///
/// # fn demo(handle: MdnsHandle) {
/// drop(handle);
/// # }
/// ```
#[cfg(all(feature = "host", feature = "mdns"))]
#[derive(Debug, Clone)]
pub struct MdnsHandle {
    pub(super) present: watch::Receiver<Present>,
}

/// The records that are on the LAN now. It holds what the lookup itself holds, and no more: an
/// entry goes when its record expires.
#[cfg(all(feature = "host", feature = "mdns"))]
pub(super) type Present = HashMap<EndpointId, EndpointInfo>;

/// The mDNS handle, when mDNS is not compiled in: no value can exist.
///
/// # Examples
///
/// The mDNS handle finds peers on the local network. Without mDNS compiled in, no value can exist. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::runtime::MdnsHandle;
///
/// # fn demo(handle: MdnsHandle) {
/// drop(handle);
/// # }
/// ```
#[cfg(not(all(feature = "host", feature = "mdns")))]
pub type MdnsHandle = Infallible;
