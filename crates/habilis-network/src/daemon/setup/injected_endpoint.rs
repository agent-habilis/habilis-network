use anyhow::Result;

use crate::daemon::setup_error::SetupError;
use iroh::Endpoint;

use crate::protocol::meshes::LookupOpts;

use crate::{lookup, transport};
use std::fmt;
/// An endpoint the caller already built, shared with the mesh.
///
/// Lets one process run an application protocol and a mesh node on **one**
/// identity instead of two. Without it a process that does both appears on the
/// network as two unrelated peers — which, among other things, makes any
/// per-peer count wrong: the same machine is reachable twice and there is
/// nothing to deduplicate on.
///
/// The fields are private, so [`InjectedEndpoint::bind`] is the only way to make
/// one. It installs the transports and binds the endpoint in one step, and the
/// connection hook reports to the admission table that it makes. The mesh checks
/// the rest when it is set up, because only then is the mesh known. The
/// `LookupOpts` given to `bind` must also match the ones the mesh id derives, or
/// the relay-direct rendezvous dial has no rung to ride.
///
/// A literal does not compile outside this module:
///
/// ```compile_fail,E0451
/// # use habilis_network::runtime::InjectedEndpoint;
/// # fn literal() -> InjectedEndpoint {
/// InjectedEndpoint { ..todo!() }
/// # }
/// ```
///
/// The constructor is the one that compiles:
///
/// ```no_run
/// # use habilis_network::net::TransportHandles;
/// # use habilis_network::runtime::InjectedEndpoint;
/// # use habilis_network::protocol::meshes::LookupOpts;
/// # async fn build() -> anyhow::Result<InjectedEndpoint> {
/// let secret = habilis_network::iroh::SecretKey::from_bytes(&[1; 32]);
/// InjectedEndpoint::bind(
///     &LookupOpts::loopback(),
///     secret,
///     Vec::new(),
///     TransportHandles::default(),
///     64,
/// )
/// .await
/// .map_err(anyhow::Error::from)
/// # }
/// ```
#[derive(Clone)]
pub struct InjectedEndpoint {
    pub(super) endpoint: Endpoint,
    pub(super) webrtc: habilis_network_iroh_webrtc_transport::WebRtcHandle,
    /// The multi-hop handle the endpoint was built with. `None` leaves this
    /// node without multi-hop, whatever the mesh policy allows: a transport
    /// cannot be added to an endpoint that is already bound. Only the host branch of
    /// `build_member_endpoint` reads it, so a browser build does not keep it.
    #[cfg(all(feature = "multihop", feature = "host"))]
    pub(super) multihop: Option<habilis_network_iroh_multihop_transport::MultihopHandle>,
    /// The admission table the endpoint's connection hook reports to. The mesh
    /// enforces its direct-peer cap on this table, so a table made elsewhere would
    /// get no report from the hook.
    pub(super) admission: transport::SignalAdmission,
    /// Whether the endpoint chooses its home from 2 relays or more.
    pub(super) chooses_home: bool,
    /// Whether the endpoint was bound with UDP. A mesh set up on one that was not runs as a
    /// node without UDP, whatever its own options say.
    pub(super) udp: bool,
}

impl InjectedEndpoint {
    /// Binds an endpoint on `secret` with the transports of `transports`, and
    /// makes the admission table that its connection hook reports to.
    ///
    /// The keys of the handles are checked before anything is bound, so a
    /// refused handle is not spent on an endpoint. `max_connections` is the ceiling of
    /// direct connections, as in [`SetupParams::max_connections`](super::SetupParams::max_connections).
    ///
    /// The mDNS switch of `lookups` has no effect here. Each mesh that the endpoint joins has its own mDNS service, and
    /// the lookups of that mesh decide if its member speaks on the LAN.
    ///
    /// # Errors
    /// `max_connections` is below the minimum, `0` too. `transports` has no `WebRTC` handle, or it already has an admission table
    /// (this method makes the one). A handle was made from a key other than the one
    /// that `secret` derives, or the endpoint does not bind.
    pub async fn bind(
        lookups: &LookupOpts,
        secret: iroh::SecretKey,
        alpns: Vec<Vec<u8>>,
        transports: lookup::TransportHandles,
        max_connections: usize,
    ) -> Result<Self, SetupError> {
        super::check_max_connections(max_connections)?;
        Self::bind_checked(lookups, secret, alpns, transports, max_connections)
            .await
            .map_err(SetupError::internal)
    }

    pub(super) async fn bind_checked(
        lookups: &LookupOpts,
        secret: iroh::SecretKey,
        alpns: Vec<Vec<u8>>,
        mut transports: lookup::TransportHandles,
        max_connections: usize,
    ) -> Result<Self> {
        anyhow::ensure!(
            transports.admission.is_none(),
            "an injected endpoint makes its own admission table: pass `max_connections`, not a table"
        );
        let webrtc = transports
            .webrtc
            .clone()
            .ok_or_else(|| anyhow::anyhow!("an injected endpoint needs a WebRTC transport"))?;
        let bound = secret.public();
        super::check_webrtc_key(bound, &webrtc)?;
        #[cfg(feature = "multihop")]
        super::check_hop_key(bound, transports.multihop.as_ref())?;
        // With a choice of relays the endpoint has no home right after the bind, so its address
        // cannot say yet that it has a relay.
        let chooses_home = lookup::relay_list(&lookups.relay_lookup).nth(1).is_some();
        let udp = transports.options.udp;
        let admission = transport::SignalAdmission::new(max_connections);
        transports.admission = Some(admission.clone());
        #[cfg(all(feature = "multihop", feature = "host"))]
        let multihop = transports.multihop.clone();
        // Each mesh of the endpoint opens its own LAN service on it.
        transports.lan_service = lookup::LanService::OfTheMember;
        let endpoint =
            lookup::build_endpoint(lookups, Some(secret), None, alpns, transports).await?;
        Ok(Self {
            endpoint,
            webrtc,
            #[cfg(all(feature = "multihop", feature = "host"))]
            multihop,
            admission,
            chooses_home,
            udp,
        })
    }
}

impl fmt::Debug for InjectedEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InjectedEndpoint")
            .field("id", &self.endpoint.id())
            .finish_non_exhaustive()
    }
}
