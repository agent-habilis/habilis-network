//! The place of a probe.

use iroh::EndpointId;

use super::registration::Registration;

/// The leave to probe one peer, from `UnicastPool::probe_place`: the registration of the dial, with the unit of the
/// ceiling that the dial reserved. `UnicastPool::probe_from` needs it, so a pass starts no more probes than the node
/// has free units. The registration gives the unit back when it drops, so a task that ends before its dial does too.
#[must_use]
pub(crate) struct ProbePlace {
    pub(in crate::transport::pool) eid: EndpointId,
    pub(in crate::transport::pool) registration: Registration,
}
