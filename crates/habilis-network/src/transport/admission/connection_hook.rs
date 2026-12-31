//! The hook that admits or refuses a connection at the endpoint.

#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use crate::transport::payload_path;
use crate::transport::payload_path::{
    GOSSIP_RELAY_REFUSED_CODE, PROBE_DEADLINE, refuse_unless_direct_in,
};
use crate::transport::{PathGate, PayloadPath, direct_only_gossip};

use std::sync::atomic::Ordering;

use iroh::endpoint::{AfterHandshakeOutcome, Connection, EndpointHooks};

use super::SignalAdmission;

use iroh_gossip as net;
/// Reports every connection of the endpoint it is installed on, in or out and
/// on any protocol, to its [`SignalAdmission`], which keeps them under their
/// peer so that it can close and prune them. It also keeps the relay policy on
/// the gossip connections this node dials.
#[derive(Debug, Clone)]
pub struct ConnectionHook {
    pub(crate) admission: SignalAdmission,
}

impl EndpointHooks for ConnectionHook {
    async fn after_handshake<'a>(&'a self, connection: &'a Connection) -> AfterHandshakeOutcome {
        self.admission.note_connection(connection);
        #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
        if connection.alpn() == net::ALPN {
            payload_path::track_gossip_conn(connection);
        }
        // The accept side watches the gossip connections it holds
        // (`DirectOnlyGossip::accept`). iroh-gossip dials its own, so the
        // same rule starts here: the connect returns to iroh-gossip only once
        // the gate admits the connection, or it is closed. Nothing is written
        // on it before that. The outcome stays `accept` for a closed one, so a
        // dial that the far end refused reads as a link that ended.
        if connection.side().is_client()
            && self.admission.watch_dialed_gossip.load(Ordering::Relaxed)
            && connection.alpn() == net::ALPN
        {
            let gate = PathGate::Table(self.admission.clone());
            direct_only_gossip::watch_relay_policy_and_refusal(
                connection,
                self.admission.path_sink(),
                self.admission.relay_refused_sink(),
                direct_only_gossip::gate_of(gate.clone()),
            );
            refuse_unless_direct_in(
                connection,
                PayloadPath::DirectOnly,
                PROBE_DEADLINE,
                GOSSIP_RELAY_REFUSED_CODE,
                &gate,
            )
            .await;
        }
        AfterHandshakeOutcome::accept()
    }
}
