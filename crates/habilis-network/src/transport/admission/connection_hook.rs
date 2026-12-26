//! The hook that admits or refuses a connection at the endpoint.
use std::future::{self, Future};

#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use crate::transport::payload_path;
use crate::transport::{PathGate, direct_only_gossip, probe};

use std::sync::atomic::Ordering;

use iroh::endpoint::{AfterHandshakeOutcome, Connection, EndpointHooks};

use super::SignalAdmission;

use iroh_gossip::net;
/// Reports every connection of the endpoint it is installed on, in or out and
/// on any protocol, to its [`SignalAdmission`], which keeps them under their
/// peer so that it can close and prune them. On a mesh that lets no payload ride
/// the relay it also watches the paths of each connection, and the gossip
/// connections this node dials for the relay policy.
#[derive(Debug, Clone)]
pub struct ConnectionHook {
    pub(crate) admission: SignalAdmission,
}

impl EndpointHooks for ConnectionHook {
    fn after_handshake<'a>(
        &'a self,
        connection: &'a Connection,
    ) -> impl Future<Output = AfterHandshakeOutcome> + Send + 'a {
        self.admission.note_connection(connection);
        #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
        if connection.alpn() == net::GOSSIP_ALPN {
            payload_path::track_gossip_conn(connection);
        }
        let watch_paths = self.admission.watch_paths.load(Ordering::Relaxed);
        if watch_paths && let Some(sink) = self.admission.pair_moved_sink() {
            probe::watch_pair(connection, sink);
        }
        // The accept side watches the gossip connections it holds
        // (`DirectOnlyGossip::accept`). iroh-gossip dials its own, so the
        // watch for those starts here, with the same rule.
        if connection.side().is_client() && watch_paths && connection.alpn() == net::GOSSIP_ALPN {
            direct_only_gossip::watch_relay_policy_and_refusal(
                connection,
                self.admission.path_sink(),
                self.admission.relay_refused_sink(),
                direct_only_gossip::gate_of(PathGate::Table(self.admission.clone())),
            );
        }
        future::ready(AfterHandshakeOutcome::accept())
    }
}
