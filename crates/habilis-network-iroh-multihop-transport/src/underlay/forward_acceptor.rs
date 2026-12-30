use std::sync::{Arc, Mutex};
use std::time::Duration;

use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler};

use crate::app_id::UnderlayId;
use crate::cell;

use super::forwarder::Forwarder;
use super::inbound_guard::{InboundGuard, Verdict};
use super::{GateRole, LOG_TARGET, RelayGate};

use iroh::endpoint;
use n0_future::task;
use n0_future::time::Instant;

/// The code of a close of a connection whose cells this node refused.
const REFUSED_CELLS: u32 = 1;

/// What the streams of 1 accepted connection share.
struct InboundGate {
    gate: RelayGate,
    guard: InboundGuard,
}

/// The line of a close. It says how often a connection needs this repair, so a release build must show it. The
/// release filter shows the pinned subsystems of the engine only, and `lookup` is the one of the connection lines.
pub(super) fn log_close(upstream: UnderlayId, refused: u64, lasted: Duration) {
    tracing::info!(
        target: "habilis_network::lookup",
        neighbor = ?upstream,
        refused,
        ?lasted,
        "multihop forwarder closes a connection: it refused each cell of it"
    );
}

/// The `FORWARD_ALPN` accept side: read cells off each incoming uni-stream and
/// hand them to the [`Forwarder`].
#[derive(Debug, Clone)]
pub(crate) struct ForwardAcceptor {
    // the accept loop and the handle share the forwarder
    forwarder: Arc<Forwarder>,
}

impl ForwardAcceptor {
    // the accept loop and the handle share the forwarder
    pub(crate) fn new(forwarder: Arc<Forwarder>) -> Self {
        Self { forwarder }
    }

    async fn read_loop(
        self,
        upstream: UnderlayId,
        connection: Connection,
        // the accept loop and its connections share the gate
        inbound: Arc<Mutex<InboundGate>>,
        mut recv: endpoint::RecvStream,
    ) {
        loop {
            let cell = match cell::read_cell(&mut recv).await {
                Ok(Some(cell)) => cell,
                Ok(None) => break,
                Err(error) => {
                    tracing::debug!(
                        target: LOG_TARGET,
                        neighbor = ?upstream,
                        error = %format_args!("{error:#}"),
                        "multihop forwarder stops reading a stream"
                    );
                    break;
                }
            };
            let (admitted, verdict) = {
                let mut inbound = inbound.lock().expect("relay gate poisoned");
                let admitted = inbound.gate.admits(&connection);
                (admitted, inbound.guard.note(Instant::now(), admitted))
            };
            if admitted {
                self.forwarder.handle_cell(cell, upstream);
            } else {
                self.forwarder.note_inbound_refusal(upstream, &connection);
            }
            if let Verdict::Close { refused, lasted } = verdict {
                log_close(upstream, refused, lasted);
                connection.close(REFUSED_CELLS.into(), b"multihop: cells refused");
                break;
            }
        }
    }
}

impl ProtocolHandler for ForwardAcceptor {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        // The peer's QUIC-TLS identity: the one thing about a cell's origin its
        // sender cannot choose, and constant across every stream on this
        // connection. Every cell that arrives here is checked against it.
        let upstream = UnderlayId::new(connection.remote_id());
        // the accept loop and its connections share the gate
        let inbound = Arc::new(Mutex::new(InboundGate {
            gate: RelayGate::new(
                self.forwarder.rule.allow_relay,
                self.forwarder.underlay.id(),
                GateRole::Inbound,
            ),
            guard: InboundGuard::new(
                self.forwarder.rule.close_after,
                self.forwarder.rule.close_gap_limit,
            ),
        }));
        // Loop ends when the upstream hop closes the connection: normal teardown.
        while let Ok(recv) = connection.accept_uni().await {
            task::spawn(self.clone().read_loop(
                upstream,
                connection.clone(),
                Arc::clone(&inbound),
                recv,
            ));
        }
        Ok(())
    }
}
