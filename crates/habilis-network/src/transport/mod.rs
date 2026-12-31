//! Everything that moves bytes for the mesh, on either plane:
//!
//! - [`deliver`] — the single cross-plane send decision: a broadcast rides
//!   gossip, a directed message goes over the **unicast** point-to-point QUIC
//!   channel only (`send`). [`deliver_in_background`] takes the same decision but
//!   never waits on a dial, for callers on the event loop.
//! - The unicast plane machinery: the per-peer connection pool (`pool`) and
//!   the inbound acceptor (`accept`). Distinct from `link` (a gossip
//!   active-view neighbor) and from `Reach::Direct` (a gossip-overlay
//!   concept): a unicast connection is a real client/server QUIC link this
//!   node opens to one peer's endpoint, on its own ALPN, off the
//!   gossip flood.
//! - [`MeshSender`] — the gossip broadcast handle (`sender`).
//! - `ipc` — the unix-socket / named-pipe listener used by the CLI's `msg`
//!   and `poll` subcommands to talk to a running `create` or `join` daemon.
//!   (The MCP stdio server is a separate, consumer-side path.)
//!
//! Inbound unicast frames are funnelled into the *same* validation+dispatch
//! path as gossip (`gossip::ingest`), so signature-verify, the mesh gate, and
//! cross-transport dedup are identical on both planes.

use tokio::sync::oneshot;
mod acknowledgement;
mod admission;
mod backoff_ladder;
pub(crate) mod ceiling;
mod chunk_acceptor;
mod direct_only_gossip;
mod endpoint_claim;
mod frame_length;
pub(crate) mod graft_backoff;
#[cfg(feature = "host")]
pub(crate) mod ipc;
pub(crate) mod outbox;
pub(crate) mod payload_path;
mod peer_quotas;
mod pool;
pub(crate) mod probe;
pub(crate) mod proven_endpoints;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub(crate) mod redial;
mod unicast_acceptor;
#[cfg(test)]
mod wire_vectors;
// The JSEP exchange that fills `lookup::TransportHandles::webrtc`. Portable:
// a browser peer negotiates with a CLI peer over the same envelope, and only
// the backend behind it differs.
pub(crate) mod webrtc;
// The `WebRTC` leg of the multihop underlay: built with the `multihop` feature.
#[cfg(feature = "multihop")]
pub(crate) mod underlay_webrtc;

/// Messages flowing from the IPC listener to the event loop, generic over the
/// app's command type `C`: the command, plus the channel the loop sends its raw
/// JSON response back on.
///
/// Deliberately declared out here rather than inside the host-gated [`ipc`]
/// module. It is a plain tuple with nothing host-specific in it, and keeping it
/// portable is what lets the event loop's IPC `select!` arm compile everywhere
/// and simply never fire — a browser binds no socket, so its receiver is always
/// `None`. Only the socket *server* needs `interprocess`.
pub(crate) type IpcMessage<Cmd> = (Cmd, oneshot::Sender<String>);
mod mesh_sender;
mod send;
mod send_room;

#[cfg(test)]
pub(crate) use admission::Sessions;
pub use admission::SignalAdmission;
pub(crate) use admission::{ANSWER_HOLDS, AdmissionGuard, BeaconBegun, LedgerView, RoundEpoch};
pub(crate) use chunk_acceptor::{CHUNKS_ALPN, ChunkAcceptor, ChunkAsk};
pub(crate) use direct_only_gossip::DirectOnlyGossip;
pub use mesh_sender::MeshSender;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub(crate) use outbox::Resend;
#[cfg(feature = "blob")]
pub(crate) use payload_path::{PROBE_DEADLINE, refuse_relayed};
pub(crate) use payload_path::{PathGate, PayloadPath, RELAY_REFUSED, payload_allowed_on};
pub use pool::LONGEST_SEND_CALL;
pub(crate) use pool::UnicastPool;
#[cfg(any(test, all(feature = "iroh-test-utils", not(target_arch = "wasm32"))))]
pub(crate) use send::resolve;
pub use send::{
    Delivered, Lane, PendingSend, SendError, SendVerdict, deliver, deliver_in_background,
    deliver_to, deliver_to_in_background,
};
pub(crate) use send::{
    ask_lane, can_unicast, directed_endpoint, lane_for, send_best_effort, send_dialing_back,
};
pub(crate) use send_room::People;
pub use send_room::{SendRoom, SendRoomClosed, SendRoomWatch, StalledPeer};
pub(crate) use unicast_acceptor::{UnicastAcceptor, UnicastFrame};
pub(crate) use webrtc::{IceProfile, MESH_WEBRTC_SIGNAL_ALPN, UdpTransport, WebRtcSignalAcceptor};

/// ALPN for the unicast channel, with its own protocol identity, distinct from `GOSSIP_ALPN` and
/// the application's own bridge ALPN. Version 2 sends each frame on one bidirectional QUIC stream,
/// in two steps: the length and the frame, `HELD` from the receiver, the commit (the finish of the
/// stream of the sender), and the end of the stream of the receiver when its loop took the frame.
/// That end is the acknowledgement.
/// Wire-load-bearing: a node of another version cannot exchange unicast frames with this one, so
/// it moves only with a deliberate protocol break.
pub(crate) const UNICAST_ALPN: &[u8] = b"habilis-mesh/unicast/2";

/// `tracing` target for the unicast plane (matches the module path so
/// `EnvFilter` prefix-matching works, e.g. `RUST_LOG=habilis_network::transport=debug`).
pub(crate) const LOG_TARGET: &str = "habilis_network::transport";
