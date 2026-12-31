//! The **gossip subsystem**: the message transport plane. The outbound
//! send plane is `broadcast` (broadcast/buffer, presence/`PeerInfo`,
//! the broadcast stdin path); the inbound plane is [`recv`] (the
//! gossip-event pump, neighbor up/down bookkeeping, the per-message
//! router); the healer is [`heal`], and the backfill of a newcomer is [`backfill`].
//! This module holds the `json_body` helper of the multihop link state, and
//! re-exports the subsystem's public API. Membership/presentation lives
//! in `lifecycle`; this layer never touches the peer roster
//! directly — it calls into `lifecycle::observe` and dispatches by kind.

use habilis_network_util::consts;
use iroh_gossip as proto;
pub(crate) mod app;
pub(crate) mod backfill;
mod body_seal;
mod dial_plan;
pub(crate) mod digest_round;
pub(crate) mod event;
mod first_path;
pub(crate) mod heal;
mod ingest_gate;
pub(crate) mod join_stall;
pub(crate) mod lan;
mod merge_ctx;
pub(crate) mod outstanding_pulls;
mod reclaim_reason;
mod recv;
mod refused;
pub(crate) mod serve_budget;
pub(crate) mod split;
#[cfg(test)]
mod wire_vectors;

#[cfg(feature = "multihop")]
mod json_body;
mod path_summary;

/// Compile-time tripwire: a serialized message up to `MAX_MESSAGE_SIZE` must
/// fit a single iroh-gossip message, with room for gossip's per-message wire
/// overhead (header + `MessageId` + scope + length prefixes, ~80B; 256 leaves
/// margin). If our cap ever reaches gossip's `DEFAULT_MAX_MESSAGE_SIZE`,
/// oversize messages silently fail to propagate (p2panda #628) — so an
/// iroh-gossip bump that lowers the limit under us fails the build here, not
/// in production.
///
/// It lives in this crate rather than beside `MAX_MESSAGE_SIZE` because
/// `habilis-network-protocol` deliberately does not depend on iroh-gossip and so
/// cannot name the constant being checked against.
const _: () = assert!(
    consts::MAX_MESSAGE_SIZE + 256 <= proto::DEFAULT_MAX_MESSAGE_SIZE,
    "MAX_MESSAGE_SIZE leaves too little headroom under iroh-gossip's DEFAULT_MAX_MESSAGE_SIZE"
);

#[cfg(feature = "multihop")]
pub(crate) use json_body::json_body;
#[cfg(any(test, feature = "test-fixtures"))]
pub(crate) use merge_ctx::peer_info_json;
#[cfg(test)]
pub(crate) use merge_ctx::peer_info_seal_key;
pub use merge_ctx::{
    Farewell, MergeCtx, StateMergeParams, app_frame, broadcast_msg, broadcast_state_merge,
    seal_broadcast_body, sealed_body_len_bound, send_app, start_ping_round, unicast_farewell,
};
pub(crate) use merge_ctx::{
    broadcast_peer_info, directed_send_started, send_second_probe, send_tombstones,
};
pub(crate) use path_summary::PathSummary;

pub(crate) use recv::{
    drain_dead_receiver, drain_queued, drop_unconfirmed_links, flush_pending, handle_gossip_event,
    ingest_from, surface_view,
};
