//! Probe, then graft: on a mesh whose relay is lookup only, a peer joins our
//! gossip overlay only once a direct path to it is proven.
//!
//! iroh opens the first connection to a peer behind NAT over the relay and
//! punches a direct path *inside* it; a gossip link opened on that connection
//! would carry every frame relayed until the punch lands — and, for a `WebRTC`
//! peer, for the life of the link, since a custom-transport path is never
//! added to a live connection. So the graft waits: an IP peer is probed with
//! the unicast pool's own connection until iroh selects a non-relay path, a
//! browser peer until its `WebRTC` session is attached. Both bounded — a
//! peer that never proves a direct path stays `RelayOnly`, retried on the
//! alive tick, and is never grafted through the relay.
mod candidacy;
mod direct_outcome;
mod graft_request;
mod grafts;
mod kinds;
mod lanes;
mod nudge_addrs;
mod pair_moved;
mod pair_to_climb;
mod path_action;
mod path_change;
pub(crate) use path_change::NO_PATH_GRACE;
mod path_kind;
mod path_watches;
mod regraft;
mod relay_refused;
mod step;
mod watchers;
pub(crate) use direct_outcome::{DirectOutcome, PathNews};
pub(crate) use graft_request::graft_request;
#[cfg(test)]
pub(crate) use graft_request::{GraftRequest, GraftTarget};
pub(crate) use grafts::{
    Ensured, ensure_direct, ensure_direct_from, graft_proven, on_outcome, request_graft,
    retry_direct, would_probe,
};
pub(crate) use kinds::{any_not_ip, best_kind, pair_kind, selected_kind};
#[cfg(test)]
pub(crate) use lanes::is_lane_offer;
#[cfg(feature = "multihop")]
pub(crate) use lanes::{lane_pick, order_offers};
pub(crate) use lanes::{plan_lane_offers, top_up_lane_offers};
pub(crate) use nudge_addrs::NudgeAddrs;
pub(crate) use pair_moved::{PairMoved, on_pair_moved, watch_pair};
pub(crate) use path_action::path_action;
pub(crate) use path_change::PathChange;
pub(crate) use path_kind::PathKind;
pub(crate) use path_watches::PathWatches;
pub(crate) use regraft::{refill_isolated, regraft_due};
pub(crate) use relay_refused::{RefusalEffect, RelayRefused, is_relay_refusal, on_relay_refused};
pub(crate) use step::step;
pub(crate) use watchers::{
    ensure_watchers, mark_proven, nudge_climbing_pairs, nudge_known, nudge_webrtc_riders,
    on_path_change, open_lane_after_proof, prove_by_route, prove_routed_pairs, route_to,
};
