//! The **beacon role**: the runtime that co-hosts the rendezvous
//! endpoint — the creator-independent bootstrap anchor.
//!
//! Concept split (see the Concept Glossary in AGENTS.md): *rendezvous*
//! is the seed-derived **identity** (`protocol::crypto`); *beacon*
//! is the **role** a live member plays by binding and serving that
//! identity. This module owns the role; it never derives the identity.
//!
//! A co-hosting member binds a second iroh endpoint to the shared
//! `rendezvous_secret` and glues it into the local mesh via this
//! process's own peer endpoint, so a cold joiner that dials the
//! seed-derived `rendezvous_id` is shuffled into the full mesh.
//!
//! - **Public:** ephemeral port, discoverable by node id via N0 pkarr.
//!   Every member co-hosts permanently; pkarr is last-writer-wins, so
//!   the record always resolves to a recently-live member. Two
//!   `EagerProbed` members can still claim inside each other's probe
//!   window and bind duplicate same-id copies (each capturing its own
//!   bootstrap dial); each holder then asks who serves the id
//!   (`beacon_who`, `holder_contest`) and the pair re-arbitrates, so the
//!   single-co-host invariant holds *eventually*, not at claim time.
//! - **Private:** a deterministic loopback port *ladder* (no
//!   pkarr/DNS). One member per mesh is the beacon, the holder of the
//!   lowest live rung. A member binds the first free rung; on
//!   `AddrInUse` it reads the rung from the answer of a probe task —
//!   *ours* ⇒ the beacon already exists, stay a peer; *foreign* (an
//!   unrelated mesh that derived the same port) ⇒ skip to the next
//!   rung; *no answer* ⇒ wait, and bind the rung only once it has been
//!   silent for the whole reclaim window. A listener that refuses,
//!   closes or fails before a certificate (a busy or closing beacon of
//!   the same mesh) is read as no answer. A rung is *foreign* on a key
//!   that the verifier rejects, on an identity that iroh reads as
//!   another, and on a close that says that the listener serves no
//!   protocol of the dial: the router of a beacon sets its protocols
//!   before its first accept.
//!   So independent private meshes
//!   on one host never hijack each other. A second same-identity
//!   co-host can still stand up when a host is too loaded to answer: a
//!   holder above the first rung yields it on a positive answer of a
//!   lower rung, at the next heal tick, and a holder whose own rung
//!   stops answering sheds it. On the beacon's death its rung frees and
//!   the next heal/reclaim tick re-elects.
//!
//! The rendezvous endpoint never authors app messages; its node id is
//! filtered out of peer-side neighbor handling.

mod ask;
mod beacon_who;
pub(crate) mod claim;
mod contest;
#[cfg(test)]
pub(crate) mod door_tests;
mod doors;
mod held;
mod holder_contest;
mod knock;
mod knock_limits;
mod knocker;
mod later_rungs;
mod lookups;
mod rendezvous;
mod rendezvous_bind;
mod rendezvous_params;
mod rival_probe;
mod rung_ladder;
mod rung_probe;
mod rung_watch;
#[cfg(test)]
mod wire_vectors;
pub(crate) use ask::{Ask, AskOutcome};
pub(crate) use beacon_who::{BEACON_WHO_ALPN, BeaconNumber, BeaconWho, Cause, WhoAnswer, ask_who};
pub(crate) use contest::{Contest, claim_after_probe, releasable};
pub(crate) use doors::{DoorPlan, DoorSite, Doors, SharedKnockLimits};
pub(crate) use held::{Held, Walk, read_busy_rungs, read_ladder, walk_ladder};
pub(crate) use holder_contest::{
    ContestAction, HolderContest, Miss, Newest, how_to_be_newest, log_claim_missed,
    log_claim_on_free, log_holder_probe,
};
pub(crate) use knock::{DoorAnswer, HolderRoom, Knock, Lane};
pub(crate) use knock_limits::KnockLimits;
pub(crate) use knocker::Knocker;
pub(crate) use later_rungs::LaterRungs;
pub(crate) use lookups::beacon_lookups;
pub(crate) use rendezvous::{Rendezvous, RendezvousLane};
#[cfg(test)]
pub(crate) use rendezvous_bind::build_public_rendezvous_endpoint;
pub(crate) use rendezvous_bind::{
    BindKind, BindOutcome, RendezvousBind, bind_outcome, spawn_bounded_endpoint_close,
    spawn_public_bind,
};
pub(crate) use rendezvous_params::RendezvousParams;
#[cfg(test)]
pub(crate) use rival_probe::probe_outcome_closed;
#[cfg(all(test, feature = "iroh-test-utils"))]
pub(crate) use rival_probe::spawn_probe_at;
pub(crate) use rival_probe::{
    HolderProber, ProbePurpose, RivalProbe, end_ask, holder_is_there, probe_outcome,
    spawn_holder_probe_with, spawn_later_rung_probe, spawn_rival_probe,
};
#[cfg(test)]
pub(crate) use rival_probe::{
    ProberSlot, build_prober, foreign_addresses, holder_can_ask, prober_role, record_verdict,
    spawn_holder_probe,
};
pub(crate) use rung_ladder::{
    forget_rungs, forget_rungs_in_book, refresh_holder_rung, rendezvous_addr,
    rendezvous_addr_offering,
};
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub(crate) use rung_probe::set_blind_rung_probes;
pub(crate) use rung_probe::{rung_answer, rung_is_busy, rung_probes_are_blind};
pub(crate) use rung_watch::{RungRead, RungReport, RungWatch};

#[cfg(test)]
mod tests;
