//! Who is allowed to hold a direct-peer slot, and how many at once.
//!
//! One table for both roles. The dialer asks before offering and the
//! answerer asks before answering, so the direct-peer ceiling means the same
//! thing whichever end of a pair you are on — which it did not, when only the
//! dialer checked.
//!
//! # One slot per peer
//!
//! The table is keyed by peer. Under each peer sit the guards of every
//! transport that holds it: today a signalling round, and the QUIC connections
//! the endpoint hook reports (any protocol, gossip included). Only `WebRTC` sessions take a slot
//! against the cap today, but nothing in the shape assumes that: a later cap
//! over UDP, `WebRTC` and gossip counts peers in this same table.
//!
//! # Pruning
//!
//! A sampler visits the table on a timer. It drops the connections that are
//! gone and the peers that nothing holds. It also drops the ledger entries of the sessions
//! that ended. The ceiling refuses no newcomer: a session or a unicast connection that attaches
//! at the ceiling evicts the least valuable peer, see [`super::ceiling`].
//!
//! # Idle sessions
//!
//! The same table says when a session is idle: no round is in flight, no gossip connection holds
//! the peer, and the last use of the peer in the ledger is a window ago. [`SignalAdmission::idle_sessions`]
//! hands back such peers, and the retry pass detaches their sessions
//! (`webrtc::retry::detach_idle_sessions_at`), so a session goes a window after its last use. A gossip
//! neighbor always has its gossip connection, so it never idles out.
//!
//! # What a single table buys
//!
//! **The ceiling becomes real.** The role rule (lower id offers) makes the
//! highest-id peer in a mesh a pure answerer. With the cap on the dial side
//! only, every one of its 24 counterparts passed *its own* check and that peer
//! attached all 24 — eight over a ceiling whose own comment claimed to be
//! enforced. The header rendered `24/16`.
//!
//! **In-flight rounds do not count against the ceiling.** The table keeps one round
//! per peer, and the ceiling counts attached units only: it acts when a session attaches, and
//! evicts then (see [`super::ceiling`]). So a pass of the retry tick may admit a round for every
//! peer, and the count can pass the ceiling by the rounds that attach together. That is by
//! design: a round that fails costs nothing, and one that succeeds evicts the least valuable
//! peer. The lock is never held across an await.
//!
//! **Nothing can be pinned forever.** The slot is released by
//! [`AdmissionGuard`]'s `Drop`, so it survives the task being aborted — at
//! shutdown, or when a future is dropped mid-round. The set this replaced was
//! cleared by a statement at the end of the task, which a task that never
//! finishes never reaches: one stalled peer stayed marked in-flight for the
//! life of the process, and every later retry skipped it. That pair was pinned
//! to the relay permanently, which is the exact failure the retry tick exists
//! to prevent.
//!
//! **One peer cannot flood us.** Admission is keyed by the TLS-proven remote
//! id, and the acceptor admits *before* it spawns, so N connections from one
//! peer produce one task and N-1 immediate closes.

mod admission_guard;
mod beacon_begun;
mod busy_guard;
mod claim;
mod connection_hook;
mod inner;
mod ledger_view;
mod offer_pace;
mod refusal;
use offer_pace::{OfferPace, PaceStep};
mod refusal_backoff;
mod round;
mod round_epoch;
mod round_state;
mod sampler;
mod sessions;
mod signal_admission;
mod slot;
mod victims;
pub(crate) use admission_guard::AdmissionGuard;
pub(crate) use beacon_begun::BeaconBegun;
pub(crate) use busy_guard::BusyGuard;
pub(crate) use claim::Claim;
pub(crate) use connection_hook::ConnectionHook;
pub(crate) use inner::Inner;
pub(crate) use ledger_view::LedgerView;
pub(crate) use refusal::Refusal;
pub(crate) use refusal_backoff::RefusalBackoff;
pub(crate) use round::Round;
pub(crate) use round_epoch::RoundEpoch;
pub(crate) use round_state::{RoundState, Side};
pub(crate) use sessions::Sessions;
pub(crate) use signal_admission::ANSWER_HOLDS;
pub use signal_admission::SignalAdmission;
pub(crate) use slot::{Preempted, Slot};
pub(crate) use victims::Victims;

// Host-only: the browser hub is a different type, and these need a tokio
// runtime for the abort test. The logic under test is target-independent.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::collections::HashSet;

    use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};

    #[cfg(feature = "iroh-test-utils")]
    use super::ConnectionHook;

    use std::time::Duration;

    use iroh::EndpointId;
    #[cfg(feature = "iroh-test-utils")]
    use iroh::endpoint::Connection;

    use crate::util::clock::Instant;
    use crate::util::tuning;

    #[cfg(feature = "iroh-test-utils")]
    use crate::transport::UNICAST_ALPN;
    #[cfg(feature = "iroh-test-utils")]
    use crate::transport::payload_path::GOSSIP_RELAY_REFUSED_CODE;

    #[cfg(feature = "iroh-test-utils")]
    use super::BeaconBegun;
    use super::{Refusal, RefusalBackoff, Sessions, SignalAdmission};
    #[cfg(feature = "iroh-test-utils")]
    use crate::lookup::test_relay;
    use crate::testing::FakeHub;
    use crate::transport::admission::RoundEpoch;
    use crate::transport::ceiling::{DialPlan, DialReason};
    #[cfg(feature = "iroh-test-utils")]
    use crate::transport::payload_path;
    #[cfg(feature = "iroh-test-utils")]
    use iroh::endpoint;
    #[cfg(feature = "iroh-test-utils")]
    use iroh::endpoint::presets;
    #[cfg(feature = "iroh-test-utils")]
    use iroh::protocol;
    #[cfg(feature = "iroh-test-utils")]
    use iroh_gossip as net;
    use n0_future::task as n0future_task;
    #[cfg(feature = "iroh-test-utils")]
    use std::any;
    use std::future;
    use std::pin::pin;
    #[cfg(feature = "iroh-test-utils")]
    use std::sync::Arc;
    #[cfg(feature = "iroh-test-utils")]
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Waker};
    #[cfg(feature = "iroh-test-utils")]
    use tokio::sync::mpsc;
    #[cfg(feature = "iroh-test-utils")]
    use tokio::time::Instant as tokio_Instant;
    use tokio::{task, time};
    fn peer(byte: u8) -> EndpointId {
        iroh::SecretKey::from_bytes(&[byte; 32]).public()
    }

    /// A holder of an epoch can outlive the slot of the peer, which the sample drops while it is empty.
    #[test]
    fn a_round_after_the_sample_dropped_the_slot_has_a_new_number() {
        let admission = SignalAdmission::new(8);
        let handle = WebRtcHandle::new(WebRtcTransport::new(peer(9)));
        let first = admission.try_admit(peer(1), &handle).expect("a free slot");
        let epoch = first.epoch();
        drop(first);
        admission.lock().sample();

        let second = admission.try_admit(peer(1), &handle).expect("free again");

        assert_ne!(second.epoch(), epoch, "2 rounds have 1 number");
    }

    /// The first turn-away as not a neighbor in a row is a race that the next offer wins, so the
    /// peer is offered again at once; a second one in a row is a refusal and waits.
    #[test]
    fn two_turn_aways_in_a_row_make_the_peer_wait_and_one_does_not() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let stranger = peer(31);
        assert!(
            admission.note_not_a_neighbor(stranger),
            "the first one: offer again soon"
        );
        assert!(
            !admission
                .lock()
                .refused
                .on_cooldown(&stranger, Instant::now()),
            "one turn-away does not make the peer wait"
        );
        assert!(
            !admission.note_not_a_neighbor(stranger),
            "the second one in a row: wait"
        );
        assert!(
            admission
                .lock()
                .refused
                .on_cooldown(&stranger, Instant::now()),
            "two in a row do"
        );
    }

    #[test]
    fn a_session_with_the_peer_starts_the_row_of_turn_aways_over() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let stranger = peer(32);
        assert!(
            admission.note_not_a_neighbor(stranger),
            "a stranger's first turn-away starts the row"
        );
        admission.note_success(stranger);
        assert!(
            admission.note_not_a_neighbor(stranger),
            "after a success the first one is a first one again"
        );
    }

    /// The vector of this node tells a peer that we are its neighbor. It makes no room at a peer that is full, so
    /// the wait after a refusal at the cap stays, also when the peer turned us away as not a neighbor before it.
    #[test]
    fn a_vector_that_this_node_sent_keeps_the_wait_of_a_refusal_at_the_cap() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let full = peer(34);
        assert!(
            admission.note_not_a_neighbor(full),
            "one turn-away: offer again soon"
        );
        admission.note_refused(full);

        admission.forget_not_a_neighbor();
        assert!(
            admission.lock().refused.on_cooldown(&full, Instant::now()),
            "the peer is full, whatever vector we sent"
        );
    }

    /// The wait of turn-aways in a row doubles up to the longest one. After the longest wait the next turn-away is a
    /// first one again, and the one after it waits the longest wait again. That last pair pins what the code does today:
    /// no rule asks for it, so a change of it can change this test.
    #[test]
    fn the_wait_after_turn_aways_grows_to_the_longest_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let stranger = peer(35);
        let mut backoff = RefusalBackoff::default();
        let mut now = Instant::now();
        let moment = Duration::from_millis(1);
        for (is_first, seconds) in [
            (true, 0),
            (false, 30),
            (false, 60),
            (false, 120),
            (false, 240),
            (false, 300),
            (true, 0),
            (false, 300),
        ] {
            assert_eq!(
                backoff.note_stranger(stranger, now),
                is_first,
                "a turn-away that earns a wait of {seconds} s"
            );
            let wait = Duration::from_secs(seconds);
            assert_eq!(
                backoff.on_cooldown(&stranger, now + wait.saturating_sub(moment)),
                !is_first,
                "just before the end of a wait of {seconds} s"
            );
            now += wait;
            assert!(
                !backoff.on_cooldown(&stranger, now),
                "at the end of a wait of {seconds} s"
            );
        }
    }

    /// Each step is a turn-away at a second, and the wait in seconds that it earns: 0 for a first one.
    fn check_turn_aways(steps: &[(u64, u64)]) {
        let stranger = peer(37);
        let mut backoff = RefusalBackoff::default();
        let start = Instant::now();
        for &(second, wait) in steps {
            let now = start + Duration::from_secs(second);
            assert_eq!(
                backoff.note_stranger(stranger, now),
                wait == 0,
                "whether the turn-away at {second} s is a first one"
            );
            let length = Duration::from_secs(wait);
            assert_eq!(
                backoff.on_cooldown(
                    &stranger,
                    now + length.saturating_sub(Duration::from_millis(1))
                ),
                wait > 0,
                "just before the end of a wait of {wait} s from {second} s on"
            );
            assert!(
                !backoff.on_cooldown(&stranger, now + length),
                "at the end of a wait of {wait} s from {second} s on"
            );
        }
    }

    /// A turn-away is one in a row with a recent one, also when the wait of an earlier row is long over.
    #[test]
    fn a_turn_away_after_a_recent_one_waits_when_an_earlier_wait_is_long_over() {
        let _guard = ::habilis_network_test_tracing::init();
        check_turn_aways(&[(0, 0), (1, 30), (330, 0), (331, 60)]);
    }

    /// The same at the top of the ladder, where the earlier wait is the longest one.
    #[test]
    fn a_turn_away_after_a_recent_one_waits_when_the_longest_wait_is_long_over() {
        let _guard = ::habilis_network_test_tracing::init();
        let climb = [(0, 0), (0, 30), (30, 60), (90, 120), (210, 240), (450, 300)];
        check_turn_aways(&[&climb[..], &[(1049, 0), (1050, 300)]].concat());
    }

    /// A record that is forgotten takes its wait with it, so the next row starts with the first wait.
    #[test]
    fn a_row_of_turn_aways_long_after_the_last_one_starts_with_the_first_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        check_turn_aways(&[(0, 0), (1, 30), (400, 0), (401, 30)]);
    }

    /// **The record of a refusal goes a longest wait after its wait ended.** The wait outlives the
    /// link of the peer, so only this trim bounds the records.
    #[test]
    fn a_refusal_drops_the_records_whose_wait_ended_a_longest_wait_ago() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let newcomer = peer(99);
        let limit = tuning::CAP_REFUSAL_COOLDOWN + tuning::CAP_REFUSAL_COOLDOWN_MAX;
        let rows = [
            (
                "just before the limit",
                limit.saturating_sub(Duration::from_millis(1)),
                21,
            ),
            ("at the limit", limit, 1),
            ("long after the limit", limit * 2, 1),
        ];
        for (name, elapsed, kept) in rows {
            let mut backoff = RefusalBackoff::default();
            for byte in 1..=20 {
                backoff.note(peer(byte), start);
            }

            backoff.note(newcomer, start + elapsed);

            assert_eq!(backoff.by_peer.len(), kept, "{name}");
            assert!(
                backoff.by_peer.contains_key(&newcomer),
                "{name}: the new refusal"
            );
        }
    }

    /// **The record of a turn-away goes after the longest wait.**
    #[test]
    fn a_turn_away_drops_the_records_older_than_the_longest_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let newcomer = peer(99);
        let limit = tuning::CAP_REFUSAL_COOLDOWN_MAX;
        let rows = [
            (
                "just before the limit",
                limit.saturating_sub(Duration::from_millis(1)),
                21,
            ),
            ("at the limit", limit, 1),
            ("long after the limit", limit * 2, 1),
        ];
        for (name, elapsed, kept) in rows {
            let mut backoff = RefusalBackoff::default();
            for byte in 1..=20 {
                assert!(
                    backoff.note_stranger(peer(byte), start),
                    "{name}: a first turn-away"
                );
            }

            assert!(
                backoff.note_stranger(newcomer, start + elapsed),
                "{name}: a first turn-away of the newcomer"
            );

            assert_eq!(backoff.strangers.len(), kept, "{name}");
            assert!(
                backoff.strangers.contains_key(&newcomer),
                "{name}: the new turn-away"
            );
        }
    }

    /// A refusal at the cap and a turn-away are two reasons, so neither makes the wait of the other longer.
    #[test]
    fn a_refusal_and_a_turn_away_do_not_double_the_wait_of_each_other() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let both = peer(36);
        let mut backoff = RefusalBackoff::default();
        backoff.note(both, start);
        backoff.note_stranger(both, start);
        backoff.note_stranger(both, start);
        assert!(
            backoff.on_cooldown(
                &both,
                start + tuning::CAP_REFUSAL_COOLDOWN.saturating_sub(Duration::from_millis(1))
            ),
            "each of the two waits runs for the first wait"
        );
        assert!(
            !backoff.on_cooldown(&both, start + tuning::CAP_REFUSAL_COOLDOWN),
            "one refusal and two turn-aways earn the first wait only"
        );
    }

    /// A vector that this node sends is what a peer that turned its offer away lacked: the wait
    /// that two turn-aways in a row earned ends with it, and the next one is a first again.
    #[test]
    fn a_vector_that_this_node_sent_ends_the_wait_that_two_turn_aways_earned() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let stranger = peer(33);
        assert!(
            admission.note_not_a_neighbor(stranger),
            "the vector sent by this node ends the wait the turn-aways earned"
        );
        assert!(
            !admission.note_not_a_neighbor(stranger),
            "the stranger's next turn-away does not start a new row"
        );
        assert!(
            admission
                .lock()
                .refused
                .on_cooldown(&stranger, Instant::now()),
            "two in a row wait"
        );

        admission.forget_not_a_neighbor();
        assert!(
            !admission
                .lock()
                .refused
                .on_cooldown(&stranger, Instant::now()),
            "a vector sent ends the wait"
        );
        assert!(
            admission.note_not_a_neighbor(stranger),
            "and the next turn-away is a first one again"
        );
    }

    /// The end of a round wakes the waiter of `slot_freed`, however the round ended, and a round
    /// that was given up for the offer of the peer does not: its guard no longer holds the slot.
    #[test]
    fn the_end_of_a_round_wakes_the_waiter_of_slot_freed() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let admission = SignalAdmission::new(4);
            let freed = admission.slot_freed();
            let guard = admission
                .try_admit_offer(peer(1), &hub())
                .expect("a free slot");
            assert!(
                time::timeout(Duration::from_millis(100), freed.notified())
                    .await
                    .is_err(),
                "a round in flight wakes nobody"
            );

            drop(guard);
            assert!(
                time::timeout(Duration::from_secs(1), freed.notified())
                    .await
                    .is_ok(),
                "the end of the round wakes the waiter"
            );
        });
    }

    /// An empty hub: `has_session` is always false and `session_count` is 0, so
    /// these tests exercise the admission logic and nothing else.
    fn hub() -> WebRtcHandle {
        WebRtcHandle::new(WebRtcTransport::new(peer(0)))
    }

    /// A round that was started while the identity had no holder never finds the holder that comes
    /// later, and held the slot for the whole round deadline: every later offer was refused
    /// `InFlight`. Cancelling the round frees the slot, and the refusals of the old holder are forgotten.
    #[test]
    fn a_cancelled_round_frees_the_slot_and_forgets_the_refusals() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let admission = SignalAdmission::new(4);
            let hub = hub();
            let guard = admission.try_admit(peer(1), &hub).expect("a free slot");
            let epoch = guard.epoch();
            let task = n0future_task::spawn(async move {
                let _guard = guard;
                let forever: future::Pending<()> = future::pending();
                forever.await;
            });
            admission.track(peer(1), epoch, task.abort_handle());
            admission.note_refused(peer(1));
            assert!(
                matches!(admission.try_admit(peer(1), &hub), Err(Refusal::InFlight)),
                "the peer is refused while its round is in flight"
            );

            assert!(admission.cancel_round(peer(1)), "a round was ended");

            assert!(
                admission.try_admit(peer(1), &hub).is_ok(),
                "the slot is free and the old refusals are gone"
            );
        });
    }

    #[test]
    fn a_denied_peer_is_admitted_in_neither_role() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(16);
        let hub = hub();
        admission.deny(peer(1), true);
        assert!(
            matches!(admission.try_admit(peer(1), &hub), Err(Refusal::Denied)),
            "a denied peer is refused as a dialler"
        );
        assert!(
            matches!(
                admission.try_admit_offer(peer(1), &hub),
                Err(Refusal::Denied)
            ),
            "a denied peer is refused as an offer"
        );
        assert!(
            admission.is_denied(peer(1)),
            "the peer is recorded as denied"
        );
    }

    /// A guard, not a red test: it cannot fail on a stub that denies nothing. It keeps `deny` from
    /// denying more than the peer it names, and `deny(false)` from leaving the peer denied.
    #[test]
    fn a_deny_leaves_the_other_peers_alone_and_can_be_lifted() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(16);
        let hub = hub();
        admission.deny(peer(1), true);
        assert!(
            admission.try_admit(peer(2), &hub).is_ok(),
            "peer 2 is admitted while peer 1 is denied"
        );
        admission.deny(peer(1), false);
        assert!(
            !admission.is_denied(peer(1)),
            "lifting the deny clears peer 1's denial"
        );
        assert!(
            admission.try_admit(peer(1), &hub).is_ok(),
            "peer 1 is admitted once the denial is lifted"
        );
    }

    #[test]
    fn a_peer_being_dialled_is_refused_a_second_slot() {
        let _trace_guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(16);
        let hub = hub();
        let _guard = admission.try_admit(peer(1), &hub).expect("first admit");
        assert_eq!(
            admission
                .try_admit(peer(1), &hub)
                .expect_err("a peer being dialled holds its slot, so a second dial is refused"),
            Refusal::InFlight,
            "the second admit for a dialled peer is refused as in flight"
        );
    }

    #[test]
    fn dropping_the_guard_releases_the_slot() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(16);
        let hub = hub();
        drop(admission.try_admit(peer(1), &hub).expect("first admit"));
        assert_eq!(
            admission.in_flight(),
            0,
            "dropping the guard leaves no slot in flight"
        );
        assert!(
            admission.try_admit(peer(1), &hub).is_ok(),
            "the dropped slot can be taken again"
        );
    }

    /// Rounds in flight are not a count against a cap: the ceiling acts when a session
    /// attaches, so the retry tick may admit a round for every peer.
    #[test]
    fn rounds_in_flight_are_not_refused_by_a_ceiling() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = hub();
        let _one = admission.try_admit(peer(1), &hub).expect("first admit");
        let _two = admission.try_admit(peer(2), &hub).expect("second admit");
        assert!(
            admission.try_admit(peer(3), &hub).is_ok(),
            "peer 3 is admitted while rounds are in flight"
        );
    }

    /// The table of the underlay is a route table: at its cap it refuses and evicts nobody.
    #[test]
    fn a_route_table_refuses_at_its_cap_and_evicts_nobody() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new_route_table(2);
        let hub = FakeHub::default();
        assert_eq!(
            admission.room(),
            2,
            "the table has room for two routes at its cap"
        );
        let one = admission.try_admit(peer(1), &hub).expect("first admit");
        let two = admission.try_admit(peer(2), &hub).expect("second admit");
        assert_eq!(admission.room(), 0, "the rounds in flight count");
        assert_eq!(
            admission
                .try_admit(peer(3), &hub)
                .expect_err("a route at the cap is refused"),
            Refusal::AtCapacity,
            "a route at the cap is refused and no one is evicted"
        );
        // The first round ends in a session: its unit counts, and the third peer is still refused.
        hub.attach(peer(1));
        admission.note_success(peer(1));
        drop(one);
        assert_eq!(admission.room(), 0, "one unit and one round in flight");
        assert_eq!(
            admission
                .try_admit(peer(3), &hub)
                .expect_err("a route at the cap is refused"),
            Refusal::AtCapacity,
            "the refusal at the cap holds on a second try"
        );
        // The second round fails: its room is free again, and nobody was evicted.
        drop(two);
        assert_eq!(
            admission.room(),
            1,
            "one route of room is left after one admit"
        );
        let _three = admission.try_admit(peer(3), &hub).expect("room again");
        assert_eq!(
            admission
                .try_admit(peer(4), &hub)
                .expect_err("a route at the cap is refused"),
            Refusal::AtCapacity,
            "peer 4 is refused once the table is full"
        );
        assert_eq!(admission.direct_units(), 1, "nothing was evicted");
        // The session of the first peer ends: its unit is free at the next look, with no wait for the
        // sampler, so a member that waits for a route is offered one at once.
        hub.detach(&peer(1));
        assert_eq!(
            admission.room(),
            1,
            "the unit of a session that ended is free at once"
        );
    }

    #[test]
    fn a_peer_that_refused_at_its_cap_is_left_alone() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(16);
        let hub = hub();
        admission.note_refused(peer(1));
        assert_eq!(
            admission
                .try_admit(peer(1), &hub)
                .expect_err("a peer refused at its cap is still refused"),
            Refusal::Cooling,
            "a refused peer waits out its cooldown"
        );
        // Unrelated peers are unaffected.
        assert!(
            admission.try_admit(peer(2), &hub).is_ok(),
            "peer 2 is admitted while peer 1 cools down"
        );
    }

    #[test]
    fn close_refuses_everything_afterwards() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(16);
        let hub = hub();
        admission.close();
        assert_eq!(
            admission
                .try_admit(peer(1), &hub)
                .expect_err("after close every admit is refused"),
            Refusal::ShuttingDown,
            "a closed table refuses every peer as shutting down"
        );
    }

    /// The acceptor records the task of a round after it spawned it, and `close` can run between.
    #[test]
    fn a_task_that_a_closed_table_gets_is_aborted() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let admission = SignalAdmission::new(4);
            let guard = admission.try_admit(peer(1), &hub()).expect("an answer");
            let epoch = guard.epoch();
            admission.close();
            let task = n0future_task::spawn(async move {
                let _guard = guard;
                let forever: future::Pending<()> = future::pending();
                forever.await;
            });

            admission.track(peer(1), epoch, task.abort_handle());

            assert!(
                time::timeout(Duration::from_secs(1), task).await.is_ok(),
                "the task is aborted"
            );
        });
    }

    /// The permanent-pin bug, under test: a task that is aborted rather than
    /// returning must still give its slot back.
    #[test]
    fn aborting_the_task_releases_the_slot() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let admission = SignalAdmission::new(16);
            let hub = hub();
            let guard = admission.try_admit(peer(1), &hub).expect("admit");
            let epoch = guard.epoch();

            let task = n0future_task::spawn(async move {
                let _guard = guard;
                // Never returns on its own — only an abort ends this.
                let forever: future::Pending<()> = future::pending();
                forever.await;
            });
            admission.track(peer(1), epoch, task.abort_handle());
            assert_eq!(
                admission.in_flight(),
                1,
                "one slot is still held before the task is aborted"
            );

            admission.close();
            // Let the aborted task's drop glue run.
            task::yield_now().await;
            time::sleep(Duration::from_millis(50)).await;

            assert_eq!(
                admission.in_flight(),
                0,
                "an aborted round must release its slot"
            );
        });
    }

    /// `abort` does not stop a poll that runs already, so a round that was taken back can still
    /// attach: its session is not registered, and goes.
    #[test]
    fn a_round_that_was_taken_back_registers_no_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        let first = admission.try_admit(peer(1), &hub).expect("a round");
        admission.take_back_round(peer(1), first.epoch(), &hub);
        hub.attach(peer(1));

        let kept = admission.note_success_of_round(peer(1), first.epoch(), DialReason::Demand);

        assert!(!kept, "the round was taken back");
        assert!(!hub.has_session(&peer(1)), "its session stays attached");
        assert_eq!(admission.direct_units(), 0, "a unit was taken for it");
    }

    #[test]
    fn the_failure_of_a_round_that_was_taken_back_is_not_recorded() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        let first = admission.try_admit(peer(1), &hub).expect("a round");
        admission.take_back_round(peer(1), first.epoch(), &hub);

        admission.note_round_failed_of(peer(1), first.epoch());

        let failed = admission.has_failed_round(&peer(1));
        assert!(!failed, "the id of a stale round is recorded");
    }

    #[test]
    fn a_stale_round_leaves_the_session_of_a_later_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        let first = admission.try_admit(peer(1), &hub).expect("a round");
        admission.take_back_round(peer(1), first.epoch(), &hub);
        let later = admission.try_admit(peer(1), &hub).expect("a later round");
        hub.attach(peer(1));

        let kept = admission.note_success_of_round(peer(1), first.epoch(), DialReason::Demand);
        assert!(!kept, "a stale round registered");
        assert!(
            hub.has_session(&peer(1)),
            "the later round lost its session"
        );
        let later_kept =
            admission.note_success_of_round(peer(1), later.epoch(), DialReason::Demand);
        assert!(later_kept, "the later round is refused");
    }

    /// The running poll of a taken-back round attaches when a later round holds the slot: the
    /// session can be the later one's, so it stays, and the ledger counts it.
    #[test]
    fn a_session_that_a_stale_round_leaves_is_counted() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        let first = admission.try_admit(peer(1), &hub).expect("a round");
        admission.take_back_round(peer(1), first.epoch(), &hub);
        let later = admission.try_admit(peer(1), &hub).expect("a later round");
        let later_epoch = later.epoch();
        hub.attach(peer(1));

        let kept = admission.note_success_of_round(peer(1), first.epoch(), DialReason::Demand);

        assert!(!kept, "a stale round registered");
        assert_eq!(admission.ledger().units, 1, "no ledger counts it");
        drop(later);
        let later_on = Instant::now() + Duration::from_secs(3600);
        let idle = admission.idle_sessions(later_on, Duration::from_secs(1));
        assert_eq!(idle, vec![peer(1)], "the idle sweep cannot end it");
        assert!(
            admission.note_success_of_round(peer(1), later_epoch, DialReason::Demand),
            "the later round is refused"
        );
        assert_eq!(admission.ledger().units, 1, "counted twice");
    }

    /// A round can be taken back after the sample dropped its slot, and a round can be given up
    /// for a new holder of the identity: in both, a success that waits is stale.
    #[test]
    fn a_round_that_was_given_up_stays_stale_after_the_sample() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        let ended = admission.try_admit(peer(1), &hub).expect("a round");
        let taken_back = ended.epoch();
        drop(ended);
        drop(admission.idle_sessions(Instant::now(), Duration::ZERO));
        admission.take_back_round(peer(1), taken_back, &hub);
        assert!(
            admission.is_stale_round(peer(1), taken_back),
            "taken back with no slot"
        );

        let running = admission.try_admit(peer(2), &hub).expect("a round");
        assert!(admission.cancel_round(peer(2)), "a round was ended");
        drop(admission.idle_sessions(Instant::now(), Duration::ZERO));
        assert!(
            admission.is_stale_round(peer(2), running.epoch()),
            "cancelled"
        );
    }

    /// **Sessions count against the ceiling, and none is refused for it.** At a ceiling of 2, a
    /// third session is admitted, and the least recently used of the first two is detached.
    #[test]
    fn a_third_session_at_a_ceiling_of_two_detaches_the_least_recently_used() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        for byte in [1, 2, 3] {
            drop(
                admission
                    .try_admit(peer(byte), &hub)
                    .expect("the ceiling refuses no session"),
            );
            hub.attach(peer(byte));
            admission.note_success(peer(byte));
        }

        assert!(!hub.has_session(&peer(1)), "the least recently used goes");
        assert!(
            hub.has_session(&peer(2)) && hub.has_session(&peer(3)),
            "peers 2 and 3 keep their sessions and the least recently used one goes"
        );
        assert_eq!(
            admission.direct_units(),
            2,
            "two direct units remain after the third session"
        );
    }

    /// The ledger of the underlay leg has G as its ceiling, and the leg holds a session only
    /// to a gossip neighbor, so at most G. Up to G sessions, nothing is evicted.
    #[test]
    fn a_ledger_with_g_as_its_ceiling_never_evicts_while_the_sessions_stay_within_g() {
        let _guard = ::habilis_network_test_tracing::init();
        let ceiling = 4;
        let admission = SignalAdmission::new(ceiling);
        let hub = FakeHub::default();
        for byte in 1..=4 {
            drop(admission.try_admit(peer(byte), &hub).expect("admit"));
            hub.attach(peer(byte));
            admission.note_success(peer(byte));
        }
        admission.note_success(peer(2));
        admission.lock().sample();

        assert_eq!(hub.live_peers().len(), ceiling, "every session stays");
        assert_eq!(
            admission.direct_units(),
            ceiling,
            "the direct units stay at the ceiling"
        );
        assert_eq!(
            admission.over_ceiling(),
            0,
            "no session is over the ceiling"
        );
    }

    /// Glare: our offer to a peer is given up for the offer of that peer. The guard of the offer
    /// that was given up must not release the round that took its place.
    #[test]
    fn a_preempted_offer_does_not_release_the_round_that_replaced_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(8);
        let hub = FakeHub::default();
        let offer = admission.try_admit_offer(peer(1), &hub).expect("offer");
        assert!(admission.preempt_offer(peer(1)), "our offer is given up");
        assert_eq!(
            admission.in_flight(),
            0,
            "the slot taken by the replacing round stays in flight"
        );

        let answer = admission
            .try_admit(peer(1), &hub)
            .expect("the peer's offer");
        drop(offer);
        assert_eq!(admission.in_flight(), 1, "the answer keeps its slot");
        drop(answer);
        assert_eq!(
            admission.in_flight(),
            0,
            "no slot is in flight after the preempted offer is released"
        );
    }

    /// **The slot of an offer that is given up goes to the answer, and to no other offer.** A caller that waits for the
    /// end of its offer wakes after the answer holds the slot.
    #[test]
    fn an_offer_that_gives_way_is_replaced_by_the_answer_in_one_step() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(8);
        let hub = FakeHub::default();
        let offer = admission.try_admit_open(peer(1), &hub).expect("offer");
        let mut given_up = pin!(offer.given_up());
        let mut context = Context::from_waker(Waker::noop());
        assert!(
            given_up.as_mut().poll(&mut context).is_pending(),
            "the offer holds the slot"
        );

        let answer = admission.try_admit_answer(peer(1), &hub, true);

        let _answer = answer.expect("the answer takes the slot of the offer");
        assert!(
            given_up.as_mut().poll(&mut context).is_ready(),
            "the caller of the offer does not learn that it gave way"
        );
        assert_eq!(
            admission.try_admit_open(peer(1), &hub).err(),
            Some(Refusal::InFlight),
            "a second offer runs beside the answer"
        );
    }

    /// **An `open_session` that crosses leaves the row of waits as it was**: it made no step, so it takes none back. A
    /// peer that crosses with such calls again and again does not keep the offers of the mesh at the start of the row.
    #[test]
    fn an_open_that_gives_way_leaves_the_wait_of_the_mesh() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(8);
        let hub = FakeHub::default();
        drop(admission.try_admit_offer(peer(1), &hub).expect("an offer"));
        let _open = admission.try_admit_open(peer(1), &hub).expect("an open");

        let answer = admission.try_admit_answer(peer(1), &hub, true);

        drop(answer.expect("the answer takes the slot of the open"));
        assert_eq!(
            admission.try_admit_offer(peer(1), &hub).err(),
            Some(Refusal::Cooling),
            "the wait of the offer before the open is gone"
        );
    }

    /// The offer of the higher id is refused while the offer of this node runs, and that offer goes on. An offer that
    /// has made its session is not given up either.
    #[test]
    fn an_offer_that_wins_or_has_its_session_is_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(8);
        let hub = FakeHub::default();
        let _offer = admission.try_admit_open(peer(1), &hub).expect("offer");
        assert_eq!(
            admission.try_admit_answer(peer(1), &hub, false).err(),
            Some(Refusal::InFlight),
            "the offer of this node wins"
        );
        assert!(
            admission.is_offering_to(peer(1)),
            "the offer that won goes on"
        );

        hub.attach(peer(1));
        assert_eq!(
            admission.try_admit_answer(peer(1), &hub, true).err(),
            Some(Refusal::InFlight),
            "the offer has its session"
        );
        assert!(
            admission.is_offering_to(peer(1)),
            "the offer only has to register"
        );
    }

    /// An offer that wins over the offer of this node and is refused for another reason leaves that offer as it is: it is
    /// the only round of the pair.
    #[test]
    fn an_offer_of_this_node_goes_on_when_the_winning_offer_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let pins = SignalAdmission::new(1);
        let hub = FakeHub::default();
        pins.note_success(peer(1));
        assert_eq!(
            pins.plan_dial(peer(2), true, DialReason::Demand),
            DialPlan::Multihop,
            "pinned"
        );
        let evicts = SignalAdmission::new(1);
        for byte in [2, 1] {
            drop(evicts.try_admit(peer(byte), &hub).expect("admit"));
            hub.attach(peer(byte));
            evicts.note_success(peer(byte));
        }
        assert!(!hub.has_session(&peer(2)), "the first session was evicted");
        assert!(
            answer_an_offer(&evicts, &hub, peer(3), Instant::now()).is_ok(),
            "the last place goes to another peer"
        );

        for (admission, reason) in [(pins, Refusal::Pinned), (evicts, Refusal::Evicted)] {
            let _offer = admission.try_admit_open(peer(2), &hub).expect("our offer");

            let answer = admission.try_admit_answer(peer(2), &hub, true);

            assert_eq!(answer.err(), Some(reason), "the offer of the peer");
            assert!(
                admission.is_offering_to(peer(2)),
                "{reason:?}: the pair has no round"
            );
        }
    }

    /// The answer that takes the slot of an offer needs no more room than the offer did.
    #[test]
    fn an_answer_takes_the_slot_of_an_offer_in_a_full_table() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new_route_table(1);
        let hub = FakeHub::default();
        let _offer = admission.try_admit_open(peer(1), &hub).expect("our offer");
        assert_eq!(
            admission.try_admit(peer(2), &hub).err(),
            Some(Refusal::AtCapacity),
            "the table is full"
        );
        assert_eq!(admission.in_flight(), 1, "our offer is the one round");

        let answer = admission.try_admit_answer(peer(1), &hub, true);

        assert!(
            answer.is_ok(),
            "the offer of the peer is refused: {answer:?}"
        );
        assert_eq!(admission.in_flight(), 1, "one round for the pair");
    }

    /// A round that answers an offer is never given up for another offer of the same peer.
    #[test]
    fn a_round_that_answers_is_not_preempted() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(8);
        let hub = FakeHub::default();
        let _answer = admission.try_admit(peer(1), &hub).expect("answer");
        assert!(
            !admission.preempt_offer(peer(1)),
            "an answered round is not preempted"
        );
        assert_eq!(
            admission.in_flight(),
            1,
            "one slot is still in flight after the round answers"
        );
        assert_eq!(
            admission
                .try_admit(peer(1), &hub)
                .expect_err("an in-flight round refuses a second admit"),
            Refusal::InFlight,
            "a peer with an answered round is refused as in flight"
        );
    }

    /// Answers an offer of `peer` at `now` as the product does: the session takes a free unit, and at the ceiling an extra.
    fn answer_an_offer(
        admission: &SignalAdmission,
        hub: &FakeHub,
        peer: EndpointId,
        now: Instant,
    ) -> Result<(), Refusal> {
        let round = admission.try_admit_at(peer, hub, now)?;
        hub.attach(peer);
        let is_kept = admission.note_success_of_round(peer, round.epoch(), DialReason::Unprompted);
        assert!(is_kept, "the round of the answer holds the slot");
        Ok(())
    }

    /// A node with 1 unit, so with 2 places in all, that gave the unit of `peer(1)` to `peer(2)`.
    fn a_node_that_evicted_the_first_peer() -> (SignalAdmission, FakeHub) {
        let admission = SignalAdmission::new(1);
        let hub = FakeHub::default();
        for byte in [1, 2] {
            drop(admission.try_admit(peer(byte), &hub).expect("admit"));
            hub.attach(peer(byte));
            admission.note_success(peer(byte));
        }
        assert!(!hub.has_session(&peer(1)), "the first session was evicted");
        (admission, hub)
    }

    /// **A peer that was evicted comes back at once while a place is free.** Its offer can carry the first message of a
    /// user, and a refusal of a minute lost it.
    #[test]
    fn a_peer_that_was_evicted_is_answered_at_once_while_a_place_is_free() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub) = a_node_that_evicted_the_first_peer();

        let answer = answer_an_offer(&admission, &hub, peer(1), Instant::now());

        assert_eq!(answer, Ok(()), "1 of the 2 places is free");
        assert!(
            hub.has_session(&peer(2)),
            "the peer that took the unit keeps its session"
        );
    }

    /// At `2C` the evictor remembers the peer for a minute and refuses its offer, because the answer would end the
    /// session of another peer. A place that gets free ends the refusal at once.
    #[test]
    fn a_peer_that_was_evicted_waits_at_twice_the_ceiling_until_a_place_is_free() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub) = a_node_that_evicted_the_first_peer();
        let now = Instant::now();
        answer_an_offer(&admission, &hub, peer(3), now).expect("the last place");

        assert_eq!(
            admission
                .try_admit_at(peer(1), &hub, now + Duration::from_secs(30))
                .err(),
            Some(Refusal::Evicted),
            "its offer within the minute"
        );
        assert!(
            admission
                .try_admit_offer_at(peer(1), &hub, now + Duration::from_secs(30))
                .is_ok(),
            "our own offer to it is not refused by this"
        );
        assert!(
            admission
                .try_admit_at(peer(1), &hub, now + Duration::from_secs(90))
                .is_ok(),
            "its offer after the minute"
        );

        hub.detach(&peer(3));
        assert!(
            admission
                .try_admit_at(peer(1), &hub, now + Duration::from_secs(30))
                .is_ok(),
            "its offer within the minute, with a place free"
        );
    }

    /// Peers that were evicted offer at the same time for the last free place. A round holds no connection before its
    /// session opens, so the place counts as taken from the admission of the round, and 1 of them gets it.
    #[test]
    fn answers_at_the_same_time_give_the_last_place_to_1_evicted_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub) = a_node_that_evicted_the_first_peer();
        let now = Instant::now();
        for byte in [3, 4, 5] {
            admission.note_eviction_of(peer(byte), now);
        }

        let first = admission.try_admit_at(peer(1), &hub, now);
        assert!(first.is_ok(), "the place is free");
        for byte in [3, 4, 5] {
            assert_eq!(
                admission.try_admit_at(peer(byte), &hub, now).err(),
                Some(Refusal::Evicted),
                "the answer to the first peer has the place"
            );
        }

        drop(first);
        assert!(
            admission.try_admit_at(peer(3), &hub, now).is_ok(),
            "a round that ends with no session gives the place back"
        );
    }

    /// An own offer that no offer of the peer ends, as the one to the rendezvous, is no answer. So it takes no place from a
    /// peer that was evicted.
    #[test]
    fn a_paced_offer_of_this_node_takes_no_place_from_an_evicted_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub) = a_node_that_evicted_the_first_peer();
        let _offer = admission.try_admit_paced(peer(9), &hub).expect("an offer");

        assert!(
            admission
                .try_admit_at(peer(1), &hub, Instant::now())
                .is_ok(),
            "the last place is free while the offer runs"
        );
    }

    /// **2 members that want the last place do not take it from each other in turns.** Each offers once a second for
    /// 10 minutes to a node whose other place is held by a gossip neighbor, and nothing but the refusal of the node
    /// holds an offer back. So the place changes about once a minute. The clock is simulated: the test notes each
    /// eviction again, at the second in which it happens.
    #[test]
    fn members_that_want_the_last_place_of_a_full_node_wait_their_backoff() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        let hub = FakeHub::default();
        let start = Instant::now();
        answer_an_offer(&admission, &hub, peer(3), start).expect("the first place");
        admission.set_neighbors(&HashSet::from([peer(3)]));
        let minutes = 10;
        let mut evictions = 0;
        let mut refused = 0;
        for second in 0..minutes * 60 {
            let now = start + Duration::from_secs(second);
            for (member, other) in [(peer(1), peer(2)), (peer(2), peer(1))] {
                let other_had_it = hub.has_session(&other);
                match answer_an_offer(&admission, &hub, member, now) {
                    Ok(()) => {}
                    Err(Refusal::HaveSession) => continue,
                    Err(refusal) => {
                        assert_eq!(refusal, Refusal::Evicted, "second {second}");
                        refused += 1;
                        continue;
                    }
                }
                assert!(!hub.has_session(&other), "3 sessions at second {second}");
                if other_had_it {
                    admission.note_eviction_of(other, now);
                    evictions += 1;
                }
            }
        }
        assert!(
            (minutes - 1..=minutes).contains(&evictions),
            "{evictions} evictions in {minutes} minutes"
        );
        assert!(refused > 0, "the node refused no offer");
        assert!(hub.has_session(&peer(3)), "the neighbor keeps its session");
    }

    /// An offer of this node that no offer of the peer may give up, to the rendezvous or over the underlay, is an offer of
    /// this node like each other one: an eviction of the peer does not refuse it.
    #[test]
    fn an_eviction_of_a_peer_refuses_no_paced_offer_of_this_node() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        let hub = FakeHub::default();
        for byte in [1, 2] {
            drop(admission.try_admit(peer(byte), &hub).expect("admit"));
            hub.attach(peer(byte));
            admission.note_success(peer(byte));
        }
        assert!(!hub.has_session(&peer(1)), "the first session was evicted");
        admission.end_waits(peer(1));

        let offer = admission.try_admit_paced(peer(1), &hub);

        assert_eq!(offer.err(), None, "an offer of this node");
    }

    /// An admission table whose row of offers to `peer(1)` is at its longest wait, from 31 s to
    /// 61 s after the returned time, with a session of that last offer attached.
    fn a_long_row_with_a_session() -> (SignalAdmission, FakeHub, Instant) {
        let admission = SignalAdmission::new(4);
        let hub = FakeHub::default();
        let started = Instant::now();
        for seconds in [0, 1, 3, 7, 15, 31] {
            let at = started + Duration::from_secs(seconds);
            drop(
                admission
                    .try_admit_offer_at(peer(1), &hub, at)
                    .expect("the row"),
            );
        }
        hub.attach(peer(1));
        admission.note_success(peer(1));
        (admission, hub, started)
    }

    fn offers_at(
        admission: &SignalAdmission,
        hub: &FakeHub,
        started: Instant,
        seconds: u64,
    ) -> bool {
        let at = started + Duration::from_secs(seconds);
        admission.try_admit_offer_at(peer(1), hub, at).is_ok()
    }

    /// After a failed round, a session that `register` puts in the ledger and that lived long
    /// enough ends the row of offers: the next wait is the first one again.
    fn assert_a_session_that_worked_ends_the_row(
        register: fn(&SignalAdmission, EndpointId, RoundEpoch) -> bool,
    ) {
        let admission = SignalAdmission::new(4);
        let hub = FakeHub::default();
        let started = Instant::now();
        let failed = admission
            .try_admit_offer_at(peer(1), &hub, started)
            .expect("the first offer");
        admission.note_round_failed_of(peer(1), failed.epoch());
        drop(failed);

        let taken = admission
            .try_admit_offer_at(peer(1), &hub, started + Duration::from_secs(2))
            .expect("the second offer");
        hub.attach(peer(1));
        assert!(register(&admission, peer(1), taken.epoch()), "registered");
        drop(taken);
        hub.detach(&peer(1));

        assert!(offers_at(&admission, &hub, started, 22), "the loss");
        assert!(
            offers_at(&admission, &hub, started, 24),
            "the next wait is the first one"
        );
    }

    #[test]
    fn a_session_of_a_round_that_worked_ends_the_row_of_waits() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_a_session_that_worked_ends_the_row(|admission, peer, round| {
            admission.note_success_of_round(peer, round, DialReason::Demand)
        });
    }

    #[test]
    fn a_session_of_a_knock_that_worked_ends_the_row_of_waits() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_a_session_that_worked_ends_the_row(SignalAdmission::note_success_without_eviction);
    }

    #[test]
    fn a_session_lost_after_1_s_keeps_the_row_of_waits() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub, started) = a_long_row_with_a_session();
        hub.detach(&peer(1));

        assert!(!offers_at(&admission, &hub, started, 1), "the loss");
        assert!(!offers_at(&admission, &hub, started, 21), "the wait holds");
        assert!(offers_at(&admission, &hub, started, 61), "the wait is over");
        assert!(!offers_at(&admission, &hub, started, 63), "no new row");
    }

    #[test]
    fn a_session_lost_after_19_s_keeps_the_row_of_waits() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub, started) = a_long_row_with_a_session();
        hub.detach(&peer(1));

        assert!(!offers_at(&admission, &hub, started, 19), "the loss");
        assert!(!offers_at(&admission, &hub, started, 21), "the wait holds");
    }

    #[test]
    fn a_session_lost_after_20_s_ends_the_row_of_waits() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub, started) = a_long_row_with_a_session();
        hub.detach(&peer(1));

        assert!(
            offers_at(&admission, &hub, started, 21),
            "the offer goes out"
        );
        assert!(
            offers_at(&admission, &hub, started, 22),
            "the row starts at 1 s"
        );
    }

    #[test]
    fn a_loss_that_the_sample_sees_ends_the_life_of_the_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let (admission, hub, started) = a_long_row_with_a_session();
        hub.detach(&peer(1));
        admission.lock().sample();

        assert!(!offers_at(&admission, &hub, started, 21), "the wait holds");
    }

    #[test]
    fn a_slot_nothing_holds_is_dropped() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        for byte in [1, 2] {
            drop(admission.try_admit(peer(byte), &hub).expect("room"));
            hub.attach(peer(byte));
        }
        hub.detach(&peer(1));
        hub.detach(&peer(2));

        admission.lock().sample();

        assert!(
            admission.lock().slots.is_empty(),
            "the table holds no slot after the drop"
        );
    }

    /// A session that nobody used for the window is idle, and is handed back once it has been
    /// unused for the whole window, not before.
    #[test]
    fn a_session_nothing_uses_idles_out_after_the_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let hub = FakeHub::default();
        drop(admission.try_admit(peer(1), &hub).expect("room"));
        hub.attach(peer(1));
        admission.note_success(peer(1));
        let window = tuning::DIRECT_IDLE_BACKSTOP;
        let start = Instant::now();

        let mut inner = admission.lock();
        assert!(inner.take_idle(start, window).is_empty(), "just used");
        assert!(
            inner
                .take_idle(
                    start + window.saturating_sub(Duration::from_secs(1)),
                    window
                )
                .is_empty(),
            "one second short of the window"
        );
        assert_eq!(
            inner.take_idle(start + window, window),
            vec![peer(1)],
            "peer 1 is the only idle session after the window"
        );
        assert!(
            inner.take_idle(start + window, window).is_empty(),
            "handed back once"
        );
    }

    /// A pin that a closed table leaves would hold a peer on multihop in the path selector of an
    /// endpoint that the table no longer serves, and the same endpoint id can come back. Closing the
    /// table releases the pins, and a pin that a neighbor makes void is released too.
    #[test]
    fn closing_the_table_and_a_new_neighbor_release_the_pins_of_the_selector() {
        use habilis_network_iroh_transport_util as selector;
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        admission.note_success(peer(1));
        let local = peer(100);
        admission.set_local(local);
        let (far, near) = (peer(2), peer(3));
        assert_eq!(
            admission.plan_dial(far, true, DialReason::Demand),
            DialPlan::Multihop,
            "the far peer is pinned"
        );
        assert_eq!(
            admission.plan_dial(near, true, DialReason::Demand),
            DialPlan::Multihop,
            "the near peer is pinned"
        );
        assert!(
            selector::is_pinned(local, far) && selector::is_pinned(local, near),
            "the selector reads both pins"
        );
        admission.set_neighbors(&HashSet::from([near]));
        assert!(
            !selector::is_pinned(local, near),
            "a peer that becomes a gossip neighbor is released from the selector"
        );
        admission.close();
        assert!(
            !selector::is_pinned(local, far),
            "closing the table releases the pins of the selector"
        );
    }

    /// **A pinned peer that opens a connection to us is released from the selector while it holds
    /// it.** The selector keeps one selected path for each remote, so a pin that holds the remote
    /// to multihop leaves the direct connection of that peer with no selected path, and the gate
    /// of its acceptor refuses it. The pin of the ledger stays, the pin of the selector goes, and
    /// it returns when the connection closes.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_pinned_peer_that_dials_us_is_released_from_the_selector_while_it_holds_it() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use habilis_network_iroh_transport_util as selector;
                use iroh::protocol::{AcceptError, ProtocolHandler, Router};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }
                async fn until(mut condition: impl FnMut() -> bool) -> bool {
                    let started = tokio_Instant::now();
                    while !condition() {
                        if started.elapsed() > Duration::from_secs(10) {
                            return false;
                        }
                        time::sleep(Duration::from_millis(50)).await;
                    }
                    true
                }
                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let admission = SignalAdmission::new(1);
                let server = Fixture::bind(&relay_url, Some(admission.connection_hook())).await;
                let router = Router::builder(server.clone())
                    .accept(UNICAST_ALPN, Hold)
                    .spawn();
                let client = Fixture::bind(&relay_url, None).await;
                let (local, pinned) = (server.id(), client.id());
                admission.set_local(local);
                admission.note_success(peer(1));
                let units = admission.direct_units();
                assert_eq!(
                    admission.plan_dial(pinned, true, DialReason::Demand),
                    DialPlan::Multihop,
                    "the peer is pinned"
                );
                assert!(
                    selector::is_pinned(local, pinned),
                    "the selector holds the remote to multihop"
                );

                let relayed = iroh::EndpointAddr::new(local).with_relay_url(relay_url.clone());
                let connection = client
                    .connect(relayed, UNICAST_ALPN)
                    .await
                    .expect("the pinned peer dials us");
                assert!(
                    until(|| !selector::is_pinned(local, pinned)).await,
                    "the selector pin goes while the peer holds a connection that it opened"
                );
                assert!(
                    admission.is_pinned(pinned),
                    "the ledger still says pinned: no unit, counted toward twice the ceiling"
                );
                assert_eq!(
                    (admission.direct_units(), admission.over_ceiling()),
                    (units, 0),
                    "the release of the selector pin takes no unit and evicts nobody"
                );

                connection.close(0u32.into(), b"done");
                assert!(
                    until(|| selector::is_pinned(local, pinned)).await,
                    "the selector pin returns when the connection of the peer closes"
                );
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The offer of a pinned peer is refused: this node rides multihop for the pair, and a session
    /// would take a unit, or evict a peer, at the ceiling that pinned it. The remote side of the pair
    /// is not pinned on its own side, so it reads the pair as proven and offers. Our own offer is a
    /// send and is not refused here.
    #[test]
    fn an_offer_from_a_pinned_peer_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        let hub = FakeHub::default();
        admission.note_success(peer(1));
        let pinned = peer(2);
        assert_eq!(
            admission.plan_dial(pinned, true, DialReason::Demand),
            DialPlan::Multihop,
            "the peer is pinned"
        );
        assert_eq!(
            admission.try_admit(pinned, &hub).err(),
            Some(Refusal::Pinned),
            "an offer of a pinned peer is refused"
        );
        assert!(
            admission.try_admit_offer(pinned, &hub).is_ok(),
            "our own offer for a held frame is a send, and the pin check is not for it"
        );
        assert!(
            admission.try_admit(peer(3), &hub).is_ok(),
            "an offer of an unpinned peer is admitted"
        );
    }

    /// A session that found no free unit and no peer to evict took no unit. It idles out after
    /// the extra idle, which is shorter than the window of a direct session.
    #[test]
    fn a_session_that_took_no_unit_idles_out_after_the_extra_idle() {
        use crate::transport::ceiling::EXTRA_IDLE;
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        let hub = FakeHub::default();
        drop(admission.try_admit(peer(1), &hub).expect("room"));
        hub.attach(peer(1));
        admission.note_success(peer(1));
        let _busy = admission.busy(peer(1));
        hub.attach(peer(2));
        admission.note_success(peer(2));
        assert!(
            admission.is_extra(peer(2)),
            "the second session is an extra"
        );
        let start = Instant::now();

        let mut inner = admission.lock();
        assert!(
            inner
                .take_idle(
                    start + EXTRA_IDLE.saturating_sub(Duration::from_secs(1)),
                    tuning::DIRECT_IDLE_BACKSTOP
                )
                .is_empty(),
            "one second short of the extra idle"
        );
        assert_eq!(
            inner.take_idle(start + EXTRA_IDLE, tuning::DIRECT_IDLE_BACKSTOP),
            vec![peer(2)],
            "the extra goes after the extra idle, and the busy unit stays"
        );
    }

    /// **A send in flight keeps its peer in the ledger, whatever an older send of that peer does.** The connection of
    /// the older send closed, and the peer came back before that send ended.
    #[test]
    fn a_peer_with_a_send_in_flight_is_not_evicted() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let admission = SignalAdmission::new(1);
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), start);
        let old = admission.busy(peer(1));
        admission.lock().ceiling.unregister_quic(peer(1));
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), start);
        let send = admission.busy(peer(1));
        drop(old);

        let beside = admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(2), start);
        assert!(
            beside.evict.is_empty(),
            "a peer with a send in flight is not evicted: {beside:?}"
        );

        admission.lock().ceiling.unregister_quic(peer(2));
        drop(send);
        let after = admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(3), start);
        assert_eq!(after.evict, vec![peer(1)], "a peer with no send can go");
    }

    /// A send that starts when the ledger has no entry of the peer has no mark, so its end takes back none.
    #[test]
    fn a_send_with_no_mark_ends_no_mark() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        let early = admission.busy(peer(1));
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), Instant::now());
        let send = admission.busy(peer(1));
        drop(early);
        assert!(
            admission.is_busy(peer(1)),
            "the send that has a mark is still in flight"
        );
        drop(send);
        assert!(!admission.is_busy(peer(1)), "no send is in flight");
    }

    #[test]
    fn the_end_of_an_old_send_is_no_use_of_the_next_connection() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let opened = start + Duration::from_secs(5);
        let admission = SignalAdmission::new(1);
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), start);
        let old = admission.busy(peer(1));
        admission.lock().ceiling.unregister_quic(peer(1));
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), opened);
        drop(old);
        assert_eq!(
            admission.last_use(peer(1)),
            Some(opened),
            "the next connection was not used since it opened"
        );
    }

    /// The session of the peer keeps its place in the ledger while its connection closes and opens again, so the end of
    /// the send finds the mark.
    #[test]
    fn a_send_that_outlives_its_connection_beside_a_session_ends_its_mark() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let admission = SignalAdmission::new(1);
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), start);
        admission.lock().ceiling.register_session(peer(1), start);
        let send = admission.busy(peer(1));
        admission.lock().ceiling.unregister_quic(peer(1));
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), start);
        assert!(admission.is_busy(peer(1)), "the send is in flight");
        drop(send);
        let admitted = admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(2), start);
        assert_eq!(
            admitted.evict,
            vec![peer(1)],
            "a peer whose send ended can go"
        );
    }

    #[test]
    fn a_guard_ends_its_mark_one_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        admission
            .lock()
            .ceiling
            .register_quic_on_demand(peer(1), Instant::now());
        let (first, second) = (admission.busy(peer(1)), admission.busy(peer(1)));
        drop(first);
        assert!(
            admission.is_busy(peer(1)),
            "the second send is still in flight"
        );
        drop(second);
        assert!(!admission.is_busy(peer(1)), "both sends ended");
    }

    /// One source of truth for idle: the ledger's last use. A session goes a window after the last
    /// use of its peer, not a window after the first look of the sweep, and not a window after
    /// its connection closed, which would add a second window to the idle close of the connection.
    #[test]
    fn a_session_idles_out_a_window_after_its_last_use_not_after_the_first_look() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let hub = FakeHub::default();
        drop(admission.try_admit(peer(1), &hub).expect("room"));
        hub.attach(peer(1));
        admission.note_success(peer(1));
        let window = tuning::DIRECT_IDLE_BACKSTOP;
        let start = Instant::now();

        let mut inner = admission.lock();
        assert!(
            inner.take_idle(start + window / 2, window).is_empty(),
            "half a window after the last use"
        );
        assert_eq!(
            inner.take_idle(start + window, window),
            vec![peer(1)],
            "a window after the last use, not a window after the first look"
        );
    }

    /// A round in flight holds the peer: its session is not idle however long
    /// the round runs.
    #[test]
    fn a_round_in_flight_keeps_a_session_from_idling() {
        let _trace_guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let hub = FakeHub::default();
        let _guard = admission.try_admit(peer(1), &hub).expect("room");
        hub.attach(peer(1));
        admission.note_success(peer(1));
        let window = tuning::DIRECT_IDLE_BACKSTOP;
        let start = Instant::now();

        let mut inner = admission.lock();
        assert!(
            inner.take_idle(start, window).is_empty(),
            "no session idles while a round is in flight"
        );
        assert!(
            inner.take_idle(start + window * 3, window).is_empty(),
            "a round in flight still keeps the session from idling after three windows"
        );
    }

    /// Only a peer with a session can idle out.
    #[test]
    fn a_peer_with_no_session_is_never_idle() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(4);
        let hub = FakeHub::default();
        drop(admission.try_admit(peer(1), &hub).expect("room"));
        let window = tuning::DIRECT_IDLE_BACKSTOP;
        let start = Instant::now();

        let mut inner = admission.lock();
        assert!(
            inner.take_idle(start, window).is_empty(),
            "a peer with no session is never idle"
        );
        assert!(
            inner.take_idle(start + window * 3, window).is_empty(),
            "a peer with no session is not idle after three windows"
        );
    }

    /// The wait after a refusal doubles with each one in a row, stops at the
    /// longest, and starts over once the peer has taken a round.
    #[test]
    fn the_wait_after_a_refusal_doubles_up_to_the_longest_and_a_success_resets_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut backoff = RefusalBackoff::default();
        let bob = peer(1);
        let start = Instant::now();
        let first = tuning::CAP_REFUSAL_COOLDOWN;
        let longest = tuning::CAP_REFUSAL_COOLDOWN_MAX;

        backoff.note(bob, start);
        assert!(
            backoff.on_cooldown(&bob, start + first.saturating_sub(Duration::from_secs(1))),
            "the cooldown is still on one second before its length ends"
        );
        assert!(
            !backoff.on_cooldown(&bob, start + first),
            "the cooldown is over at its length"
        );

        let mut now = start + first;
        let mut window = first;
        while window < longest {
            backoff.note(bob, now);
            window = (window * 2).min(longest);
            assert!(
                backoff.on_cooldown(&bob, now + window / 2),
                "still waiting inside {window:?}"
            );
            assert!(
                !backoff.on_cooldown(&bob, now + window),
                "done after {window:?}"
            );
            now += window;
        }
        assert_eq!(
            window, longest,
            "the wait reaches the longest window after the doubling"
        );

        backoff.note(bob, now);
        assert!(
            !backoff.on_cooldown(&bob, now + longest),
            "the wait does not grow past the longest"
        );

        backoff.forget(&bob);
        backoff.note(bob, now);
        assert!(
            !backoff.on_cooldown(&bob, now + first),
            "a success started the wait over at the first"
        );
    }

    /// One peer's refusals do not make another peer wait.
    #[test]
    fn a_refusal_makes_only_that_peer_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut backoff = RefusalBackoff::default();
        let now = Instant::now();
        backoff.note(peer(1), now);
        assert!(
            backoff.on_cooldown(&peer(1), now),
            "a refused peer waits on its own cooldown"
        );
        assert!(
            !backoff.on_cooldown(&peer(2), now),
            "a refusal does not make peer 2 wait"
        );
    }

    /// A live gossip connection to the peer holds its session: a gossip neighbor never idles out.
    /// Once the connection is gone, the session is idle a window after its last use, with no second
    /// window added for the connection.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_live_connection_holds_a_session_until_it_closes() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::{AcceptError, ProtocolHandler, Router};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }
                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let bind = |hook: Option<ConnectionHook>| {
                    let relay_url = relay_url.clone();
                    async move {
                        let mut builder: endpoint::Builder =
                            iroh::Endpoint::builder(presets::Minimal)
                                .relay_mode(iroh::RelayMode::custom([relay_url]))
                                .clear_ip_transports();
                        if let Some(hook) = hook {
                            builder = builder.hooks(hook);
                        }
                        builder.bind().await.expect("bind an endpoint on the relay")
                    }
                };
                let admission = SignalAdmission::new(2);
                let hub = FakeHub::default();
                let server = bind(None).await;
                let router = Router::builder(server.clone())
                    .accept(net::ALPN, Hold)
                    .spawn();
                let client = bind(Some(admission.connection_hook())).await;
                let neighbor = server.id();
                drop(admission.try_admit(neighbor, &hub).expect("room"));
                hub.attach(neighbor);
                admission.note_success(neighbor);
                let relayed = iroh::EndpointAddr::new(neighbor).with_relay_url(relay_url.clone());
                let connection = client
                    .connect(relayed, net::ALPN)
                    .await
                    .expect("dial over the relay");
                let window = tuning::DIRECT_IDLE_BACKSTOP;
                let start = Instant::now();

                assert!(
                    admission.lock().take_idle(start, window).is_empty(),
                    "no session is idle on a fresh table"
                );
                assert!(
                    admission
                        .lock()
                        .take_idle(start + window * 3, window)
                        .is_empty(),
                    "a live connection holds the session"
                );

                connection.close(0u32.into(), b"done");
                connection.closed().await;
                let later = start + window * 3;
                assert_eq!(
                    admission.lock().take_idle(later, window),
                    vec![neighbor],
                    "a window after the last use, whatever the connection did"
                );
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The accept side watches every gossip connection it holds, so one that
    /// stays on the relay is closed. A connection that this node dialed needs
    /// the same watch, or a link can stay up on the relay for ever while its
    /// other end believes the policy keeps it off.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_gossip_connection_this_node_dialed_is_closed_when_it_stays_on_the_relay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use iroh::protocol::{AcceptError, ProtocolHandler, Router};

                #[derive(Debug, Clone, Copy)]
                struct Hold;
                impl ProtocolHandler for Hold {
                    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                        connection.closed().await;
                        Ok(())
                    }
                }
                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let bind = |hook: Option<ConnectionHook>| {
                    let relay_url = relay_url.clone();
                    async move {
                        let mut builder = iroh::Endpoint::builder(presets::Minimal)
                            .relay_mode(iroh::RelayMode::custom([relay_url]))
                            .clear_ip_transports();
                        if let Some(hook) = hook {
                            builder = builder.hooks(hook);
                        }
                        builder.bind().await.expect("bind an endpoint on the relay")
                    }
                };
                let admission = SignalAdmission::new(2);
                admission.watch_dialed_gossip(true);
                let server = bind(None).await;
                let router = Router::builder(server.clone())
                    .accept(net::ALPN, Hold)
                    .spawn();
                let client = bind(Some(admission.connection_hook())).await;
                let relayed =
                    iroh::EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());
                let connection = client
                    .connect(relayed, net::ALPN)
                    .await
                    .expect("dial over the relay");

                let closed = time::timeout(Duration::from_secs(25), connection.closed()).await;

                assert!(
                    closed.is_ok(),
                    "a dialed gossip connection left on the relay must be closed after the deadline"
                );
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// The end that dials must give gossip nothing to write on while the connection is on the
    /// relay. Here only the dialing end has no direct path, so the far end reads all that comes
    /// and counts what crossed the relay.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_dialed_gossip_connection_carries_nothing_over_the_relay() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                // Arc: the handler that the router clones and the test share one count.
                let crossed = Arc::new(AtomicUsize::new(0));
                let server = relay_endpoint(&relay_url, None, IpPaths::Cleared).await;
                let router = protocol::Router::builder(server.clone())
                    // Arc: the handler and the test read one count.
                    .accept(net::ALPN, Count(Arc::clone(&crossed)))
                    .spawn();
                let admission = SignalAdmission::new(2);
                admission.watch_dialed_gossip(true);
                let client = relay_endpoint(
                    &relay_url,
                    Some(admission.connection_hook()),
                    IpPaths::Cleared,
                )
                .await;
                let relayed =
                    iroh::EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());

                let connection = client
                    .connect(relayed, net::ALPN)
                    .await
                    .expect("the dial returns a connection, open or closed");
                if let Ok(mut stream) = connection.open_uni().await {
                    let _ = stream.write_all(&[7u8; 512]).await;
                    let _ = stream.finish();
                }
                time::sleep(Duration::from_secs(2)).await;

                assert_eq!(
                    crossed.load(Ordering::Relaxed),
                    0,
                    "bytes of the dialing end crossed the relay"
                );
                assert!(
                    connection.close_reason().is_some(),
                    "a link that never left the relay is closed"
                );
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// A pair that starts on the relay and finds its direct path a moment later connects, and
    /// gossip gets the connection with the direct path selected.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_dialed_gossip_connection_that_starts_on_the_relay_is_given_out_once_it_is_direct() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (relay_url, _relay_server) =
                    test_relay::spawn_plain().await.expect("local relay");
                let server = relay_endpoint(&relay_url, None, IpPaths::Kept).await;
                let router = protocol::Router::builder(server.clone())
                    // Arc: the handler needs a count, which this test does not read.
                    .accept(net::ALPN, Count(Arc::new(AtomicUsize::new(0))))
                    .spawn();
                let admission = SignalAdmission::new(2);
                admission.watch_dialed_gossip(true);
                let client =
                    relay_endpoint(&relay_url, Some(admission.connection_hook()), IpPaths::Kept)
                        .await;
                let relayed =
                    iroh::EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());

                let connection = client.connect(relayed, net::ALPN).await.expect("connect");

                assert!(
                    connection.close_reason().is_none(),
                    "a pair with a direct path keeps its link"
                );
                assert!(
                    payload_path::selected_is_direct(&connection),
                    "gossip got the connection while it was still on the relay"
                );
                router.shutdown().await.expect("shutdown");
                client.close().await;
            },
        );
    }

    /// Whether an endpoint of a relay test has UDP paths beside the relay.
    #[cfg(feature = "iroh-test-utils")]
    #[derive(Clone, Copy)]
    enum IpPaths {
        Kept,
        Cleared,
    }

    #[cfg(feature = "iroh-test-utils")]
    async fn relay_endpoint(
        relay_url: &iroh::RelayUrl,
        hook: Option<ConnectionHook>,
        ip: IpPaths,
    ) -> iroh::Endpoint {
        let mut builder = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(iroh::RelayMode::custom([relay_url.clone()]));
        if matches!(ip, IpPaths::Cleared) {
            builder = builder.clear_ip_transports();
        }
        if let Some(hook) = hook {
            builder = builder.hooks(hook);
        }
        builder.bind().await.expect("bind an endpoint on the relay")
    }

    /// Reads each stream of a connection and counts its bytes.
    #[cfg(feature = "iroh-test-utils")]
    #[derive(Debug, Clone)]
    // Arc: the handler that the router clones and the test share one count.
    struct Count(Arc<AtomicUsize>);

    #[cfg(feature = "iroh-test-utils")]
    impl protocol::ProtocolHandler for Count {
        async fn accept(&self, connection: Connection) -> Result<(), protocol::AcceptError> {
            while let Ok(mut stream) = connection.accept_uni().await {
                let read = stream.read_to_end(4096).await.unwrap_or_default();
                self.0.fetch_add(read.len(), Ordering::Relaxed);
            }
            Ok(())
        }
    }

    /// A node with an admission table at ceiling `cap`, and servers that report how
    /// each of its connections ended.
    #[cfg(feature = "iroh-test-utils")]
    #[tokio::test]
    async fn a_completed_dial_is_an_answer_for_a_minute_however_it_is_closed() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut fixture = Fixture::new(4).await;
        let second = Duration::from_secs(1);
        assert!(
            !fixture.admission.saw_answer(Instant::now()),
            "nobody answered yet"
        );
        let (_, connection) = fixture.dial().await;
        let answered = Instant::now();
        connection.close(GOSSIP_RELAY_REFUSED_CODE.into(), b"relay");
        assert!(
            fixture.admission.saw_answer(answered + 59 * second),
            "it still counts inside the minute, after a relay-only close"
        );
        assert!(
            !fixture.admission.saw_answer(answered + 61 * second),
            "it stops counting after the minute"
        );
        fixture.close().await;
    }

    #[cfg(feature = "iroh-test-utils")]
    #[tokio::test]
    async fn a_dial_that_nobody_answers_is_no_answer() {
        let _guard = ::habilis_network_test_tracing::init();
        let fixture = Fixture::new(4).await;
        let nobody = iroh::EndpointAddr::new(peer(9)).with_relay_url(fixture.relay_url.clone());
        let dial = fixture.node.connect(nobody, UNICAST_ALPN);
        let outcome = time::timeout(Duration::from_secs(2), dial).await;
        assert!(
            !matches!(outcome, Ok(Ok(_))),
            "nothing is there to answer the dial"
        );
        assert!(
            !fixture.admission.saw_answer(Instant::now()),
            "a failed dial proves nothing"
        );
        fixture.close().await;
    }

    #[cfg(feature = "iroh-test-utils")]
    #[tokio::test]
    async fn a_dial_that_comes_in_is_an_answer() {
        use iroh::protocol::{AcceptError, ProtocolHandler};

        #[derive(Debug, Clone)]
        struct Hold;
        impl ProtocolHandler for Hold {
            async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                connection.closed().await;
                Ok(())
            }
        }
        let _guard = ::habilis_network_test_tracing::init();
        let fixture = Fixture::new(4).await;
        let router = protocol::Router::builder(fixture.node.clone())
            .accept(UNICAST_ALPN, Hold)
            .spawn();
        let remote = Fixture::bind(&fixture.relay_url, None).await;
        let node =
            iroh::EndpointAddr::new(fixture.node.id()).with_relay_url(fixture.relay_url.clone());
        let connection = remote
            .connect(node, UNICAST_ALPN)
            .await
            .expect("dial the node");
        time::timeout(Duration::from_secs(10), async {
            while !fixture.admission.saw_answer(Instant::now()) {
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the handshake of an incoming dial is an answer");
        connection.close(0u32.into(), b"done");
        remote.close().await;
        router.shutdown().await.expect("the router shuts down");
        fixture.close().await;
    }

    #[cfg(feature = "iroh-test-utils")]
    #[tokio::test]
    async fn the_rendezvous_identity_is_no_answer_from_the_first_bind_on() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut fixture = Fixture::new(4).await;
        let beacon = Fixture::bind(&fixture.relay_url, None).await;
        let begun = BeaconBegun::default();
        fixture
            .admission
            .watch_own_beacon(beacon.id(), begun.clone());
        begun.set();
        fixture.dial_server(beacon).await;
        assert!(
            !fixture.admission.saw_answer(Instant::now()),
            "this run began to bind that identity, so it says nothing about another holder"
        );
        fixture.dial().await;
        assert!(
            fixture.admission.saw_answer(Instant::now()),
            "another identity counts as before"
        );
        fixture.close().await;
    }

    #[cfg(feature = "iroh-test-utils")]
    #[tokio::test]
    async fn the_rendezvous_identity_of_another_holder_is_an_answer() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut fixture = Fixture::new(4).await;
        let holder = Fixture::bind(&fixture.relay_url, None).await;
        fixture
            .admission
            .watch_own_beacon(holder.id(), BeaconBegun::default());
        fixture.dial_server(holder).await;
        assert!(
            fixture.admission.saw_answer(Instant::now()),
            "a node that never bound a beacon dialed the one of another"
        );
        fixture.close().await;
    }

    #[cfg(feature = "iroh-test-utils")]
    struct Fixture {
        admission: SignalAdmission,
        node: iroh::Endpoint,
        relay_url: iroh::RelayUrl,
        _relay_server: Box<dyn any::Any + Send>,
        reports: mpsc::UnboundedSender<(EndpointId, endpoint::ConnectionError)>,
        closed: mpsc::UnboundedReceiver<(EndpointId, endpoint::ConnectionError)>,
        servers: Vec<(iroh::Endpoint, protocol::Router)>,
    }

    #[cfg(feature = "iroh-test-utils")]
    impl Fixture {
        async fn new(cap: usize) -> Self {
            let (relay_url, relay_server) = test_relay::spawn_plain().await.expect("local relay");
            let admission = SignalAdmission::new(cap);
            let (reports, closed) = mpsc::unbounded_channel();
            let mut fixture = Self {
                node: Self::bind(&relay_url, Some(admission.connection_hook())).await,
                admission,
                relay_url,
                _relay_server: Box::new(relay_server),
                reports,
                closed,
                servers: Vec::new(),
            };
            fixture.servers.clear();
            fixture
        }

        async fn bind(relay_url: &iroh::RelayUrl, hook: Option<ConnectionHook>) -> iroh::Endpoint {
            let mut builder = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::custom([relay_url.clone()]))
                .clear_ip_transports();
            if let Some(hook) = hook {
                builder = builder.hooks(hook);
            }
            builder.bind().await.expect("bind an endpoint on the relay")
        }

        async fn close(self) {
            self.node.close().await;
            for (server, router) in self.servers {
                server.close().await;
                drop(router);
            }
        }

        /// The node dials a new server on the unicast protocol, as a send does: with a planned dial.
        async fn dial(&mut self) -> (EndpointId, Connection) {
            self.dial_with(None).await
        }

        /// As [`Self::dial`], and the server binds with `hook`.
        async fn dial_with(&mut self, hook: Option<ConnectionHook>) -> (EndpointId, Connection) {
            let server = Self::bind(&self.relay_url, hook).await;
            self.dial_server(server).await
        }

        async fn dial_server(&mut self, server: iroh::Endpoint) -> (EndpointId, Connection) {
            use iroh::protocol::{AcceptError, ProtocolHandler, Router};

            #[derive(Debug, Clone)]
            struct Report(
                EndpointId,
                mpsc::UnboundedSender<(EndpointId, endpoint::ConnectionError)>,
            );
            impl ProtocolHandler for Report {
                async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                    let reason = connection.closed().await;
                    let _ = self.1.send((self.0, reason));
                    Ok(())
                }
            }
            let id = server.id();
            let reports = self.reports.clone();
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, Report(id, reports))
                .spawn();
            let relayed = iroh::EndpointAddr::new(id).with_relay_url(self.relay_url.clone());
            self.admission.plan_dial(id, false, DialReason::Demand);
            let connection = self
                .node
                .connect(relayed, UNICAST_ALPN)
                .await
                .expect("dial over the relay");
            self.servers.push((server, router));
            (id, connection)
        }

        /// The next connection that a server saw close, within `within`.
        async fn next_closed(
            &mut self,
            within: Duration,
        ) -> Option<(EndpointId, endpoint::ConnectionError)> {
            time::timeout(within, self.closed.recv())
                .await
                .ok()
                .flatten()
        }

        async fn shutdown(self) {
            for (_, router) in self.servers {
                router.shutdown().await.expect("shutdown");
            }
            self.node.close().await;
        }
    }

    /// **Two live connections of one peer.** A session may be detached only when no connection
    /// of the pair reads below UDP. The table reads every live connection, not the first.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn the_table_reads_every_live_connection_of_a_peer() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut fixture = Fixture::new(4).await;
                let (peer, first) = fixture.dial().await;
                assert!(
                    fixture.admission.any_connection_not_udp(peer),
                    "one relay connection reads below UDP"
                );
                let relayed =
                    iroh::EndpointAddr::new(peer).with_relay_url(fixture.relay_url.clone());
                let second = fixture
                    .node
                    .connect(relayed, UNICAST_ALPN)
                    .await
                    .expect("a second connection over the relay");
                first.close(0u32.into(), b"done");
                first.closed().await;
                assert!(
                    fixture.admission.any_connection_not_udp(peer),
                    "the second connection is still live and reads below UDP"
                );
                second.close(0u32.into(), b"done");
                second.closed().await;
                assert!(
                    !fixture.admission.any_connection_not_udp(peer),
                    "no live connection is left"
                );
                fixture.shutdown().await;
            },
        );
    }

    /// **The ceiling of direct connections.** A node whose ceiling is 4 dials five peers over
    /// the unicast protocol. The fifth connection is admitted, and the least recently used
    /// one is closed with the `EVICTED` code, which the peer reads.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_fifth_unicast_connection_at_a_ceiling_of_four_evicts_the_least_recently_used() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                use super::super::webrtc::close_code::EVICTED;

                let mut fixture = Fixture::new(4).await;
                let mut conns = Vec::new();
                for _ in 0..5 {
                    conns.push(fixture.dial().await);
                }
                let first = conns[0].0;

                let (peer, reason) = fixture
                    .next_closed(Duration::from_secs(10))
                    .await
                    .expect("a connection must be evicted");
                assert_eq!(peer, first, "the least recently used goes");
                let endpoint::ConnectionError::ApplicationClosed(close) = &reason else {
                    panic!("expected the EVICTED code, got {reason:?}");
                };
                assert_eq!(
                    close.error_code.into_inner(),
                    u64::from(EVICTED),
                    "the least recently used connection is closed with the evicted code"
                );
                assert!(
                    fixture
                        .next_closed(Duration::from_millis(500))
                        .await
                        .is_none(),
                    "exactly one eviction"
                );
                for (_, connection) in &conns[1..] {
                    assert!(connection.close_reason().is_none(), "the others stay open");
                }
                fixture.shutdown().await;
            },
        );
    }

    /// **The evicted peer backs off.** The node that reads the `EVICTED` code on a connection
    /// holds its proactive dials to the evictor for a while. The node that evicted does not
    /// back off.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_peer_that_reads_the_evicted_code_backs_off_from_the_evictor() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut fixture = Fixture::new(1).await;
                let evicted = SignalAdmission::new(8);
                let (first, _first_conn) = fixture.dial_with(Some(evicted.connection_hook())).await;
                let _second = fixture.dial().await;
                let (peer, _) = fixture
                    .next_closed(Duration::from_secs(10))
                    .await
                    .expect("a connection must be evicted");
                assert_eq!(peer, first, "the first one is evicted");

                let me = fixture.node.id();
                let mut backed_off = false;
                for _ in 0..40 {
                    backed_off = evicted.evicted_recently(me);
                    if backed_off {
                        break;
                    }
                    time::sleep(Duration::from_millis(50)).await;
                }
                assert!(backed_off, "the evicted peer holds its proactive dials");
                assert!(
                    !fixture.admission.evicted_recently(first),
                    "the evictor does not back off"
                );
                fixture.shutdown().await;
            },
        );
    }

    /// **A connection that closes leaves the ledger.** Four connections at a ceiling of four; one
    /// closes on its own (an idle close, a reset). The count falls to three, and the next newcomer
    /// evicts nobody. A unit that is a ghost keeps the count at the ceiling for ever, and every newcomer
    /// then evicts a live peer.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_connection_that_closes_leaves_the_ledger() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut fixture = Fixture::new(4).await;
                let mut conns = Vec::new();
                for _ in 0..4 {
                    conns.push(fixture.dial().await);
                }
                assert_eq!(
                    fixture.admission.direct_units(),
                    4,
                    "a closed connection leaves the ledger at four units"
                );

                conns[0].1.close(0u32.into(), b"idle");
                for _ in 0..40 {
                    fixture.admission.lock().sample();
                    if fixture.admission.direct_units() == 3 {
                        break;
                    }
                    time::sleep(Duration::from_millis(50)).await;
                }
                assert_eq!(
                    fixture.admission.direct_units(),
                    3,
                    "the closed connection left the ledger"
                );

                let _fifth = fixture.dial().await;
                // The first server saw its connection close by us, which is not an eviction.
                let mut evicted = Vec::new();
                while let Some((peer, reason)) =
                    fixture.next_closed(Duration::from_millis(700)).await
                {
                    if let endpoint::ConnectionError::ApplicationClosed(close) = &reason
                        && close.error_code.into_inner()
                            == u64::from(super::super::webrtc::close_code::EVICTED)
                    {
                        evicted.push(peer);
                    }
                }
                assert!(
                    evicted.is_empty(),
                    "a fifth dial at three units evicts nobody: {evicted:?}"
                );
                fixture.shutdown().await;
            },
        );
    }

    /// The ledger has an entry for each open connection. So a send that starts with no entry is on a connection that is
    /// closed, and it cannot need a mark.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_connection_of_a_peer_with_no_entry_is_closed() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut fixture = Fixture::new(1).await;
                let (first, connection) = fixture.dial().await;
                assert!(
                    fixture.admission.last_use(first).is_some(),
                    "an open connection has an entry"
                );
                let _second = fixture.dial().await;
                assert!(
                    fixture.admission.last_use(first).is_none(),
                    "the eviction takes the entry"
                );
                assert!(
                    connection.open_bi().await.is_err(),
                    "no send goes out on the connection of a peer with no entry"
                );
                fixture.shutdown().await;
            },
        );
    }

    /// A connection with a send in flight is never evicted: the next least recently used
    /// one goes instead.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn a_busy_connection_is_not_evicted() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut fixture = Fixture::new(2).await;
                let (first, first_conn) = fixture.dial().await;
                let (second, _second_conn) = fixture.dial().await;
                let _busy = fixture.admission.busy(first);

                let _third = fixture.dial().await;

                let (peer, _) = fixture
                    .next_closed(Duration::from_secs(10))
                    .await
                    .expect("a connection must be evicted");
                assert_eq!(peer, second, "the busy first connection is skipped");
                assert!(
                    first_conn.close_reason().is_none(),
                    "the busy one stays open"
                );
                fixture.shutdown().await;
            },
        );
    }

    /// When every candidate is busy the newcomer is still admitted, as an extra: it takes no unit,
    /// so the count stays at the ceiling, and nothing is evicted. When the sends end, the next
    /// admission evicts again, and the extra is not its victim.
    #[cfg(feature = "iroh-test-utils")]
    #[test]
    fn when_every_connection_is_busy_the_newcomer_is_admitted_as_an_extra() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut fixture = Fixture::new(1).await;
                let (first, _first_conn) = fixture.dial().await;
                let busy = fixture.admission.busy(first);

                let (second, _second_conn) = fixture.dial().await;

                assert!(
                    fixture
                        .next_closed(Duration::from_millis(1500))
                        .await
                        .is_none(),
                    "nobody is evicted while the only candidate is busy"
                );
                assert!(
                    fixture.admission.is_extra(second),
                    "the newcomer took no unit: it is an extra"
                );
                assert_eq!(
                    (
                        fixture.admission.direct_units(),
                        fixture.admission.over_ceiling()
                    ),
                    (1, 0),
                    "the count stays at the ceiling, and nothing is over it"
                );

                drop(busy);
                let _third = fixture.dial().await;
                let (evicted, _) = fixture
                    .next_closed(Duration::from_secs(10))
                    .await
                    .expect("once the send has ended an admission evicts again");
                assert_eq!(evicted, first, "the extra is not the victim");
                fixture.shutdown().await;
            },
        );
    }
}
