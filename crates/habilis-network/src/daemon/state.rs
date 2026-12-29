pub(crate) mod card_addresses;
mod collection_sizes;
mod event_loop_state;
mod exposure;

mod ask_budget;
mod claim_readings;
mod gossip_msgs;
mod heal_anchor;
mod heard_book;
mod holder_reading;
mod idle_counters;
mod join_ask;
mod key_of_error;
mod latch;
mod link_loss_plan;
mod mesh_chunks;
mod mesh_secrets;
mod ping_round;
mod placement;
mod proof_book;
mod proof_exchange;
mod quiet_book;
mod refusals;
mod screen;
mod socket_bytes;
mod state_init;
mod wire_out_tally;

mod beacon_note;
mod direct_counts;
mod direct_state;
#[cfg(feature = "multihop")]
mod early_vector;
mod overlay;
mod own_run_gate;
#[cfg(feature = "multihop")]
mod parked_link_states;
mod peer_info_flood;
mod reach;
mod rendezvous_flag;
mod rival_flag;
mod roster_entry;
mod roster_snapshot;
mod standing;
mod syncing;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
mod test_drop;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
mod test_hold;
mod visit;
mod watchdog;

use std::time::Duration;

use iroh::EndpointId;

use crate::util::clock;

use crate::util::tuning;

pub use event_loop_state::EventLoopState;
pub(crate) use event_loop_state::{ChannelDocs, LiveRun};
#[cfg(test)]
pub(crate) use event_loop_state::{PENDING_SEAL_KEY_TTL, PENDING_SEAL_KEYS_CAP};

pub(crate) use collection_sizes::CollectionSizes;
pub(crate) use exposure::Exposure;
pub(crate) use gossip_msgs::{GossipMsgs, by_variant, gossip_msgs_delta};
pub(crate) use heal_anchor::HealAnchor;
pub(crate) use heard_book::HeardBook;
#[cfg(all(unix, feature = "host"))]
pub(crate) use idle_counters::note_ppid_wake;
pub(crate) use idle_counters::{IdleCounters, note_sampler_wake};
pub(crate) use join_ask::JoinAsk;
pub(crate) use latch::Latch;
pub(crate) use link_loss_plan::LinkLossPlan;
pub(crate) use mesh_chunks::MeshChunks;
pub(crate) use mesh_secrets::MeshSecrets;
pub(crate) use ping_round::PingRound;
pub(crate) use quiet_book::QuietBook;
pub(crate) use socket_bytes::{SocketBytes, socket_delta};
pub(crate) use state_init::{FrameOverheads, RunKeys, StateInit};
#[cfg(test)]
pub(crate) use wire_out_tally::FrameClass;
#[cfg(test)]
pub(crate) use wire_out_tally::app_frame_with_tag;
pub(crate) use wire_out_tally::{Arrival, FrameShape, WireOut, WireOutTally, by_arrival, by_class};

pub(crate) use beacon_note::BeaconNote;
pub(crate) use claim_readings::ClaimReadings;
pub(crate) use direct_counts::DirectCounts;
pub(crate) use direct_state::{DirectState, ProbeId};
#[cfg(feature = "multihop")]
pub(crate) use early_vector::EarlyVector;
pub(crate) use holder_reading::{HolderNews, HolderReading};
pub use key_of_error::KeyOfError;
pub(crate) use overlay::Overlay;
#[cfg(feature = "multihop")]
pub(crate) use parked_link_states::ParkedLinkStates;
pub(crate) use peer_info_flood::PeerInfoFlood;
pub use reach::Reach;
pub(crate) use rendezvous_flag::RendezvousFlag;
pub(crate) use rival_flag::RivalFlag;
pub use roster_entry::RosterEntry;
pub use roster_snapshot::RosterSnapshot;
pub(crate) use standing::Standing;
pub use syncing::Syncing;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub use test_drop::TestDrop;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub(crate) use test_hold::TestHold;
/// How long after it let go of the rendezvous a node wants it again. Every node waits the same
/// period, plus a share of up to half of it that the id of the node fixes: the pubkey bytes are
/// uniform, so n members do not come back together.
fn rendezvous_return_after(local: EndpointId) -> Duration {
    let period = tuning::rendezvous_periodic_return();
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&local.as_bytes()[..8]);
    let share_ms = u64::from_le_bytes(prefix) % (clock::millis_saturating(period) / 2).max(1);
    period + Duration::from_millis(share_ms)
}

/// The most link vectors that wait for the binding of their author: one per author, and a mesh
/// holds fewer members than this. A flood of authors that never bind cannot grow the park.
#[cfg(feature = "multihop")]
const MAX_PARKED_LINK_STATES: usize = 256;

#[cfg(test)]
mod tests {
    use super::{
        DirectCounts, DirectState, Duration, EndpointId, EventLoopState, KeyOfError, PingRound,
        Reach, RivalFlag,
    };
    use crate::daemon::cohost_arm;
    use crate::daemon::state::{Overlay, PeerInfoFlood, RendezvousFlag, Standing};
    use crate::protocol::{
        AppFrameParams, AuthorKey, MeshId, Message, MessageBody, MessageId, Nickname, UnixSecs,
    };
    use crate::testing::{
        addresses_of_each_kind, endpoint_id, fresh_state, fresh_state_with_book,
        fresh_state_without_member_key, nick, test_key,
    };
    use crate::transport::BeaconBegun;
    use habilis_network_util::js_number::JsUint;

    /// The seal key of a key is kept only for a key that is a peer, quiet or named, so the roster
    /// bounds the map. The accessor reads it, and the key leaves with the roster entry.
    #[test]
    fn a_seal_key_is_kept_for_a_known_key_only_and_leaves_with_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (peer, quiet, named, stranger) = (
            test_key("peer"),
            test_key("quiet"),
            test_key("named"),
            test_key("stranger"),
        );
        state.peers.insert(peer);
        state.quiet.insert(quiet);
        state.names.insert(named, nick("named"));
        let seal = x25519_dalek::PublicKey::from([3u8; 32]);

        for key in [peer, quiet, named, stranger] {
            state.note_seal_key(key, seal, Instant::now());
        }

        for kept in [peer, quiet, named] {
            assert_eq!(
                state.seal_key_of(&kept),
                Some(&seal),
                "a known key keeps its seal key"
            );
        }
        assert_eq!(
            state.seal_key_of(&stranger),
            None,
            "a key that nobody knows keeps none"
        );
        assert_eq!(
            state.seal_keys.len(),
            3,
            "the map holds the known keys only"
        );

        state.forget_key(peer);
        assert_eq!(
            state.seal_key_of(&peer),
            None,
            "the seal key leaves with its key"
        );
    }

    /// The queue of the seal keys that wait for a join is bounded and short-lived: it holds 64 keys,
    /// the oldest goes first, and a key older than 90 s is dropped. A key that said goodbye is a
    /// replay, so it does not wait.
    #[test]
    fn the_seal_keys_that_wait_for_a_join_are_few_and_fresh_and_never_a_goodbye() {
        use super::{PENDING_SEAL_KEY_TTL, PENDING_SEAL_KEYS_CAP};
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let now = Instant::now();
        let seal = x25519_dalek::PublicKey::from([2u8; 32]);
        let keys: Vec<AuthorKey> = (0..=PENDING_SEAL_KEYS_CAP)
            .map(|number| test_key(&format!("waiting {number}")))
            .collect();

        for key in &keys {
            state.note_seal_key(*key, seal, now);
        }
        assert_eq!(
            state.pending_seal_key_count(),
            PENDING_SEAL_KEYS_CAP,
            "the queue passed its cap"
        );
        state.apply_pending_seal_key(keys[0], now);
        assert_eq!(
            state.seal_key_of(&keys[0]),
            None,
            "the oldest key stayed when the queue was full"
        );
        state.apply_pending_seal_key(keys[1], now + PENDING_SEAL_KEY_TTL);
        assert_eq!(
            state.seal_key_of(&keys[1]),
            Some(&seal),
            "a key at the age of the TTL was dropped"
        );
        let late = keys[2];
        state.apply_pending_seal_key(late, now + PENDING_SEAL_KEY_TTL + Duration::from_secs(1));
        assert_eq!(
            state.seal_key_of(&late),
            None,
            "a key past the TTL was applied"
        );

        let gone = test_key("goodbye");
        state.note_stranger_left(gone);
        state.note_seal_key(gone, seal, now);
        state.peers.insert(gone);
        state.apply_pending_seal_key(gone, now);
        assert_eq!(
            state.seal_key_of(&gone),
            None,
            "a key that said goodbye kept a seal key"
        );
    }

    /// The proof of a session is signed by the member key, over the session key, the nickname and
    /// the mesh. The session key signs frames, so a proof signed by it would prove nothing.
    #[test]
    fn the_proof_of_a_session_is_signed_by_the_member_key() {
        use crate::protocol::identity;
        let state = fresh_state();
        let mesh = MeshId::from("💬test");
        let proof = state
            .own_proof(&nick("alice"), &mesh, 7)
            .expect("a member key");
        assert_eq!(
            proof.identity,
            state
                .member_identity
                .as_ref()
                .expect("a member key")
                .public(),
            "the member key signs the proof"
        );
        assert!(
            identity::verify_proof(&proof, &state.identity.author_key(), "alice", mesh.as_ref()),
            "the proof binds the session key, the nickname and the mesh"
        );
    }

    /// A receiver holds the proof in a `joined` frame when it verifies for the author, and holds
    /// nothing for a proof of another nickname or for an empty body.
    #[test]
    fn a_joined_frame_proof_is_held_when_it_verifies() {
        let sender = fresh_state();
        let mut receiver = fresh_state();
        let mesh = MeshId::from("💬test");
        let key = sender.identity.author_key();
        let own: Message = Message::new_joined_with_proof(
            &mesh,
            &nick("alice"),
            &sender
                .own_proof(&nick("alice"), &mesh, 1)
                .expect("a member key"),
        );
        receiver.note_joined_proof(&own.sign(&sender.identity), &mesh, &nick("reader"), true);
        assert!(
            receiver.proofs.proof_of(&key).is_some(),
            "the proof is held"
        );

        let mut other = fresh_state();
        let forged = Message::new_joined_with_proof(
            &mesh,
            &nick("bob"),
            &sender
                .own_proof(&nick("alice"), &mesh, 1)
                .expect("a member key"),
        );
        other.note_joined_proof(&forged.sign(&sender.identity), &mesh, &nick("reader"), true);
        assert!(
            other.proofs.proof_of(&key).is_none(),
            "a proof of another nickname is not held"
        );
        let thief = fresh_state();
        let stolen = Message::new_joined_with_proof(
            &mesh,
            &nick("alice"),
            &sender
                .own_proof(&nick("alice"), &mesh, 1)
                .expect("a member key"),
        )
        .sign(&thief.identity);
        other.note_joined_proof(&stolen, &mesh, &nick("reader"), true);
        assert!(
            other
                .proofs
                .proof_of(&thief.identity.author_key())
                .is_none(),
            "a proof body of another session, replayed under a new key, is not held"
        );
        let empty = Message::new_joined(&mesh, &nick("alice")).sign(&sender.identity);
        other.note_joined_proof(&empty, &mesh, &nick("reader"), true);
        assert!(
            other.proofs.proof_of(&key).is_none(),
            "an empty body holds no proof"
        );
    }

    /// A proof request for this node gets one answer with a proof that verifies. A request for
    /// another node gets none, and the answers stop at the per-minute cap.
    #[test]
    fn a_proof_request_is_answered_once_in_the_cap() {
        let mut state = fresh_state();
        let mesh = MeshId::from("💬test");
        let me = nick("alice");
        let asker = AuthorKey::from([200u8; 32]);
        let now = Instant::now();
        assert!(
            state
                .proof_answer(&AuthorKey::from([7u8; 32]), &asker, &me, &mesh, now)
                .is_none(),
            "a request for another node gets no answer"
        );
        let answer: messages::Verified = state
            .proof_answer(&state.identity.author_key(), &asker, &me, &mesh, now)
            .expect("a request for this node gets an answer");
        let proof = answer.joined_proof().expect("the answer holds a proof");
        assert!(
            protocol::identity::verify_proof(
                &proof,
                &state.identity.author_key(),
                "alice",
                mesh.as_ref()
            ),
            "the proof in the answer verifies"
        );
        let askers: Vec<AuthorKey> = (1..=100u8)
            .map(|index| AuthorKey::from([index; 32]))
            .collect();
        let mut answered = 0;
        for other in &askers {
            if state
                .proof_answer(&state.identity.author_key(), other, &me, &mesh, now)
                .is_some()
            {
                answered += 1;
            }
        }
        assert_eq!(answered + 1, 30, "the answers stop at the per-minute cap");
    }

    /// A node with no member key answers no proof request, and it spends no slot of the cap: a
    /// slot spent for it would count a refusal for an answer that the node could never send.
    #[test]
    fn a_node_with_no_member_key_spends_no_slot_of_the_answer_cap() {
        let mut state = fresh_state_without_member_key();
        let mesh = MeshId::from("💬test");
        let me = nick("alice");
        let asker = AuthorKey::from([200u8; 32]);
        let now = Instant::now();
        let own = state.identity.author_key();

        for _ in 0..2 {
            assert!(
                state.proof_answer(&own, &asker, &me, &mesh, now).is_none(),
                "a node with no member key has no answer to give"
            );
        }

        assert_eq!(
            state.proofs.answers_refused(),
            0,
            "no answer was refused, because none was ever possible"
        );
    }

    /// An alive frame from a roster member whose session has no proof asks once. An alive frame
    /// from a stranger asks never, and a held proof asks never.
    #[test]
    fn an_alive_frame_without_a_proof_asks_once() {
        let mut state = fresh_state();
        let peer = fresh_state();
        let mesh = MeshId::from("💬test");
        let me = nick("alice");
        let alive: messages::Verified =
            Message::new_alive(&mesh, &nick("bob")).sign(&peer.identity);
        assert!(
            state.proof_request_for(&alive, &me, &mesh).is_none(),
            "a stranger gets no request"
        );
        state.peers.insert(alive.key());
        let request = state
            .proof_request_for(&alive, &me, &mesh)
            .expect("a roster member without a proof is asked");
        assert_eq!(
            request.kind,
            protocol::MessageKind::ProofRequest {
                to: peer.identity.author_key()
            },
            "the request names the member"
        );
        let again = state
            .proof_request_for(&alive, &me, &mesh)
            .expect("the request did not go out yet");
        let bytes_of =
            |frame: &messages::Verified| frame.serialize().expect("serialize").into_bytes();
        assert_ne!(
            bytes_of(&again),
            bytes_of(&request),
            "a request that goes again is a new frame: the mesh carries a frame once"
        );
        state.note_proof_request_sent(&alive.key(), None);
        assert!(
            state.proof_request_for(&alive, &me, &mesh).is_none(),
            "after a send the session waits for its back-off"
        );
    }

    /// A member that crashed never says goodbye, so its session must not stay live for ever: when
    /// the book is full, the sessions of members that left the roster make room for new ones.
    #[test]
    fn crashed_members_do_not_fill_the_proof_book() {
        let mut receiver = fresh_state();
        let mesh = MeshId::from("💬test");
        let mut newest = None;
        for index in 0..QUIET_CAP + 100 {
            let member = protocol::identity::Identity::generate();
            let session = protocol::identity::Identity::generate();
            let name = nick(&format!("peer-{index}"));
            let proof: protocol::identity::IdentityProof = member.prove(
                &session.author_key(),
                name.as_ref(),
                mesh.as_ref(),
                JsUint::from(1),
            );
            let joined = Message::new_joined_with_proof(&mesh, &name, &proof).sign(&session);
            receiver.note_joined_proof(&joined, &mesh, &nick("reader"), true);
            newest = Some(session.author_key());
        }
        let newest: AuthorKey = newest.expect("the loop ran");
        assert!(
            receiver.proofs.proof_of(&newest).is_some(),
            "the newest session verifies after more crashes than the cap"
        );
    }

    /// A node that joins a mesh of 96 is asked by every peer in the same minute. Each asker gets
    /// its answer: the node-wide cap grows with the roster.
    #[test]
    fn every_asker_of_a_mesh_of_96_is_answered() {
        let mut state = fresh_state();
        let mesh = MeshId::from("💬test");
        let me = nick("alice");
        for index in 0..96 {
            state.peers.insert(test_key(&format!("peer-{index}")));
        }
        let now = Instant::now();
        let mut answered = 0;
        for index in 0..96u8 {
            let asker = AuthorKey::from([index; 32]);
            if state
                .proof_answer(&state.identity.author_key(), &asker, &me, &mesh, now)
                .is_some()
            {
                answered += 1;
            }
        }
        assert_eq!(answered, 96, "every asker of a mesh of 96 gets its answer");
    }

    /// A member restarts and its `joined` frame is lost. Its first frame is an `alive`, which the gate
    /// refuses the roster, for the nickname is bound. The session is asked for its proof all the same,
    /// since the proof is the way in; a stranger under a free nickname is no member of the roster and
    /// gets no request.
    #[test]
    fn a_session_of_a_bound_nickname_that_missed_its_joined_frame_is_asked_for_its_proof() {
        let mut receiver = fresh_state();
        let mesh = MeshId::from("💬test");
        let bound = fresh_state();
        let restarted = fresh_state();
        let stranger = fresh_state();
        let me = nick("reader");
        receiver.peers.insert(bound.identity.author_key());
        let proof = protocol::identity::Identity::generate().prove(
            &bound.identity.author_key(),
            "alice",
            mesh.as_ref(),
            JsUint::from(1),
        );
        assert!(
            receiver.proofs.accept(
                &bound.identity.author_key(),
                &nick("alice"),
                &mesh,
                proof,
                |_| true
            ),
            "the nickname alice is bound to the member of the first session"
        );
        let alive_of = |sender: &EventLoopState, name: &str| -> messages::Verified {
            Message::new_alive(&mesh, &nick(name)).sign(&sender.identity)
        };

        assert!(
            receiver
                .proof_request_for(&alive_of(&restarted, "alice"), &me, &mesh)
                .is_some(),
            "a session of the bound nickname with no proof is asked"
        );
        assert!(
            receiver
                .proof_request_for(&alive_of(&stranger, "carol"), &me, &mesh)
                .is_none(),
            "a stranger under a free nickname is not asked"
        );
    }

    /// A restart makes a second session of one member under one nickname. The proof is keyed by the
    /// session key, and a member holds one session, the newest: the proof of the run 2 session
    /// replaces the proof of the run 1 session, and the caller hears of the one that went.
    #[test]
    fn the_session_of_a_newer_run_replaces_the_session_of_the_same_member() {
        let first = fresh_state();
        let second = fresh_state();
        let mut receiver = fresh_state();
        let mesh = MeshId::from("💬test");
        let shared = nick("alice");
        let member = protocol::identity::Identity::generate();
        let (old, new) = (first.identity.author_key(), second.identity.author_key());
        for (sender, run) in [(&first, 1), (&second, 2)] {
            receiver.peers.insert(sender.identity.author_key());
            let proof = member.prove(
                &sender.identity.author_key(),
                "alice",
                mesh.as_ref(),
                JsUint::saturating(run),
            );
            let joined =
                Message::new_joined_with_proof(&mesh, &shared, &proof).sign(&sender.identity);
            receiver.note_joined_proof(&joined, &mesh, &nick("reader"), true);
        }

        assert!(
            receiver.proofs.proof_of(&old).is_none(),
            "the old session is dropped"
        );
        assert!(
            receiver.proofs.proof_of(&new).is_some(),
            "the new session is held"
        );
        assert_eq!(
            receiver.proofs.take_replaced(),
            [old],
            "the old session is reported"
        );
    }

    /// A receiver binds a nickname to the member key whose proof it held first. The proof of another
    /// member for the same nickname is not held, while the session of the first is in the roster. The
    /// binding is the view of one receiver and not a global order: each of the two members is the
    /// other for the other one, and both hear the join error.
    #[test]
    fn a_second_member_cannot_prove_a_nickname_that_a_roster_session_binds() {
        let (first, second) = (fresh_state(), fresh_state());
        let mut receiver = fresh_state();
        let mesh = MeshId::from("💬test");
        let shared = nick("alice");
        receiver.peers.insert(first.identity.author_key());
        receiver.peers.insert(second.identity.author_key());
        let joined_first: messages::Verified = first.own_joined(&mesh, &shared);
        let joined_second: messages::Verified = second.own_joined(&mesh, &shared);

        receiver.note_joined_proof(&joined_first, &mesh, &nick("reader"), true);
        receiver.note_joined_proof(&joined_second, &mesh, &nick("reader"), true);

        assert!(
            receiver
                .proofs
                .proof_of(&first.identity.author_key())
                .is_some(),
            "the first member binds the nickname"
        );
        assert!(
            receiver
                .proofs
                .proof_of(&second.identity.author_key())
                .is_none(),
            "the second member's proof for the same nickname is not held"
        );
        assert_eq!(receiver.proofs.bound_refused(), 1, "the refusal is counted");
    }

    /// The nickname of this node is bound to its member key: the proof of another member for it is not held.
    #[test]
    fn a_proof_of_another_member_for_our_nickname_is_not_held() {
        let mut ours = fresh_state();
        let other = fresh_state();
        let mesh = MeshId::from("💬test");
        let mine = nick("alice");
        let joined: messages::Verified = other.own_joined(&mesh, &mine);

        ours.note_joined_proof(&joined, &mesh, &mine, true);
        assert!(
            ours.proofs.proof_of(&other.identity.author_key()).is_none(),
            "the proof is not held: our nickname is not up for binding"
        );
    }

    /// The proof of a session names the nickname that it proved. A session of our own member that proved `bob`
    /// has no proof for our nickname `alice`: its frames under `alice` are not admitted on the proof for `bob`.
    #[test]
    fn a_proof_for_another_nickname_does_not_admit_a_session_under_our_nickname() {
        let mut ours = fresh_state();
        let mut session = fresh_state();
        session.member_identity = ours.member_identity.clone();
        let mesh = MeshId::from("💬test");
        let (mine, other_name) = (nick("alice"), nick("bob"));
        let for_bob: messages::Verified = session.own_joined(&mesh, &other_name);
        ours.note_joined_proof(&for_bob, &mesh, &mine, true);
        assert!(
            ours.proofs
                .proof_of(&session.identity.author_key())
                .is_some(),
            "the proof for bob is held"
        );
        let as_alice: messages::Verified = Message::new_alive(&mesh, &mine).sign(&session.identity);

        assert!(
            !ours.admits_session(&as_alice, &mine),
            "the session that proved bob was admitted under our nickname on the proof for bob"
        );
    }

    /// The same for the report of a newer run of our own member: a proof for another nickname with a higher
    /// run does not show that a newer run of this member is active under our nickname.
    #[test]
    fn a_proof_for_another_nickname_is_no_newer_run_under_our_nickname() {
        let mut ours = fresh_state();
        let session = protocol::identity::Identity::generate();
        let member = ours
            .member_identity
            .clone()
            .expect("a test state has a member key");
        let mesh = MeshId::from("💬test");
        let (mine, other_name) = (nick("alice"), nick("bob"));
        let proof = member.prove(&session.author_key(), "bob", mesh.as_ref(), JsUint::from(6));
        let for_bob: messages::Verified =
            Message::new_joined_with_proof(&mesh, &other_name, &proof).sign(&session);
        ours.note_joined_proof(&for_bob, &mesh, &mine, true);
        let as_alice: messages::Verified = Message::new_alive(&mesh, &mine).sign(&session);

        assert_eq!(
            ours.newer_run_of_our_member(&as_alice, &mine),
            None,
            "a proof for bob with a higher run was taken as a newer run of our member under our nickname"
        );
    }

    /// A nickname is a label that two live sessions can share. A request names one session, and only
    /// that session answers it: the other one holds the same nickname and stays silent.
    #[test]
    fn a_request_names_one_session_when_two_live_sessions_share_a_nickname() {
        let (first, mut second) = (fresh_state(), fresh_state());
        let mut joiner = fresh_state();
        let mesh = MeshId::from("💬test");
        let (shared, joiner_name) = (nick("alice"), nick("bob"));
        joiner.peers.insert(first.identity.author_key());
        joiner.peers.insert(second.identity.author_key());
        let alive: messages::Verified = Message::new_alive(&mesh, &shared).sign(&first.identity);

        let request = joiner
            .proof_request_for(&alive, &joiner_name, &mesh)
            .expect("the joiner asks the first session");
        let protocol::MessageKind::ProofRequest { to } = &request.kind else {
            panic!("the joiner sent a proof request");
        };
        let now = Instant::now();
        let asker = request.key();

        assert!(
            second
                .proof_answer(to, &asker, &shared, &mesh, now)
                .is_none(),
            "the second session shares the nickname and is not the one that was asked"
        );
    }

    /// Two nodes, end to end at state level: a joiner that missed the `joined` frame of a member
    /// sees its alive frame, asks once, gets the answer, and holds a proof that verifies. The
    /// restart half (a new session replaces the old one) waits for the gate.
    #[test]
    fn a_joiner_that_missed_the_joined_frame_ends_up_with_the_proof() {
        let mut member = fresh_state();
        let mut joiner = fresh_state();
        let mesh = MeshId::from("💬test");
        let (member_name, joiner_name) = (nick("alice"), nick("bob"));
        joiner.peers.insert(member.identity.author_key());
        let alive: messages::Verified =
            Message::new_alive(&mesh, &member_name).sign(&member.identity);

        let request = joiner
            .proof_request_for(&alive, &joiner_name, &mesh)
            .expect("the joiner asks for the proof");
        joiner.note_proof_request_sent(&alive.key(), None);
        let protocol::MessageKind::ProofRequest { to } = &request.kind else {
            panic!("the joiner sent a proof request");
        };
        let answer: messages::Verified = member
            .proof_answer(to, &request.key(), &member_name, &mesh, Instant::now())
            .expect("the member answers the request for itself");
        joiner.note_joined_proof(&answer, &mesh, &nick("reader"), true);

        let held = joiner.proofs.proof_of(&member.identity.author_key());
        assert!(
            held.is_some(),
            "the joiner holds the proof of the member session"
        );
        assert!(
            joiner
                .proof_request_for(&alive, &joiner_name, &mesh)
                .is_none(),
            "the next alive frame of the session asks for nothing"
        );
    }

    /// A joiner starts with a small roster, so its answer cap starts at 30. The askers it refused
    /// ask again 30 s later, when the roster has grown, and every one of the 96 is answered.
    #[test]
    fn askers_refused_in_the_first_seconds_are_answered_after_the_roster_grows() {
        let mut state = fresh_state();
        let mesh = MeshId::from("💬test");
        let me = nick("alice");
        let askers: Vec<AuthorKey> = (0..96u8)
            .map(|index| AuthorKey::from([index; 32]))
            .collect();
        let start = Instant::now();
        let mut answered = Vec::new();
        for other in &askers {
            if state
                .proof_answer(&state.identity.author_key(), other, &me, &mesh, start)
                .is_some()
            {
                answered.push(*other);
            }
        }
        assert_eq!(
            answered.len(),
            30,
            "a small roster answers 30 in the first minute"
        );
        for index in 0..96 {
            state.peers.insert(test_key(&format!("peer-{index}")));
        }
        let retry_at = start + Duration::from_secs(30);
        let mut refused: Vec<AuthorKey> = Vec::new();
        for other in &askers {
            if !answered.contains(other) {
                refused.push(*other);
            }
        }
        for other in &refused {
            if state
                .proof_answer(&state.identity.author_key(), other, &me, &mesh, retry_at)
                .is_some()
            {
                answered.push(*other);
            }
        }
        assert_eq!(
            answered.len(),
            96,
            "the retries of the refused askers are answered"
        );
    }

    /// The `joined` frame a node announces carries the proof of its session, and a receiver holds
    /// it: the first join needs no request.
    #[test]
    fn the_joined_frame_of_a_node_carries_its_proof() {
        let sender = fresh_state();
        let mut receiver = fresh_state();
        let mesh = MeshId::from("💬test");
        let joined: messages::Verified = sender.own_joined(&mesh, &nick("alice"));
        receiver.note_joined_proof(&joined, &mesh, &nick("reader"), true);
        assert!(
            receiver
                .proofs
                .proof_of(&sender.identity.author_key())
                .is_some(),
            "the receiver holds the proof from the first frame"
        );
    }

    /// A node with no member key (a target with no files, such as wasm) sends an empty `joined`
    /// body: a proof made with a key of this start would prove nothing across restarts. It answers
    /// no proof request either.
    #[test]
    fn a_node_with_no_member_key_sends_an_empty_joined_body() {
        let mut state = fresh_state();
        state.member_identity = None;
        let mesh = MeshId::from("💬test");
        let me = nick("alice");
        let joined: messages::Verified = state.own_joined(&mesh, &me);
        assert!(joined.joined_proof().is_none(), "the joined body is empty");
        let asker = AuthorKey::from([9u8; 32]);
        assert!(
            state
                .proof_answer(
                    &state.identity.author_key(),
                    &asker,
                    &me,
                    &mesh,
                    Instant::now()
                )
                .is_none(),
            "a node with no member key answers no request"
        );
    }
    use crate::util::clock::{Instant, SystemTime};
    use crate::util::jitter::Spread;
    use crate::util::tuning::{KNOWN_ENDPOINTS_CAP, QUIET_CAP, RELINK_COOLDOWN};
    use n0_future::time::Instant as TokioInstant;

    use crate::lookup::AddressBook;
    use crate::protocol::messages;
    use crate::transport::probe::PathKind;
    use crate::transport::proven_endpoints::ProvenEndpoints;
    use crate::transport::webrtc::web_rtc_signal_acceptor;
    use crate::transport::{Lane, PayloadPath};
    use crate::util::tuning;
    use crate::{lookup, protocol};
    use std::net;
    use tokio::time;
    fn lower_and_higher() -> (EndpointId, EndpointId) {
        let first = endpoint_id(1);
        let second = endpoint_id(2);
        if first < second {
            (first, second)
        } else {
            (second, first)
        }
    }

    /// A holder of the rendezvous with its next ask of who serves it far out, and the flag that makes
    /// it a holder that a flag can move.
    fn holder_with_a_far_ask(far: Instant) -> EventLoopState {
        let mut state = fresh_state();
        state
            .rendezvous_flags
            .insert(RendezvousFlag::HostsRendezvous);
        state.next_holder_probe = Some(far);
        state
    }

    fn held_flag() -> RivalFlag {
        RivalFlag {
            proven: true,
            held: true,
        }
    }

    /// The holder on a later rung is linked to once: a neighbor, or a member that says that it holds
    /// the rendezvous, is in the mesh, and any other endpoint is not.
    #[test]
    fn a_holder_is_in_the_mesh_as_a_neighbor_or_by_its_flag() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (neighbor, flagged, stranger) = (endpoint_id(1), endpoint_id(2), endpoint_id(3));
        state.linked_endpoints.insert(neighbor);
        state.rival_holders.insert(test_key("far-heron"), flagged);

        assert!(state.holder_is_in_mesh(neighbor), "a neighbor");
        assert!(state.holder_is_in_mesh(flagged), "a member with the flag");
        assert!(!state.holder_is_in_mesh(stranger), "a stranger");
    }

    /// A proven flag of a holder with a lower id brings our next ask of who serves the rendezvous
    /// to now: the answer decides, as for every ask. A flag is a report, and it can be old.
    #[test]
    fn a_flag_from_a_lower_holder_brings_our_ask_to_now() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let now = Instant::now();
        let mut state = holder_with_a_far_ask(now + Duration::from_hours(1));
        state.heard.insert(AuthorKey::from([9u8; 32]), now);

        state.note_rival_beacon_flag(high, AuthorKey::from([9u8; 32]), low, held_flag(), now);

        assert_eq!(state.next_holder_probe, Some(now), "the ask is due now");
        assert!(state.rival_holder_known(now), "the flag is remembered");
    }

    /// The winner keeps its beacon and its ask: the holder with the higher id reads us in its own
    /// ask, and a flag does not move ours.
    #[test]
    fn a_flag_from_a_higher_holder_leaves_our_ask_where_it_is() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let now = Instant::now();
        let far = now + Duration::from_hours(1);
        let mut state = holder_with_a_far_ask(far);
        state.heard.insert(AuthorKey::from([9u8; 32]), now);

        state.note_rival_beacon_flag(low, AuthorKey::from([9u8; 32]), high, held_flag(), now);

        assert_eq!(state.next_holder_probe, Some(far), "the ask stays");
        assert!(state.rival_holder_known(now), "the flag is remembered");
    }

    /// A new holder ends the claim that we work towards: when it leaves, a claim needs readings
    /// that started after it came. Its flag repeats with each `PeerInfo`, and a repeat ends
    /// nothing.
    #[test]
    fn the_flag_of_a_new_holder_ends_our_claim_and_a_repeat_does_not() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let now = Instant::now();
        let signer = AuthorKey::from([9u8; 32]);
        let mut state = fresh_state();
        state.claim_readings.read_free = true;
        state
            .takeover
            .wait_for_turn(now, SystemTime::now(), Duration::ZERO);

        state.note_rival_beacon_flag(high, signer, low, held_flag(), now);

        assert!(
            !state.claim_readings.read_free,
            "the free reading is older than the holder"
        );
        assert_eq!(state.takeover.due_at(), None, "our turn is gone");
        assert!(
            state.takeover.take_holder_came().is_some(),
            "the loop ends the probe that is out"
        );

        state.note_rival_beacon_flag(high, signer, low, held_flag(), now);
        assert!(
            state.takeover.take_holder_came().is_none(),
            "the same holder again"
        );
    }

    /// No probe before a claim starts while the takeover waits: for its turn, or after a refusal.
    #[test]
    fn no_probe_starts_while_the_takeover_waits() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let mut state = fresh_state();
        assert!(cohost_arm::may_probe_to_claim(&state, now), "nothing waits");

        state
            .takeover
            .wait_for_turn(now, SystemTime::now(), Duration::ZERO);
        assert!(
            !cohost_arm::may_probe_to_claim(&state, now),
            "its turn comes"
        );
        state.forget_rendezvous_verdict();
        assert!(
            cohost_arm::may_probe_to_claim(&state, now),
            "a reopen ends it"
        );

        state.takeover.probe_again_after(now);
        assert!(
            !cohost_arm::may_probe_to_claim(&state, now),
            "a refused probe"
        );
    }

    /// A flag read while we hold nothing is remembered, and moves no ask: there is none.
    #[test]
    fn a_flag_read_while_we_do_not_hold_is_remembered_and_moves_no_ask() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let now = Instant::now();
        let mut state = fresh_state();
        state.heard.insert(AuthorKey::from([9u8; 32]), now);

        state.note_rival_beacon_flag(high, AuthorKey::from([9u8; 32]), low, held_flag(), now);

        assert_eq!(state.next_holder_probe, None, "no ask is armed");
        assert!(state.rival_holder_known(now), "the flag is remembered");
    }

    /// A flag that is not proven, that does not say held, or that our own endpoint sent, moves
    /// nothing; a flag that says not held forgets the holder.
    #[test]
    fn a_flag_that_does_not_count_changes_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let now = Instant::now();
        let far = now + Duration::from_hours(1);
        let mut state = holder_with_a_far_ask(far);
        let signer = AuthorKey::from([9u8; 32]);
        state.heard.insert(signer, now);

        let unproven = RivalFlag {
            proven: false,
            held: true,
        };
        state.note_rival_beacon_flag(high, signer, low, unproven, now);
        state.note_rival_beacon_flag(high, signer, high, held_flag(), now);
        assert_eq!(state.next_holder_probe, Some(far), "nothing moved the ask");
        assert!(!state.rival_holder_known(now), "no holder is known");

        state.note_rival_beacon_flag(high, signer, low, held_flag(), now);
        assert!(state.rival_holder_known(now), "a proven holder is known");
        let released = RivalFlag {
            proven: true,
            held: false,
        };
        state.note_rival_beacon_flag(high, signer, low, released, now);
        assert!(
            !state.rival_holder_known(now),
            "a flag that says not held forgets it"
        );
    }

    /// The expected state of a lower holder on another rung: its flag comes with each `PeerInfo`
    /// for minutes. The flags and the signs share one limit: the ask moves once per ask period,
    /// whatever the mix of them.
    #[test]
    fn flags_and_signs_inside_one_period_move_the_ask_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let now = Instant::now();
        let far = now + Duration::from_hours(1);
        let mut state = holder_with_a_far_ask(far);
        let signer = AuthorKey::from([9u8; 32]);

        state.note_rival_beacon_flag(high, signer, low, held_flag(), now);
        assert_eq!(
            state.next_holder_probe,
            Some(now),
            "the first flag moves the ask"
        );

        // The ask started and armed the next one, far out.
        state.next_holder_probe = Some(far);
        state.note_rival_beacon_flag(high, signer, low, held_flag(), now + Duration::from_secs(2));
        state.note_second_group_sign(now + Duration::from_secs(3));
        assert_eq!(
            state.next_holder_probe,
            Some(far),
            "a flag and a sign inside the same period move nothing"
        );
    }

    /// A sign of a second group brings our next ask to now, once per ask period.
    #[test]
    fn a_sign_of_a_second_group_brings_our_ask_to_now_once_per_period() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let far = now + Duration::from_hours(1);
        let mut state = holder_with_a_far_ask(far);

        state.note_second_group_sign(now);
        assert_eq!(state.next_holder_probe, Some(now), "the ask is due now");

        state.next_holder_probe = Some(far);
        state.note_second_group_sign(now + Duration::from_secs(1));
        assert_eq!(
            state.next_holder_probe,
            Some(far),
            "a second sign inside one period changes nothing"
        );

        state.note_second_group_sign(now + tuning::heal_interval());
        assert_eq!(
            state.next_holder_probe,
            Some(now + tuning::heal_interval()),
            "a sign one period later counts again"
        );
    }

    /// A sign changes nothing where there is no ask to move: a node that holds nothing, a node that
    /// does not host the rendezvous, and an ask that is due sooner than now.
    #[test]
    fn a_sign_moves_no_ask_that_is_not_armed_and_never_pushes_one_out() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();

        let mut unarmed = fresh_state();
        unarmed
            .rendezvous_flags
            .insert(RendezvousFlag::HostsRendezvous);
        unarmed.note_second_group_sign(now);
        assert_eq!(unarmed.next_holder_probe, None, "no ask is armed");

        let mut not_hosting = fresh_state();
        not_hosting.next_holder_probe = Some(now + Duration::from_hours(1));
        not_hosting.note_second_group_sign(now);
        assert_eq!(
            not_hosting.next_holder_probe,
            Some(now + Duration::from_hours(1)),
            "a node that does not host the rendezvous keeps its ask"
        );

        let due = now
            .checked_sub(Duration::from_secs(5))
            .expect("a clock that has run for 5 s");
        let mut overdue = holder_with_a_far_ask(due);
        overdue.note_second_group_sign(now);
        assert_eq!(overdue.next_holder_probe, Some(due), "a due ask stays due");
    }

    /// A member that let go of the rendezvous and reads a holder that no member of its mesh hosts
    /// owes a return, and the debt opens the reclaim window that pays it.
    #[test]
    fn a_holder_outside_the_mesh_owes_a_return_to_a_released_member() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.rendezvous_release_links = 1;
        state.linked_endpoints.insert(endpoint_id(1));
        assert!(!state.rendezvous_wanted(), "enough links: it let go");

        state.note_holder_outside_mesh(Some(endpoint_id(2)), Instant::now());

        assert!(state.rendezvous_wanted(), "a return is owed");
        assert!(state.reclaim_until.is_some(), "the reclaim ticker pays it");
    }

    /// The healthy case, which every released member reads on every heal tick: the holder is a
    /// member of our own mesh, and its flag is known. Nothing is owed, or the mesh would visit the
    /// rendezvous for ever.
    #[test]
    fn a_holder_of_our_own_mesh_owes_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let mut state = fresh_state();
        state.rendezvous_release_links = 1;
        state.linked_endpoints.insert(endpoint_id(1));
        let now = Instant::now();
        state.heard.insert(AuthorKey::from([9u8; 32]), now);
        state.note_rival_beacon_flag(
            high,
            AuthorKey::from([9u8; 32]),
            low,
            RivalFlag {
                proven: true,
                held: true,
            },
            now,
        );
        assert!(
            state.rival_holder_known(now),
            "a holder of our own mesh still records a rival flag"
        );

        state.note_holder_outside_mesh(None, now);

        assert!(
            state.rendezvous_comeback_until.is_none(),
            "no comeback window is owed on our own mesh"
        );
        assert!(
            !state.rendezvous_wanted(),
            "the rendezvous is not wanted on our own mesh"
        );
    }

    /// A member that still holds the link, or hosts the beacon, or wants the rendezvous anyway
    /// (it has fewer links than the release count) owes nothing: a joiner would otherwise stay
    /// a dwell longer at every start.
    #[test]
    fn a_member_that_has_the_link_or_wants_it_anyway_owes_no_return() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut linked = fresh_state();
        linked.rendezvous_release_links = 1;
        linked.linked_endpoints.insert(endpoint_id(1));
        linked.rendezvous_flags.insert(RendezvousFlag::Linked);
        linked.note_holder_outside_mesh(None, Instant::now());
        assert!(
            linked.rendezvous_comeback_until.is_none(),
            "it holds the link"
        );

        let mut host = fresh_state();
        host.rendezvous_release_links = 1;
        host.linked_endpoints.insert(endpoint_id(1));
        host.rendezvous_flags
            .insert(RendezvousFlag::HostsRendezvous);
        host.note_holder_outside_mesh(None, Instant::now());
        assert!(host.rendezvous_comeback_until.is_none(), "it hosts it");

        let mut joiner = fresh_state();
        joiner.note_holder_outside_mesh(None, Instant::now());
        assert!(
            joiner.rendezvous_comeback_until.is_none(),
            "it wants it anyway"
        );
    }

    /// A debt that is owed is not moved by the next read: the window runs out on its own, and a
    /// read after it owes once again. Without this a node that reads the holder on every heal
    /// tick would hold the debt open for ever.
    #[test]
    fn a_second_read_inside_the_window_does_not_move_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.rendezvous_release_links = 1;
        state.linked_endpoints.insert(endpoint_id(1));
        let first = Instant::now();
        state.note_holder_outside_mesh(None, first);
        let due = state.rendezvous_comeback_until;
        assert!(due.is_some(), "the first read opens a comeback window");

        state.note_holder_outside_mesh(None, first + Duration::from_secs(5));

        assert_eq!(
            state.rendezvous_comeback_until, due,
            "a second read keeps the deadline of the window"
        );
    }

    /// A holder that crashes never says that it let go. Its flag goes with the member.
    #[test]
    fn the_flag_of_a_forgotten_member_is_dropped() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let now = Instant::now();
        let mut state = fresh_state();
        state.heard.insert(AuthorKey::from([1u8; 32]), now);
        state.heard.insert(AuthorKey::from([2u8; 32]), now);
        state.note_rival_beacon_flag(
            high,
            AuthorKey::from([1u8; 32]),
            low,
            RivalFlag {
                proven: true,
                held: true,
            },
            Instant::now(),
        );
        state.note_rival_beacon_flag(
            high,
            AuthorKey::from([2u8; 32]),
            endpoint_id(7),
            RivalFlag {
                proven: true,
                held: true,
            },
            Instant::now(),
        );

        state.forget_rival_holder(low);

        assert!(state.rival_holder_known(now), "the other holder stays");
        state.forget_rival_holder(endpoint_id(7));
        assert!(
            !state.rival_holder_known(now),
            "a forgotten member takes its rival flag with it"
        );
    }

    /// The holder says it let go (a `PeerInfo` without the flag), or the member leaves: the
    /// rendezvous is no longer known to be held by it.
    #[test]
    fn a_holder_stops_counting_when_it_drops_the_flag_or_leaves() {
        let _guard = ::habilis_network_test_tracing::init();
        let (low, high) = lower_and_higher();
        let signer = AuthorKey::from([9u8; 32]);
        let now = Instant::now();
        let mut state = fresh_state();
        state.heard.insert(signer, now);
        state.note_rival_beacon_flag(
            high,
            signer,
            low,
            RivalFlag {
                proven: true,
                held: true,
            },
            Instant::now(),
        );
        assert!(
            state.rival_holder_known(now),
            "a holder counts until it drops the flag or leaves"
        );

        state.note_rival_beacon_flag(
            high,
            signer,
            low,
            RivalFlag {
                proven: true,
                held: false,
            },
            Instant::now(),
        );
        assert!(!state.rival_holder_known(now), "no flag takes it out");

        state.note_rival_beacon_flag(
            high,
            signer,
            low,
            RivalFlag {
                proven: true,
                held: true,
            },
            Instant::now(),
        );
        state.bind_peer_endpoint(test_key("bob"), nick("bob"), iroh::EndpointAddr::new(low));
        state.forget_peer_endpoint("bob");
        assert!(
            !state.rival_holder_known(now),
            "the roster removal takes it out"
        );
    }

    /// The accessor hands out the book that the state was built with, not a copy of it: an address
    /// written through it is in the book of the endpoint.
    #[test]
    fn the_address_book_of_the_state_is_the_book_it_was_given() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = AddressBook::default();
        let state = fresh_state_with_book(book.clone());
        let bob = endpoint_id(1);
        assert!(book.info_of(bob).is_none(), "the book starts empty");

        lookup::add_peer_addr(
            state.address_book(),
            iroh::EndpointAddr::new(bob).with_ip_addr("192.0.2.1:4000".parse().expect("address")),
        );

        assert!(
            book.info_of(bob).is_some(),
            "an address written through the accessor reaches the book of the endpoint"
        );
    }

    /// iroh keeps a max of addresses of each kind for each Address Lookup service. The entry of an endpoint
    /// fits in it, whatever its sources name, so no address of the entry takes the place of another one.
    #[test]
    fn an_entry_of_the_address_book_has_a_max_of_addresses_of_each_kind() {
        let _guard = ::habilis_network_test_tracing::init();
        let bob = endpoint_id(1);
        let of_each_kind = |numbers| addresses_of_each_kind(bob, numbers);
        for card in [false, true] {
            let book = AddressBook::default();
            let mut state = fresh_state_with_book(book.clone());
            state.note_peer_endpoint(nick("bob"), of_each_kind(1000..1100));
            if card {
                state.note_card_address(test_key("bob"), 1, of_each_kind(2000..2100));
            }
            let on_lan = of_each_kind(3000..3100);
            assert!(
                state.lan_grafts.plan(&on_lan, false, Instant::now()),
                "the member is asked"
            );

            state.register_addresses(bob);
            web_rtc_signal_acceptor::register_session_addr(&book, bob);

            let info = book.info_of(bob);
            let entry = info.expect("the book has the peer").into_endpoint_addr();
            let (ips, relays) = (entry.ip_addrs().count(), entry.relay_urls().count());
            assert_eq!(
                [ips, relays, entry.addrs.len() - ips - relays],
                [32, 8, 8],
                "[IP, relay, custom], with a card: {card}"
            );
        }
    }

    /// A restart that keeps the key of its endpoint holds the endpoint before the roster admits it, and the
    /// roster still trusts the old run then. A late frame of the old run leaves the address of the new one.
    #[test]
    fn a_late_frame_of_an_older_run_keeps_the_address_of_the_new_run() {
        let _guard = ::habilis_network_test_tracing::init();
        let bob = endpoint_id(1);
        let (old, new) = (test_key("old"), test_key("new"));
        let at = |port| net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port));
        let book = AddressBook::default();
        let mut state = fresh_state_with_book(book.clone());
        state.peers.insert(old);
        for (signer, stamp) in [(old, 100), (new, 200)] {
            state.note_proven_endpoint(signer, bob, UnixSecs::from(stamp));
        }
        let proven = &state.proven_endpoints;
        assert_eq!(proven.get(&new), Some(bob), "the new run has the pair");
        assert_eq!(proven.trusted(&old), Some(bob), "the old run is trusted");

        for (signer, port) in [(old, 4001), (new, 4002), (old, 4001)] {
            let address = iroh::EndpointAddr::new(bob).with_ip_addr(at(port));
            state.note_card_address(signer, 1, address);
        }
        state.register_addresses(bob);

        let info = book.info_of(bob);
        let entry = info.expect("the book has the peer").into_endpoint_addr();
        let ips: Vec<net::SocketAddr> = entry.ip_addrs().copied().collect();
        assert_eq!(ips, [at(4001), at(4002)], "the addresses of both runs");
    }

    /// **The address of the session that holds an endpoint stays, whatever made it the holder.** A new run takes the
    /// endpoint before the roster admits it, and the proof table drops that pair at its cap. The old run, which the
    /// roster trusts, holds the endpoint again then, and it sends no frame for that.
    #[test]
    fn a_frame_of_another_session_keeps_the_address_of_the_holder() {
        let _guard = ::habilis_network_test_tracing::init();
        let (bob, carol) = (endpoint_id(1), endpoint_id(2));
        let (old, new) = (test_key("old"), test_key("new"));
        let at = |port| net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port));
        let told = |port| iroh::EndpointAddr::new(bob).with_ip_addr(at(port));
        let mut state = fresh_state();
        state.proven_endpoints = ProvenEndpoints::new(1);
        state.peers.insert(old);
        for (signer, stamp, port) in [(old, 100, 4001), (new, 200, 4002)] {
            state.note_proven_endpoint(signer, bob, UnixSecs::from(stamp));
            state.note_card_address(signer, 1, told(port));
        }
        state.note_card_address(old, 2, told(4003));
        state.note_proven_endpoint(test_key("carol"), carol, UnixSecs::from(100));
        assert_eq!(
            state.proven_endpoints.holder_of(bob),
            Some(old),
            "the old run holds the endpoint again"
        );

        state.note_proven_endpoint(new, bob, UnixSecs::from(200));
        state.note_card_address(new, 2, told(4004));

        let entry = state.register_addresses(bob);
        let ips: Vec<net::SocketAddr> = entry.ip_addrs().copied().collect();
        assert_eq!(ips, [at(4003), at(4004)], "the last address of both runs");
    }

    /// **The address of a run goes with its session.** Both runs of a restart that keeps the key of its endpoint gave
    /// an address, and a dial does not try the one of the run that ended.
    #[test]
    fn the_address_of_a_session_that_ended_goes_when_another_session_gave_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let bob = endpoint_id(1);
        let (old, new) = (test_key("old"), test_key("new"));
        let at = |port| net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port));
        let book = AddressBook::default();
        let mut state = fresh_state_with_book(book.clone());
        state.peers.insert(old);
        for (signer, stamp) in [(old, 100), (new, 200)] {
            state.note_proven_endpoint(signer, bob, UnixSecs::from(stamp));
        }
        for (signer, port) in [(new, 4002), (old, 4001)] {
            let address = iroh::EndpointAddr::new(bob).with_ip_addr(at(port));
            state.note_card_address(signer, 1, address);
        }
        state.register_addresses(bob);
        let in_book = |peer| {
            let info = book.info_of(peer);
            let entry = info.expect("the book has the peer").into_endpoint_addr();
            let ips: Vec<net::SocketAddr> = entry.ip_addrs().copied().collect();
            ips
        };
        assert_eq!(in_book(bob), [at(4001), at(4002)], "both runs");

        state.forget_key(old);
        assert_eq!(in_book(bob), [at(4002)], "after the end of the old run");

        state.forget_key(new);
        assert_eq!(in_book(bob), [at(4002)], "the last address of the endpoint");
    }

    /// The relay list writes the entry of the rendezvous. A record on the LAN is no proof of an address, and
    /// a beacon does not announce itself as a member.
    #[test]
    fn a_record_on_the_lan_does_not_change_the_entry_of_the_rendezvous() {
        let _guard = ::habilis_network_test_tracing::init();
        let rendezvous = endpoint_id(7);
        let at = |port| {
            let at = net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, port));
            iroh::EndpointAddr::new(rendezvous).with_ip_addr(at)
        };
        let book = AddressBook::default();
        let mut state = fresh_state_with_book(book.clone());
        state.rendezvous_id = Some(rendezvous);
        lookup::add_peer_addr(&book, at(4001));
        assert!(
            state.lan_grafts.plan(&at(4002), false, Instant::now()),
            "the member is asked"
        );

        state.register_addresses(rendezvous);

        let info = book.info_of(rendezvous);
        let entry = info.expect("the rung is there").into_endpoint_addr();
        assert_eq!(entry, at(4001), "the entry has the rung and nothing else");
    }

    /// The relay list knows the rungs of the rendezvous, so a `PeerInfo` that names the rendezvous gives no address
    /// to a dial of it.
    #[test]
    fn a_peer_info_that_names_the_rendezvous_gives_no_address() {
        let _guard = ::habilis_network_test_tracing::init();
        let (rendezvous, member) = (endpoint_id(7), endpoint_id(8));
        let mut state = fresh_state();
        state.rendezvous_id = Some(rendezvous);
        let told = |endpoint| {
            let at = net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, 4001));
            iroh::EndpointAddr::new(endpoint).with_ip_addr(at)
        };
        for endpoint in [rendezvous, member] {
            state.note_card_address(test_key("bob"), 1, told(endpoint));
        }

        assert_eq!(
            state.register_addresses(rendezvous),
            iroh::EndpointAddr::new(rendezvous),
            "the address of a dial of the rendezvous"
        );
        assert_eq!(
            state.register_addresses(member),
            told(member),
            "the address of a dial of a member"
        );
    }

    /// The address of a peer goes to the book of the endpoint and to the pool together, so the
    /// state of a pruned endpoint drops both. A linked endpoint is a reconnect target and keeps
    /// its entry until the link ends.
    #[test]
    fn a_pruned_endpoint_leaves_the_address_book_and_a_linked_one_stays() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = AddressBook::default();
        let mut state = fresh_state_with_book(book.clone());
        let (pruned, linked) = (endpoint_id(1), endpoint_id(2));
        for endpoint in [pruned, linked] {
            let address = iroh::EndpointAddr::new(endpoint)
                .with_ip_addr("192.0.2.1:4000".parse().expect("address"));
            lookup::add_peer_addr(state.address_book(), address.clone());
            state.unicast_pool.note_addr(&address);
        }
        state.linked_endpoints.insert(linked);

        state.release_unbound_endpoint(pruned);
        state.release_unbound_endpoint(linked);

        assert!(
            book.info_of(pruned).is_none(),
            "the book lost the entry of the pruned endpoint"
        );
        assert!(
            book.info_of(linked).is_some(),
            "the linked endpoint is a reconnect target and keeps its entry"
        );
    }

    /// Seat `key` in the roster under `nickname`, live or quiet.
    fn seat(state: &mut EventLoopState, key: AuthorKey, nickname: &str, live: bool) {
        state.names.insert(key, nick(nickname));
        if live {
            state.peers.insert(key);
        } else {
            state.quiet.insert(key);
        }
    }

    /// A nickname maps to the one live key that uses it. It names no key when no live key uses
    /// it, and none when two or more do: the engine never picks one of them.
    #[test]
    fn key_of_names_the_one_live_key_of_a_nickname_and_refuses_the_rest() {
        let mut state = fresh_state();
        let (alone, first, second, gone) = (
            test_key("alone"),
            test_key("twin#first"),
            test_key("twin#second"),
            test_key("gone"),
        );
        seat(&mut state, alone, "alone", true);
        seat(&mut state, first, "twin", true);
        seat(&mut state, second, "twin", true);
        seat(&mut state, gone, "gone", false);

        assert_eq!(
            state.key_of(&nick("alone")),
            Ok(alone),
            "one live key uses the nickname"
        );
        assert_eq!(
            state.key_of(&nick("twin")),
            Err(KeyOfError::Ambiguous),
            "two live keys use the nickname"
        );
        assert_eq!(
            state.key_of(&nick("nobody")),
            Err(KeyOfError::Unknown),
            "no key uses the nickname"
        );
        assert_eq!(
            state.key_of(&nick("gone")),
            Err(KeyOfError::Unknown),
            "a quiet key is no live key"
        );
    }

    /// A quiet key does not make a nickname ambiguous, and the live key under it is named.
    #[test]
    fn a_quiet_key_of_a_nickname_does_not_hide_its_live_key_from_key_of() {
        let mut state = fresh_state();
        let (live, quiet) = (test_key("twin#live"), test_key("twin#quiet"));
        seat(&mut state, live, "twin", true);
        seat(&mut state, quiet, "twin", false);

        assert_eq!(
            state.key_of(&nick("twin")),
            Ok(live),
            "the quiet key is no user of the nickname"
        );
    }

    /// A live key maps back to its nickname. A quiet key and a key we never saw map to none.
    #[test]
    fn nickname_of_names_a_live_key_and_no_other() {
        let mut state = fresh_state();
        let (live, quiet) = (test_key("live"), test_key("quiet"));
        seat(&mut state, live, "live", true);
        seat(&mut state, quiet, "quiet", false);

        assert_eq!(
            state.nickname_of(&live),
            Some(nick("live")),
            "a live key maps to its nickname"
        );
        assert_eq!(
            state.nickname_of(&quiet),
            None,
            "a quiet key is no live key"
        );
        assert_eq!(
            state.nickname_of(&test_key("stranger")),
            None,
            "a key we never saw has no nickname"
        );
    }

    /// A row reads `Direct` when the address that a send to its key dials is a live link. The
    /// second live key of a nickname owns no dial hint, and its retained endpoint is the address
    /// of a send to it, so the row reads the link of that endpoint.
    #[test]
    fn the_reach_of_a_row_follows_the_address_that_a_send_to_its_key_dials() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (first, second, lonely) = (
            test_key("bob#first"),
            test_key("bob#second"),
            test_key("lonely"),
        );
        let (first_endpoint, second_endpoint) = (endpoint_id(1), endpoint_id(2));
        for (key, name) in [(first, "bob"), (second, "bob"), (lonely, "lonely")] {
            state.names.insert(key, nick(name));
            state.peers.insert(key);
            state.exposure.surface(key);
        }
        state.bind_peer_endpoint(first, nick("bob"), iroh::EndpointAddr::new(first_endpoint));
        state.retain_refused_endpoint(second, iroh::EndpointAddr::new(second_endpoint));
        state.linked_endpoints.insert(second_endpoint);

        let snapshot = state.roster_snapshot();
        let reach_of_key = |key: AuthorKey| {
            let row = snapshot.peers.iter().find(|entry| entry.key == key);
            row.expect("the row of a shown live key").reach
        };

        assert_eq!(
            reach_of_key(second),
            Reach::Direct,
            "the retained endpoint of the second key is linked"
        );
        assert_eq!(
            reach_of_key(first),
            Reach::Gossip,
            "the hint of the first key is not linked"
        );
        assert_eq!(
            reach_of_key(lonely),
            Reach::Gossip,
            "a key with no address reads gossip"
        );
    }

    /// The roster keeps the name of a quiet key, because a quiet peer may return and a line about
    /// it still prints its name. A key that left the roster has no name: `forget_key` drops it.
    #[test]
    fn a_quiet_key_keeps_its_known_nickname_and_a_forgotten_key_has_none() {
        let mut state = fresh_state();
        let (live, quiet, gone) = (test_key("live"), test_key("quiet"), test_key("gone"));
        seat(&mut state, live, "live", true);
        seat(&mut state, quiet, "quiet", false);
        seat(&mut state, gone, "gone", true);
        state.forget_key(gone);

        assert_eq!(
            state.known_nickname_of(&live),
            Some(nick("live")),
            "a live key has its name"
        );
        assert_eq!(
            state.known_nickname_of(&quiet),
            Some(nick("quiet")),
            "a quiet key keeps its name"
        );
        assert_eq!(
            state.known_nickname_of(&gone),
            None,
            "a forgotten key has no name"
        );
        assert_eq!(
            state.known_nickname_of(&test_key("stranger")),
            None,
            "a key we never saw has no name"
        );
    }

    /// `live_keys` lists the keys that are live peers now: not the quiet ones, and not a key that
    /// left. Two live keys that share a nickname are two entries.
    #[test]
    fn live_keys_lists_only_the_live_peers() {
        let mut state = fresh_state();
        let (first, second, quiet, gone) = (
            test_key("twin#first"),
            test_key("twin#second"),
            test_key("quiet"),
            test_key("gone"),
        );
        seat(&mut state, first, "twin", true);
        seat(&mut state, second, "twin", true);
        seat(&mut state, quiet, "quiet", false);
        seat(&mut state, gone, "gone", true);
        state.forget_key(gone);

        let mut listed: Vec<AuthorKey> = state.live_keys().copied().collect();
        listed.sort();
        let mut expected = vec![first, second];
        expected.sort();
        assert_eq!(
            listed, expected,
            "the live set must hold the two live keys only"
        );
    }

    /// `addressee_key` is the key that a send by nickname goes to: the one live key, else the one
    /// quiet key, because a peer that went quiet may return. A live key wins over a quiet key of
    /// the same nickname, two keys of one rank are ambiguous, and a nickname that nobody uses is
    /// unknown.
    #[test]
    fn addressee_key_takes_the_live_key_then_the_only_quiet_key() {
        let mut state = fresh_state();
        let (sleeper, live, quiet, first, second) = (
            test_key("sleeper"),
            test_key("mixed#live"),
            test_key("mixed#quiet"),
            test_key("snooze#first"),
            test_key("snooze#second"),
        );
        seat(&mut state, sleeper, "sleeper", false);
        seat(&mut state, live, "mixed", true);
        seat(&mut state, quiet, "mixed", false);
        seat(&mut state, first, "snooze", false);
        seat(&mut state, second, "snooze", false);

        assert_eq!(
            state.addressee_key(&nick("sleeper")),
            Ok(sleeper),
            "the only key of the nickname is quiet, and it may return"
        );
        assert_eq!(
            state.addressee_key(&nick("mixed")),
            Ok(live),
            "a live key wins over a quiet key of the same nickname"
        );
        assert_eq!(
            state.addressee_key(&nick("snooze")),
            Err(KeyOfError::Ambiguous),
            "two quiet keys use the nickname"
        );
        assert_eq!(
            state.addressee_key(&nick("nobody")),
            Err(KeyOfError::Unknown),
            "no key uses the nickname"
        );
    }

    /// A card in the meta channel names the endpoint of its key before the `PeerInfo` of that key
    /// comes. `note_key_endpoint` binds it as the dial hint of the key, so a send to the key is
    /// deliverable at once, and the `PeerInfo` that follows finds the same binding.
    #[test]
    fn a_card_endpoint_makes_the_key_deliverable_before_its_peer_info() {
        let mut state = fresh_state();
        let bob = test_key("bob");
        let endpoint = endpoint_id(61);
        seat(&mut state, bob, "bob", true);
        assert!(
            state.address_of(&bob).is_none(),
            "no address before the card"
        );

        state.note_key_endpoint(bob, iroh::EndpointAddr::new(endpoint));

        assert_eq!(
            state.address_of(&bob).map(|address| address.id),
            Some(endpoint),
            "a send to the key has no address after its card"
        );
        assert_eq!(
            state.hint_owner.get(&nick("bob")),
            Some(&bob),
            "the hint belongs to the key of the card"
        );
        state.bind_peer_endpoint(bob, nick("bob"), iroh::EndpointAddr::new(endpoint));
        assert_eq!(
            state.address_of(&bob).map(|address| address.id),
            Some(endpoint),
            "the PeerInfo that follows moved the address"
        );
    }

    /// Two live keys share a nickname and the first owns the dial hint. The card of the second
    /// binds no hint: a directed send to the nickname must not reach a node that only borrowed
    /// the label. The endpoint waits for the second key, which a send to that key dials.
    #[test]
    fn the_card_endpoint_of_a_second_live_key_of_a_nickname_is_refused_not_bound() {
        let mut state = fresh_state();
        let (first, second) = (test_key("bob#first"), test_key("bob#second"));
        let (first_endpoint, second_endpoint) = (endpoint_id(62), endpoint_id(63));
        seat(&mut state, first, "bob", true);
        seat(&mut state, second, "bob", true);
        state.bind_peer_endpoint(first, nick("bob"), iroh::EndpointAddr::new(first_endpoint));

        state.note_key_endpoint(second, iroh::EndpointAddr::new(second_endpoint));

        assert_eq!(
            state
                .peer_endpoints
                .get(&nick("bob"))
                .map(|address| address.id),
            Some(first_endpoint),
            "the hint of the nickname moved to the second key"
        );
        assert_eq!(
            state
                .refused_endpoints
                .get(&second)
                .map(|address| address.id),
            Some(second_endpoint),
            "the endpoint of the second key was not kept"
        );
        assert_eq!(
            state.address_of(&second).map(|address| address.id),
            Some(second_endpoint),
            "a send to the second key does not dial its own endpoint"
        );
        assert_eq!(
            state.address_of(&first).map(|address| address.id),
            Some(first_endpoint),
            "the first key lost its endpoint"
        );
    }

    /// The endpoints that sync code released wait for the teardown of the pool in a bounded list: fed 10 times its
    /// cap of endpoints, it holds the cap (the first ones), and the others wait in the orphan set, where the sweep
    /// queues them again after the drain. The orphan set has its own cap: the oldest of the waiting ones fall back to
    /// the idle sweep of the pool.
    #[test]
    fn the_endpoints_that_wait_for_the_teardown_stay_inside_their_cap_at_10_times_the_cap() {
        let mut state = fresh_state();
        let cap = 256;
        let endpoints: Vec<EndpointId> = (0..10 * cap)
            .map(|index| {
                let mut bytes = [3u8; 32];
                bytes[..4].copy_from_slice(&u32::try_from(index).unwrap_or(0).to_le_bytes());
                iroh::SecretKey::from_bytes(&bytes).public()
            })
            .collect();

        for endpoint in &endpoints {
            state.release_unbound_endpoint(*endpoint);
        }

        let waiting = state.take_teardown_pending();
        assert_eq!(waiting.len(), cap, "the list holds its cap");
        assert!(
            waiting.contains(&endpoints[0]) && !waiting.contains(&endpoints[endpoints.len() - 1]),
            "the first endpoints are queued and the last one waits"
        );
        assert_eq!(
            state.orphaned_endpoints.len(),
            super::event_loop_state::ORPHANED_ENDPOINTS_MAX,
            "the endpoints that found the list full wait in the orphan set, up to its cap"
        );
        assert!(
            state.take_teardown_pending().is_empty(),
            "the list is empty after it was taken"
        );
    }

    /// The orphan set is bounded: fed 10 times its cap of linked endpoints that no nickname binds, it holds the cap, and
    /// the oldest fall back to the idle sweep of the pool.
    #[test]
    fn the_orphan_set_stays_inside_its_cap_at_10_times_the_cap() {
        let mut state = fresh_state();
        let cap = super::event_loop_state::ORPHANED_ENDPOINTS_MAX;
        let endpoints: Vec<EndpointId> = (0..10 * cap)
            .map(|index| {
                let mut bytes = [5u8; 32];
                bytes[..4].copy_from_slice(&u32::try_from(index).unwrap_or(0).to_le_bytes());
                iroh::SecretKey::from_bytes(&bytes).public()
            })
            .collect();

        for endpoint in &endpoints {
            state.linked_endpoints.insert(*endpoint);
            state.release_unbound_endpoint(*endpoint);
        }

        assert_eq!(
            state.orphaned_endpoints.len(),
            cap,
            "the orphan set holds more than its cap"
        );
        assert!(
            state
                .orphaned_endpoints
                .contains(&endpoints[endpoints.len() - 1])
                && !state.orphaned_endpoints.contains(&endpoints[0]),
            "the newest is kept and the oldest was dropped"
        );
    }

    /// The orphan set drops an orphan when it is full, and the state of that orphan goes with it: its address, direct
    /// path, proof and backoff are cleaned at the eviction, so no eviction leaves state that nothing finds again. That
    /// holds for an orphan whose link has ended since it came in (it waits for the next sweep, and the flood evicts it
    /// first), and for a linked one when more endpoints are linked than the set holds (`--max-connections` is not capped).
    #[test]
    fn the_orphan_that_a_full_set_drops_loses_its_state_with_it() {
        use super::direct_state::DirectState;
        let cap = super::event_loop_state::ORPHANED_ENDPOINTS_MAX;
        let endpoint_at = |index: u32| {
            let mut bytes = [11u8; 32];
            bytes[..4].copy_from_slice(&index.to_le_bytes());
            iroh::SecretKey::from_bytes(&bytes).public()
        };
        let mut state = fresh_state();

        // `cap - 1` linked orphans, and one orphan whose link ended: the only one that is not linked
        let lost_link = endpoint_at(0);
        state.linked_endpoints.insert(lost_link);
        state.release_unbound_endpoint(lost_link);
        state.direct.insert(lost_link, DirectState::Direct);
        state.linked_endpoints.remove(&lost_link);
        for index in 1..u32::try_from(cap).expect("a small number") {
            let linked = endpoint_at(index);
            state.linked_endpoints.insert(linked);
            state.release_unbound_endpoint(linked);
        }
        assert_eq!(state.orphaned_endpoints.len(), cap, "the set is full");
        // one more linked orphan: the set drops the only orphan that is not linked, the one that lost its link
        let newcomer = endpoint_at(u32::try_from(cap).expect("a small number"));
        state.linked_endpoints.insert(newcomer);
        state.release_unbound_endpoint(newcomer);

        assert!(
            !state.orphaned_endpoints.contains(&lost_link),
            "the orphan that lost its link was not the one dropped"
        );
        assert!(
            !state.direct.contains_key(&lost_link),
            "the orphan that a full set dropped kept its direct state: no sweep finds it any more"
        );

        // every orphan is linked now: the next newcomer makes the set drop a LINKED one, and that one loses its state
        let linked_with_state: EndpointId = *state
            .orphaned_endpoints
            .oldest()
            .expect("the set holds endpoints");
        state.direct.insert(linked_with_state, DirectState::Direct);
        let last = endpoint_at(u32::try_from(cap).expect("a small number") + 1);
        state.linked_endpoints.insert(last);
        state.release_unbound_endpoint(last);
        let with_state: Vec<EndpointId> = state.direct.keys().copied().collect();
        let dropped: Vec<EndpointId> = with_state
            .into_iter()
            .filter(|endpoint| !state.orphaned_endpoints.contains(endpoint))
            .collect();
        assert!(
            dropped.is_empty(),
            "an orphan that the set dropped kept its direct state: {dropped:?}"
        );
    }

    /// The pooled connection and the dial cooldown of a dropped orphan need the async pool, which the drop cannot
    /// call: the drop queues the teardown, as every other release of an unbound endpoint does. With no queue the
    /// connection stays open until the idle sweep of the pool finds it, and the cooldown refuses the next dial of
    /// an endpoint that nothing holds any more.
    #[test]
    fn the_orphan_that_a_full_set_drops_waits_for_the_teardown_of_the_pool() {
        let cap = super::event_loop_state::ORPHANED_ENDPOINTS_MAX;
        let endpoint_at = |index: u32| {
            let mut bytes = [17u8; 32];
            bytes[..4].copy_from_slice(&index.to_le_bytes());
            iroh::SecretKey::from_bytes(&bytes).public()
        };
        let mut state = fresh_state();
        for index in 0..u32::try_from(cap).expect("a small number") {
            let linked = endpoint_at(index);
            state.linked_endpoints.insert(linked);
            state.release_unbound_endpoint(linked);
        }
        assert!(
            state.take_teardown_pending().is_empty(),
            "a linked orphan queues no teardown: it keeps its pool until its link ends"
        );
        assert_eq!(state.orphaned_endpoints.len(), cap, "the set is full");

        let newcomer = endpoint_at(u32::try_from(cap).expect("a small number"));
        state.linked_endpoints.insert(newcomer);
        state.release_unbound_endpoint(newcomer);

        assert_eq!(
            state.take_teardown_pending(),
            vec![endpoint_at(0)],
            "the oldest orphan was dropped, and its pooled connection waits for no teardown"
        );
    }

    /// An orphan that another key bound again before the full set dropped it keeps its state: the endpoint is bound, as
    /// the callers of `forget_endpoint_state` and the drain of the teardown check, and the nickname that binds it needs
    /// its address, direct path and proof for a dial. The set forgets the endpoint; the state stays.
    #[test]
    fn an_orphan_that_another_key_bound_again_keeps_its_state_when_a_full_set_drops_it() {
        use super::direct_state::DirectState;
        let cap = super::event_loop_state::ORPHANED_ENDPOINTS_MAX;
        let endpoint_at = |index: u32| {
            let mut bytes = [13u8; 32];
            bytes[..4].copy_from_slice(&index.to_le_bytes());
            iroh::SecretKey::from_bytes(&bytes).public()
        };
        let mut state = fresh_state();

        // the only orphan that is not linked, and so the one that a flood drops: a hint binds it again
        let rebound = endpoint_at(0);
        state.linked_endpoints.insert(rebound);
        state.release_unbound_endpoint(rebound);
        state.direct.insert(rebound, DirectState::Direct);
        state.linked_endpoints.remove(&rebound);
        state
            .peer_endpoints
            .insert(nick("carol"), iroh::EndpointAddr::new(rebound));
        for index in 1..u32::try_from(cap).expect("a small number") {
            let linked = endpoint_at(index);
            state.linked_endpoints.insert(linked);
            state.release_unbound_endpoint(linked);
        }
        let newcomer = endpoint_at(u32::try_from(cap).expect("a small number"));
        state.linked_endpoints.insert(newcomer);
        state.release_unbound_endpoint(newcomer);

        assert!(
            !state.orphaned_endpoints.contains(&rebound),
            "the orphan that another key bound again was not the one dropped"
        );
        assert!(
            state.direct.contains_key(&rebound),
            "the set deleted the state of an endpoint that another key bound again"
        );
    }

    /// A full orphan set drops an orphan that is not linked, never a linked one: the state of a linked orphan (its
    /// address, its direct path, its proof) is cleaned only when its link ends, and the set is walked for that. The
    /// linked endpoints are far fewer than the cap, so there is always an unlinked orphan to drop.
    #[test]
    fn a_full_orphan_set_keeps_its_linked_orphan() {
        let mut state = fresh_state();
        let linked = {
            let mut bytes = [7u8; 32];
            bytes[..4].copy_from_slice(&0u32.to_le_bytes());
            iroh::SecretKey::from_bytes(&bytes).public()
        };
        state.linked_endpoints.insert(linked);
        state.release_unbound_endpoint(linked);
        assert!(
            state.orphaned_endpoints.contains(&linked),
            "the linked endpoint is an orphan"
        );

        // more unlinked endpoints than the queue and the orphan set hold together: the first ones fill the queue, the
        // rest go to the orphan set, which overflows
        let flood = super::event_loop_state::ORPHANED_ENDPOINTS_MAX + 512;
        for index in 1..=u32::try_from(flood).expect("a small number") {
            let mut bytes = [7u8; 32];
            bytes[..4].copy_from_slice(&index.to_le_bytes());
            state.release_unbound_endpoint(iroh::SecretKey::from_bytes(&bytes).public());
        }

        assert!(
            state.orphaned_endpoints.contains(&linked),
            "the full orphan set dropped its linked orphan: its state is cleaned by no link loss any more"
        );
        assert_eq!(
            state.orphaned_endpoints.len(),
            super::event_loop_state::ORPHANED_ENDPOINTS_MAX,
            "the orphan set holds its cap"
        );
    }

    /// The retained endpoints are bounded: a flood of signed `PeerInfo` frames with fresh keys under a bound
    /// nickname keeps the cap and no more, and the oldest key goes first.
    #[test]
    fn the_retained_endpoints_keep_their_cap_and_drop_the_oldest() {
        let mut state = fresh_state();
        let cap = super::event_loop_state::REFUSED_ENDPOINTS_CAP;
        let keys: Vec<AuthorKey> = (0..10 * cap)
            .map(|index| test_key(&format!("flood-{index}")))
            .collect();
        for key in &keys {
            state.retain_refused_endpoint(*key, iroh::EndpointAddr::new(endpoint_id(90)));
        }

        assert_eq!(
            state.refused_endpoints.len(),
            cap,
            "10 times the cap of fresh keys left more than the cap"
        );
        assert!(
            !state.refused_endpoints.contains_key(&keys[0]),
            "the oldest key is still retained"
        );
        assert!(
            state
                .refused_endpoints
                .contains_key(keys.last().expect("a last key")),
            "the newest key is not retained"
        );
    }

    /// A key that is retained again after its endpoint was released has one place in the queue, the newest.
    /// The stale place at the head must not make the next key at the cap release the endpoint that the key
    /// holds now, while older keys stay.
    #[test]
    fn a_key_that_is_retained_again_does_not_lose_its_endpoint_to_its_stale_place() {
        let mut state = fresh_state();
        let cap = super::event_loop_state::REFUSED_ENDPOINTS_CAP;
        let keys: Vec<AuthorKey> = (0..=cap + 1)
            .map(|index| test_key(&format!("again-{index}")))
            .collect();
        let again = keys[0];
        let address = iroh::EndpointAddr::new(endpoint_id(91));
        state.retain_refused_endpoint(again, address.clone());
        state.release_refused_endpoint(&again);
        for key in &keys[1..cap] {
            state.retain_refused_endpoint(*key, address.clone());
        }
        state.retain_refused_endpoint(again, address.clone());
        assert_eq!(
            state.refused_endpoints.len(),
            cap,
            "the map is at its cap before the key that pushes the oldest out"
        );

        state.retain_refused_endpoint(keys[cap], address);

        assert!(
            state.refused_endpoints.contains_key(&again),
            "the key that was retained again lost its endpoint to its stale place in the queue"
        );
        assert!(
            !state.refused_endpoints.contains_key(&keys[1]),
            "the oldest key that is still retained was not the one to go"
        );
        assert_eq!(
            state.refused_endpoints.len(),
            cap,
            "the cap holds after the newest key"
        );
    }

    /// A card binds nothing for a key that said goodbye, since a key never speaks again and the
    /// card is a replay, and nothing for a key that no roster holds: no name, no hint.
    #[test]
    fn a_card_endpoint_binds_nothing_for_a_departed_key_or_a_stranger() {
        let mut state = fresh_state();
        let (departed, stranger) = (test_key("departed"), test_key("stranger"));
        seat(&mut state, departed, "departed", true);
        state.note_left(departed);

        state.note_key_endpoint(departed, iroh::EndpointAddr::new(endpoint_id(64)));
        state.note_key_endpoint(stranger, iroh::EndpointAddr::new(endpoint_id(65)));

        assert!(
            state.address_of(&departed).is_none() && state.address_of(&stranger).is_none(),
            "a card bound an endpoint for a departed key or a stranger"
        );
        assert!(
            state.peer_endpoints.is_empty() && state.refused_endpoints.is_empty(),
            "a card left a hint or a retained endpoint behind"
        );
    }

    /// The member list of the transport plane has one row for each key. Two live keys that use
    /// one nickname are two rows, the hint of a nickname that no key uses yet is a row, and an
    /// endpoint that two rows name is listed once.
    #[test]
    fn the_member_list_has_one_row_for_each_key_and_one_for_each_endpoint() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (first, second) = (test_key("bob#first"), test_key("bob#second"));
        let (first_endpoint, second_endpoint, card_endpoint) =
            (endpoint_id(1), endpoint_id(2), endpoint_id(3));
        seat(&mut state, first, "bob", true);
        seat(&mut state, second, "bob", true);
        state.bind_peer_endpoint(first, nick("bob"), iroh::EndpointAddr::new(first_endpoint));
        state.retain_refused_endpoint(second, iroh::EndpointAddr::new(second_endpoint));
        state
            .peer_endpoints
            .insert(nick("carol"), iroh::EndpointAddr::new(card_endpoint));
        state
            .peer_endpoints
            .insert(nick("dave"), iroh::EndpointAddr::new(first_endpoint));

        let mut listed: Vec<EndpointId> = state
            .member_addresses()
            .iter()
            .map(|address| address.id)
            .collect();
        listed.sort_unstable();
        let mut want = vec![first_endpoint, second_endpoint, card_endpoint];
        want.sort_unstable();

        assert_eq!(listed, want, "the member list is not one row for each key");
    }

    /// A key that renamed keeps its hint under the old nickname until the sweep prunes it. The
    /// member list follows `address_of`: the key is listed once, by the address that a send to it
    /// dials, and the stale hint under the old nickname is not a second row.
    #[test]
    fn a_key_that_renamed_is_one_row_of_the_member_list() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let key = test_key("renamer");
        let (old_endpoint, new_endpoint) = (endpoint_id(1), endpoint_id(2));
        seat(&mut state, key, "old-name", true);
        state.bind_peer_endpoint(key, nick("old-name"), iroh::EndpointAddr::new(old_endpoint));
        state.names.insert(key, nick("new-name"));
        state.bind_peer_endpoint(key, nick("new-name"), iroh::EndpointAddr::new(new_endpoint));

        let listed: Vec<EndpointId> = state
            .member_addresses()
            .iter()
            .map(|address| address.id)
            .collect();

        assert_eq!(
            listed,
            vec![new_endpoint],
            "the key is one row, by the address that a send to it dials"
        );
        assert_eq!(
            state.address_of(&key).map(|address| address.id),
            Some(new_endpoint),
            "the member list and the send route agree"
        );
    }

    /// A linked pair that proved a direct path and loses UDP is re-raced at once: the relay
    /// policy closes at 15 s, and the retry tick would wait up to 30 s for the offer.
    #[test]
    fn a_proven_pair_on_the_relay_is_raced_again_when_its_link_goes_down() {
        use crate::transport::probe::PathKind;
        let _guard = ::habilis_network_test_tracing::init();
        let (bob, now) = (endpoint_id(1), Instant::now());
        let address = iroh::EndpointAddr::new(bob)
            .with_relay_url("https://relay.invalid".parse().expect("relay url"));
        let node = |direct: Option<DirectState>, kind: PathKind| {
            let mut node = fresh_state();
            node.names.insert(test_key("bob"), nick("bob"));
            node.bind_peer_endpoint(test_key("bob"), nick("bob"), address.clone());
            node.direct.extend(direct.map(|verdict| (bob, verdict)));
            node.path_watches.assume_kind(bob, kind);
            node
        };

        let mut proven = node(Some(DirectState::Direct), PathKind::Relay);
        assert_eq!(
            proven.on_link_loss(bob, now, Spread::new(0.0)),
            Some(address.clone()),
            "the relay race returns the address to dial again"
        );
        assert!(
            proven.lane_session_wanted(bob, now),
            "the offer is not held back"
        );
        assert_eq!(
            proven.on_link_loss(endpoint_id(2), now, Spread::new(0.0)),
            None,
            "an unknown peer"
        );
        for (direct, kind, why) in [
            (Some(DirectState::Direct), PathKind::Ip, "UDP still holds"),
            (
                Some(DirectState::RelayOnly),
                PathKind::Relay,
                "never proven",
            ),
            (None, PathKind::Relay, "no verdict"),
        ] {
            assert_eq!(
                node(direct, kind).on_link_loss(bob, now, Spread::new(0.0)),
                None,
                "{why}"
            );
        }
    }

    /// Whether `on_link_loss` planned a re-graft of `bob` that was not planned before.
    fn planned(state: &mut EventLoopState, bob: EndpointId, now: Instant, spread: Spread) -> bool {
        let before = state.regraft_planned(bob);
        state.on_link_loss(bob, now, spread);
        !before && state.regraft_planned(bob)
    }

    /// A proven pair that loses its link is re-grafted in about a second, whatever the other links
    /// of the node are,
    /// not at the heal tick (10 to 15 s). A pair that flaps is paced by the relink cooldown.
    #[test]
    fn a_proven_peer_that_lost_its_link_is_regrafted_in_about_a_second() {
        let _guard = ::habilis_network_test_tracing::init();
        let (bob, carol) = (endpoint_id(1), endpoint_id(2));
        let now = Instant::now();
        let after = |millis: u64| now + Duration::from_millis(millis);
        let lost = |peers_left: &[EndpointId], verdict: DirectState| {
            let mut node = fresh_state();
            node.direct.insert(bob, verdict);
            for peer in peers_left {
                node.link(*peer);
            }
            node
        };

        let mut centered = lost(&[], DirectState::Direct);
        assert!(
            planned(&mut centered, bob, now, Spread::new(0.0)),
            "a centered jitter regrafts the peer at once"
        );
        assert!(centered.take_regrafts_due(after(900)).is_empty(), "not yet");
        assert_eq!(centered.take_regrafts_due(after(1100)), vec![bob], "due");
        assert!(
            centered.take_regrafts_due(after(1200)).is_empty(),
            "taken once"
        );

        let mut early = lost(&[], DirectState::Direct);
        assert!(
            planned(&mut early, bob, now, Spread::new(-1.0)),
            "an early jitter does not regraft the peer yet"
        );
        assert_eq!(
            early.take_regrafts_due(after(750)),
            vec![bob],
            "jitter down"
        );
        let mut late = lost(&[], DirectState::Direct);
        assert!(
            planned(&mut late, bob, now, Spread::new(1.0)),
            "a late jitter still regrafts the peer"
        );
        assert!(late.take_regrafts_due(after(1250)).is_empty(), "jitter up");
        assert_eq!(
            late.take_regrafts_due(after(1350)),
            vec![bob],
            "only the peer that lost its link is due for a regraft"
        );

        let mut back = lost(&[], DirectState::Direct);
        planned(&mut back, bob, now, Spread::new(0.0));
        back.link(bob);
        assert!(
            back.take_regrafts_due(after(1100)).is_empty(),
            "the link came back"
        );

        let mut other_link = lost(&[carol], DirectState::Direct);
        assert!(
            planned(&mut other_link, bob, now, Spread::new(0.0)),
            "a proven pair is grafted again whatever the other links are"
        );
        let mut unproven = lost(&[], DirectState::RelayOnly);
        assert!(
            !planned(&mut unproven, bob, now, Spread::new(0.0)),
            "never proven"
        );
        let mut flapping = lost(&[], DirectState::Direct);
        flapping.note_relink(bob, now);
        assert!(
            !planned(&mut flapping, bob, now, Spread::new(0.0)),
            "on the relink cooldown"
        );
    }

    /// A pair that reads as the relay is raced again by `on_link_loss`, and its graft
    /// follows the attach. A quick re-graft would dial the relay for nothing and arm the backoff.
    #[test]
    fn a_pair_that_reads_as_the_relay_is_not_regrafted_quickly() {
        use crate::transport::probe::PathKind;
        let _guard = ::habilis_network_test_tracing::init();
        let (bob, now) = (endpoint_id(1), Instant::now());
        let lost = |kind: PathKind| {
            let mut node = fresh_state();
            node.direct.insert(bob, DirectState::Direct);
            node.path_watches.assume_kind(bob, kind);
            node
        };

        assert!(
            !planned(&mut lost(PathKind::Relay), bob, now, Spread::new(0.0)),
            "the relay reading belongs to the race"
        );
        assert!(
            planned(&mut lost(PathKind::Ip), bob, now, Spread::new(0.0)),
            "an IP path is grafted again"
        );
    }

    /// The release rule's two answers, on a node that lets go at two links.
    fn two_link_node() -> EventLoopState {
        let mut state = fresh_state();
        state.rendezvous_release_links = 2;
        state
    }

    #[test]
    fn a_node_below_the_release_count_wants_the_rendezvous() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        state.linked_endpoints.insert(endpoint_id(1));
        assert!(
            state.rendezvous_wanted(),
            "a node below the release count wants the rendezvous"
        );
        assert!(
            !state.should_release_rendezvous(Instant::now()),
            "one link is not enough"
        );
    }

    #[test]
    fn a_node_at_the_release_count_lets_go_and_stops_wanting_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        assert!(
            state.should_release_rendezvous(Instant::now()),
            "a node at the release count lets go of the rendezvous"
        );

        state.rendezvous_flags.remove(&RendezvousFlag::Linked);
        assert!(
            !state.rendezvous_wanted(),
            "enough links: no graft, no offer"
        );
        assert!(
            !state.should_release_rendezvous(Instant::now()),
            "nothing left to let go of"
        );
    }

    /// Gossip ends the link some time after the release, and the heal tick and
    /// every link event ask again meanwhile. A node already released must not be
    /// due again, or it tells gossip to leave a second time and logs it twice.
    #[test]
    fn a_node_that_has_released_is_not_due_again_while_the_link_is_still_up() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        assert!(
            state.should_release_rendezvous(Instant::now()),
            "the first release is due while the link is up"
        );

        state.mark_rendezvous_released(endpoint_id(9));

        assert!(
            !state.should_release_rendezvous(Instant::now()),
            "a node that released is not due again while its link stays up"
        );
    }

    /// A mesh that split into islands, each with links enough, never visits the rendezvous on its
    /// own: nothing is owed and no link is below the count. Each node comes back once in a long
    /// while, and the beacon introduces the islands to each other.
    #[test]
    fn a_node_that_let_go_wants_the_rendezvous_again_when_its_return_falls_due() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.mark_rendezvous_released(endpoint_id(9));
        state.rendezvous_flags.remove(&RendezvousFlag::Linked);
        assert!(
            !state.rendezvous_wanted(),
            "it let go a moment ago: no visit yet"
        );
        assert!(
            state.rendezvous_return_due.is_some(),
            "a release sets the time of its return"
        );

        state.rendezvous_return_due = Some(Instant::now());
        state.pay_periodic_return(Instant::now(), endpoint_id(9));

        assert!(
            state.rendezvous_wanted(),
            "a return that fell due is wanted although the links are enough"
        );
    }

    /// A return that fell due and found no link is not wanted for ever: the visit is bounded
    /// like an owed one, or a member whose visit cannot link grafts and offers at every tick.
    #[test]
    fn a_return_that_fell_due_and_got_no_link_is_not_wanted_after_the_comeback_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.mark_rendezvous_released(endpoint_id(9));
        let window = tuning::RENDEZVOUS_COMEBACK;
        state.rendezvous_return_due = Instant::now().checked_sub(window + Duration::from_secs(1));

        assert!(
            !state.rendezvous_wanted(),
            "a return that fell due a window ago and found no link is wanted for ever"
        );
    }

    /// The periodic return is paid on the heal tick as an owed one: wanted for the comeback
    /// window, due again one period later, and not paid twice.
    #[test]
    fn a_periodic_return_that_fell_due_is_paid_once_and_set_again_one_period_later() {
        let _guard = ::habilis_network_test_tracing::init();
        let local = endpoint_id(9);
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.mark_rendezvous_released(local);
        let now = Instant::now();
        state.rendezvous_return_due = Some(now);

        state.pay_periodic_return(now, local);

        assert!(state.rendezvous_wanted(), "the visit is wanted now");
        let period = tuning::RENDEZVOUS_PERIODIC_RETURN;
        let next = state.rendezvous_return_due.expect("it is set again");
        assert!(next >= now + period, "the next return is a period away");
        let owed_until = state.rendezvous_comeback_until;

        state.pay_periodic_return(now + Duration::from_secs(1), local);

        assert_eq!(
            state.rendezvous_comeback_until, owed_until,
            "a return that is not due is not paid again"
        );
        state.rendezvous_comeback_until = now.checked_sub(Duration::from_secs(1));
        assert!(!state.rendezvous_wanted(), "the visit ends with its window");
    }

    #[test]
    fn the_return_of_a_node_that_let_go_falls_due_one_period_later_at_the_earliest() {
        let _guard = ::habilis_network_test_tracing::init();
        let period = tuning::RENDEZVOUS_PERIODIC_RETURN;
        for seed in 1..=8 {
            let after = super::rendezvous_return_after(endpoint_id(seed));
            assert!(
                after >= period,
                "seed {seed}: {after:?} is before the period"
            );
            assert!(
                after <= period + period / 2,
                "seed {seed}: {after:?} is later than half a period more"
            );
        }
        assert_ne!(
            super::rendezvous_return_after(endpoint_id(1)),
            super::rendezvous_return_after(endpoint_id(2)),
            "two members do not come back together"
        );
    }

    #[test]
    fn a_visit_that_the_period_asked_for_lasts_its_dwell_time_before_the_node_lets_go() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.mark_rendezvous_released(endpoint_id(9));
        let now = Instant::now();
        state.rendezvous_return_due = Some(now);

        state.note_rendezvous_link_up(now);

        assert!(
            !state.should_release_rendezvous(now),
            "the visit lasts its dwell time: the beacon needs it to introduce the islands"
        );
        let after_dwell = now + tuning::RENDEZVOUS_DWELL;
        assert!(
            state.should_release_rendezvous(after_dwell),
            "the node still lets go once the dwell the period asked for has passed"
        );
    }

    #[test]
    fn a_link_that_comes_up_before_the_return_is_due_asks_for_no_dwell() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.mark_rendezvous_released(endpoint_id(9));
        let now = Instant::now();

        state.note_rendezvous_link_up(now);

        assert!(
            state.should_release_rendezvous(now),
            "the node lets go at once when no dwell is owed"
        );
    }

    #[test]
    fn a_link_that_comes_back_ends_the_wait_for_the_return() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.mark_rendezvous_released(endpoint_id(9));
        assert!(
            state.rendezvous_return_due.is_some(),
            "the return is due while the rendezvous link is down"
        );

        state.note_rendezvous_link_up(Instant::now());

        assert!(
            state.rendezvous_return_due.is_none(),
            "the link coming back clears the owed return"
        );
    }

    #[test]
    fn a_node_that_falls_below_the_count_comes_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        assert!(
            !state.rendezvous_wanted(),
            "a node that falls below the count stops wanting the rendezvous"
        );

        state.linked_endpoints.remove(&endpoint_id(2));

        assert!(
            state.rendezvous_wanted(),
            "falling below the count makes the node want the rendezvous again"
        );
    }

    #[test]
    fn the_node_that_hosts_the_rendezvous_keeps_its_link() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state
            .rendezvous_flags
            .insert(RendezvousFlag::HostsRendezvous);
        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        for seed in 1..=5 {
            state.linked_endpoints.insert(endpoint_id(seed));
        }
        assert!(
            !state.should_release_rendezvous(Instant::now()),
            "its link keeps the beacon's gossip view non-empty for a joiner"
        );
        assert!(
            state.rendezvous_wanted(),
            "hosting the rendezvous keeps the node wanting it"
        );
    }

    #[test]
    fn an_owed_return_makes_a_node_with_enough_links_want_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.owe_rendezvous_return(Instant::now());
        assert!(
            state.rendezvous_wanted(),
            "an owed return makes a node with enough links want the rendezvous"
        );
    }

    /// A debt with an end: a node refused again and again at the rendezvous
    /// stops offering when the return it owed expires.
    #[test]
    fn an_owed_return_ends_at_its_deadline() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        let long_ago = Instant::now()
            .checked_sub(tuning::RENDEZVOUS_COMEBACK + Duration::from_secs(1))
            .expect("a past instant");
        state.owe_rendezvous_return(long_ago);

        assert!(
            !state.rendezvous_wanted(),
            "past the deadline the node no longer wants the rendezvous"
        );
    }

    /// A node that came back stays its dwell time before it lets go again, and
    /// lets go on its own once the time has passed, with no link event to
    /// trigger it.
    #[test]
    fn a_node_that_came_back_lets_go_again_after_its_dwell_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.owe_rendezvous_return(Instant::now());
        let now = Instant::now();
        state.note_rendezvous_link_up(now);
        assert!(
            state.rendezvous_flags.contains(&RendezvousFlag::Linked),
            "the rendezvous link stays up after the return"
        );
        assert!(
            !state.should_release_rendezvous(now),
            "the visit has just begun"
        );

        let later = now + tuning::RENDEZVOUS_DWELL + Duration::from_secs(1);

        assert!(
            state.should_release_rendezvous(later),
            "the dwell time has passed and the links are enough"
        );
        assert!(
            state.rendezvous_comeback_until.is_none(),
            "the debt was paid by the visit"
        );
    }

    /// A first visit has no dwell: a joiner lets go as soon as it has the links.
    #[test]
    fn a_first_visit_has_no_dwell_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = two_link_node();
        state.linked_endpoints.insert(endpoint_id(1));
        state.linked_endpoints.insert(endpoint_id(2));
        state.note_rendezvous_link_up(Instant::now());
        assert!(
            state.should_release_rendezvous(Instant::now()),
            "a first visit has no dwell time and lets go at once"
        );
    }

    /// An unsigned chat message carrying `id` — enough to exercise
    /// `mark_seen`, which keys on `dedup_key()` (`SHA-256(pubkey ‖ id)`).
    fn msg_with_id(id: &MessageId) -> messages::Verified {
        plain_with_id(id).sign(&protocol::Identity::generate())
    }

    fn plain_with_id(id: &MessageId) -> Message {
        let mut message = Message::new_app(
            &MeshId::from("test"),
            &nick("author-nick"),
            AppFrameParams::new(
                protocol::AppTag::try_new("app_msg").expect("a valid app tag"),
                None,
                None,
                MessageBody::from("body"),
            ),
        );
        message.id = id.clone();
        message
    }

    /// A valid (curve-point) `EndpointId` derived deterministically from
    /// a seed — `EndpointId::from_bytes` rejects arbitrary bytes.
    // The `known_endpoints` / `quiet` fields are `BoundedFifoSet`s wired with
    // their caps — the generic FIFO/dedup/remove behavior is covered in
    // `bounded_fifo_set`; these only assert the state wires the right cap.
    #[test]
    fn known_endpoints_field_is_capped() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let first = endpoint_id(0);
        state.known_endpoints.insert(first);
        for index in 0..KNOWN_ENDPOINTS_CAP {
            state.known_endpoints.insert(endpoint_id(
                u8::try_from(index + 1).expect("the cap is 64, so the index fits a u8"),
            ));
        }
        assert!(
            state.known_endpoints.len() <= KNOWN_ENDPOINTS_CAP,
            "the endpoints cache never grows past its cap"
        );
        assert!(
            !state.known_endpoints.contains(&first),
            "oldest evicted past the cap"
        );
    }

    /// A card names a nickname and no key. The hint goes to the one key that answers to the
    /// nickname, to no key when none does, and nowhere when two live keys do: the card does not
    /// say which of them it is.
    #[test]
    fn a_card_hint_goes_to_the_only_key_of_its_nickname() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let first = iroh::EndpointAddr::new(endpoint_id(1));
        let second = iroh::EndpointAddr::new(endpoint_id(2));

        state.note_peer_endpoint(nick("carol"), first.clone());
        assert_eq!(
            state.peer_endpoints.get("carol"),
            Some(&first),
            "a card before any frame of the peer binds the hint"
        );
        assert!(
            !state.hint_owner.contains_key("carol"),
            "a hint with no key has no owner"
        );

        state.peer_for_test("bob");
        state.note_peer_endpoint(nick("bob"), first.clone());
        assert_eq!(
            state.hint_owner.get("bob"),
            Some(&test_key("bob")),
            "the one key of the nickname owns the hint"
        );

        let other = AuthorKey::from_bytes([77; 32]);
        state.names.insert(other, nick("bob"));
        state.peers.insert(other);
        state.note_peer_endpoint(nick("bob"), second);
        assert_eq!(
            state.peer_endpoints.get("bob"),
            Some(&first),
            "a card moved the hint of a nickname that two live keys use"
        );
    }

    /// A card names a nickname and no key. A live key and a quiet key can share a nickname, and
    /// only the live one answers there: the hint goes to it, as a send by nickname does.
    #[test]
    fn a_card_hint_goes_to_the_live_key_when_a_quiet_key_shares_the_nickname() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let live = test_key("bob");
        state.peer_for_test("bob");
        let quiet = AuthorKey::from_bytes([77; 32]);
        state.names.insert(quiet, nick("bob"));
        state.quiet.insert(quiet);
        let card = iroh::EndpointAddr::new(endpoint_id(1));

        state.note_peer_endpoint(nick("bob"), card.clone());

        assert_eq!(
            state.peer_endpoints.get("bob"),
            Some(&card),
            "a quiet key made the card of a nickname that one live key uses ambiguous"
        );
        assert_eq!(
            state.hint_owner.get("bob"),
            Some(&live),
            "the live key does not own the hint"
        );
    }

    /// The dial hint of a nickname has one owner. The roster has a row for each live key, and only
    /// the owner reads `Direct`.
    #[test]
    fn only_the_key_that_owns_the_hint_reads_direct() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let linked = endpoint_id(1);
        state.linked_endpoints.insert(linked);
        let (owner, other) = (test_key("bob"), AuthorKey::from_bytes([77; 32]));
        for key in [owner, other] {
            state.names.insert(key, nick("bob"));
            state.peers.insert(key);
            state.exposure.surface(key);
        }
        state.bind_peer_endpoint(owner, nick("bob"), iroh::EndpointAddr::new(linked));

        let snapshot = state.roster_snapshot();
        let mut reaches: Vec<Reach> = snapshot.peers.iter().map(|row| row.reach).collect();
        reaches.sort_by_key(|reach| matches!(reach, Reach::Gossip));
        assert_eq!(
            reaches,
            vec![Reach::Direct, Reach::Gossip],
            "one row reads Direct (the owner) and the other reads Gossip: {snapshot:?}"
        );
    }

    /// Two live peers use one nickname. The roster JSON names the key of each row, in the field
    /// `key` (64 lowercase hex digits), so a client of the roster can send to one of them by key.
    #[test]
    fn the_roster_json_of_two_peers_with_one_nickname_names_both_keys() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (first, second) = (test_key("twin#first"), test_key("twin#second"));
        for key in [first, second] {
            state.names.insert(key, nick("twin"));
            state.peers.insert(key);
            state.exposure.surface(key);
        }

        let json = serde_json::to_value(state.roster_snapshot()).expect("a roster serializes");

        let rows = json["peers"]
            .as_array()
            .expect("the roster has a peers array");
        let key_of = |row: &serde_json::Value| row["key"].as_str().map(str::to_owned);
        let mut keys: Vec<String> = rows.iter().filter_map(key_of).collect();
        keys.sort();
        let mut want = vec![first.to_string(), second.to_string()];
        want.sort();
        assert_eq!(
            keys, want,
            "the rows of the roster do not name both keys: {json}"
        );
    }

    /// The dial hint of a nickname has one owner, and the lane of a row is the lane of that hint.
    /// A quiet key under the same nickname owns no hint, so its row reads no lane.
    #[test]
    fn only_the_key_that_owns_the_hint_reads_its_lane() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.overlay = Overlay::Meshed;
        let bob = endpoint_id(1);
        let (owner, quiet) = (test_key("bob"), test_key("bob#quiet"));
        for key in [owner, quiet] {
            state.names.insert(key, nick("bob"));
        }
        state.peers.insert(owner);
        state.exposure.surface(owner);
        state.quiet.insert(quiet);
        state.bind_peer_endpoint(owner, nick("bob"), iroh::EndpointAddr::new(bob));
        state.direct.insert(bob, DirectState::Direct);

        let snapshot = state.roster_snapshot();
        let mut lanes: Vec<(bool, Lane)> = snapshot
            .peers
            .iter()
            .map(|row| (row.quiet, row.transport))
            .collect();
        lanes.sort_by_key(|(is_quiet, _)| *is_quiet);

        assert_eq!(
            lanes,
            vec![(false, Lane::Unicast), (true, Lane::Unreachable)],
            "the quiet key read the lane of the hint that the live key owns: {snapshot:?}"
        );
    }

    /// A directed send to a roster row needs a row that one live peer owns: a quiet row has a
    /// dead endpoint, and a nickname of two live peers is refused by the engine.
    #[test]
    fn the_addressees_of_a_roster_are_the_live_nicknames_that_one_peer_uses() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.peer_for_test("solo");
        state.surfaced_for_test("solo");
        for key in [test_key("twin#first"), test_key("twin#second")] {
            state.names.insert(key, nick("twin"));
            state.peers.insert(key);
            state.exposure.surface(key);
        }
        state.quiet_for_test("gone");
        // One live key and one quiet key under one nickname are one member.
        state.peer_for_test("mixed");
        state.surfaced_for_test("mixed");
        let quiet_twin = test_key("mixed#quiet");
        state.names.insert(quiet_twin, nick("mixed"));
        state.quiet.insert(quiet_twin);

        let snapshot = state.roster_snapshot();
        let mut addressed: Vec<&str> = snapshot.addressees().map(Nickname::as_str).collect();
        addressed.sort_unstable();
        let shared: Vec<&str> = snapshot
            .ambiguous_nicknames()
            .map(Nickname::as_str)
            .collect();

        assert_eq!(
            addressed,
            vec!["mixed", "solo"],
            "a quiet row and a nickname of two live peers are no addressee: {snapshot:?}"
        );
        assert_eq!(
            shared,
            vec!["twin"],
            "only the nickname of two live peers is ambiguous: {snapshot:?}"
        );
    }

    /// A live peer that is not shown yet has no row, but a send to its nickname still counts it. A
    /// nickname that a shown peer and an unshown live peer use is ambiguous, and no lobby packet is
    /// sent to it.
    #[test]
    fn a_nickname_of_a_shown_peer_and_an_unshown_live_peer_is_no_addressee() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.peer_for_test("solo");
        state.surfaced_for_test("solo");
        let shown = test_key("bob#shown");
        let hidden = test_key("bob#hidden");
        for key in [shown, hidden] {
            state.names.insert(key, nick("bob"));
            state.peers.insert(key);
        }
        state.exposure.surface(shown);

        let snapshot = state.roster_snapshot();
        let addressed: Vec<&str> = snapshot.addressees().map(Nickname::as_str).collect();
        let shared: Vec<&str> = snapshot
            .ambiguous_nicknames()
            .map(Nickname::as_str)
            .collect();

        assert_eq!(
            addressed,
            vec!["solo"],
            "the engine refuses a send to bob, so the lobby must not address it: {snapshot:?}"
        );
        assert_eq!(
            shared,
            vec!["bob"],
            "the unshown live peer counts toward the ambiguity: {snapshot:?}"
        );
    }

    #[test]
    fn roster_reach_tags_only_live_links_direct() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let linked_ep = endpoint_id(1);
        let stale_ep = endpoint_id(2);
        // A peer whose advertised endpoint is a live link → direct.
        state.peer_for_test("linked");
        state.surfaced_for_test("linked");
        state.bind_peer_endpoint(
            test_key("linked"),
            nick("linked"),
            iroh::EndpointAddr::new(linked_ep),
        );
        state.linked_endpoints.insert(linked_ep);
        // Advertised, but the endpoint is not (any longer) a live link → gossip.
        state.peer_for_test("unlinked");
        state.surfaced_for_test("unlinked");
        state.bind_peer_endpoint(
            test_key("unlinked"),
            nick("unlinked"),
            iroh::EndpointAddr::new(stale_ep),
        );
        // No PeerInfo seen yet → no binding → gossip.
        state.peer_for_test("unknown");
        state.surfaced_for_test("unknown");
        // Quiet evictees are never live-linked → gossip.
        state.quiet_for_test("quiet");

        let snapshot = state.roster_snapshot();
        let reach = |name: &str| {
            let found = snapshot
                .peers
                .iter()
                .find(|entry| entry.nickname.as_str() == name);
            found
                .unwrap_or_else(|| panic!("{name} missing from roster"))
                .reach
        };
        assert_eq!(
            reach("linked"),
            Reach::Direct,
            "a linked peer reads as direct"
        );
        assert_eq!(
            reach("unlinked"),
            Reach::Gossip,
            "an unlinked peer reads as gossip reach"
        );
        assert_eq!(
            reach("unknown"),
            Reach::Gossip,
            "an unknown peer reads as gossip reach"
        );
        assert_eq!(
            reach("quiet"),
            Reach::Gossip,
            "a quiet peer reads as gossip reach"
        );
    }

    #[test]
    fn direct_state_follows_conn_path_readings_and_counts() {
        use crate::gossip::PathSummary;
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        // The mapping only reaches `RelayOnly` on a mesh whose relay may carry
        // payload; the lookup-only half is
        // `a_relay_reading_never_demotes_a_proven_peer_on_a_lookup_only_mesh`.
        state.relay_transport = PayloadPath::RelayAllowed;
        state.observe_path(endpoint_id(1), PathSummary::Direct);
        state.observe_path(endpoint_id(2), PathSummary::Relay);
        state.start_probe(endpoint_id(3));
        assert_eq!(
            state.direct_counts(),
            DirectCounts {
                direct: 1,
                relay_only: 1,
                pending: 1
            },
            "the direct counts track each path reading"
        );
    }

    /// A mixed or empty reading proves nothing about the selected path, so
    /// it must neither promote an unproven peer nor demote a proven one.
    #[test]
    fn a_mixed_or_unknown_reading_never_changes_what_is_known() {
        use crate::gossip::PathSummary;
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.observe_path(endpoint_id(1), PathSummary::Mixed);
        state.observe_path(endpoint_id(2), PathSummary::Unknown);
        assert!(
            state.direct.is_empty(),
            "a mixed reading leaves the direct map empty"
        );
        state.direct.insert(endpoint_id(3), DirectState::Direct);
        state.observe_path(endpoint_id(3), PathSummary::Mixed);
        state.observe_path(endpoint_id(3), PathSummary::Unknown);
        assert_eq!(
            state.direct.get(&endpoint_id(3)),
            Some(&DirectState::Direct),
            "peer 3 keeps its direct state through a mixed reading"
        );
        state.direct.insert(endpoint_id(4), DirectState::RelayOnly);
        state.observe_path(endpoint_id(4), PathSummary::Mixed);
        assert_eq!(
            state.direct.get(&endpoint_id(4)),
            Some(&DirectState::RelayOnly),
            "peer 4 keeps its relay-only state through an unknown reading"
        );
    }

    /// On a lookup-only mesh the census reading cannot demote a proven peer.
    /// `gossip::recv` gates its own `observe_path` for the same reason — a link
    /// up *is* the proof there, and `conn_path` cannot see which path is
    /// selected — but the census tick (`daemon::timers`) calls it ungated, so
    /// the gate belongs here. A `Relay` reading on a peer the accept gate and
    /// the probe both admitted would otherwise stop every payload lane to it.
    #[test]
    fn a_relay_reading_never_demotes_a_proven_peer_on_a_lookup_only_mesh() {
        use crate::gossip::PathSummary;
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.relay_transport = PayloadPath::DirectOnly;
        state.direct.insert(endpoint_id(1), DirectState::Direct);
        state.observe_path(endpoint_id(1), PathSummary::Relay);
        assert_eq!(
            state.direct.get(&endpoint_id(1)),
            Some(&DirectState::Direct),
            "the relay may not carry payload, so a relayed reading proves nothing"
        );
    }

    /// The census reads every linked peer every 10 s, so it must never undo a probe verdict: with the relay allowed, a `Relay`
    /// reading cannot tell which path iroh selected, and it was turning a probe-proven `Direct`, or a `Pending` with a probe in
    /// flight, into `RelayOnly`. A reading fills a peer with no state, and promotes a relay-only link that punched a direct path.
    #[test]
    fn a_census_reading_never_overwrites_a_probe_verdict_with_the_relay_allowed() {
        use crate::gossip::PathSummary;
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.relay_transport = PayloadPath::RelayAllowed;
        state.direct.insert(endpoint_id(1), DirectState::Direct);
        let probe = state.start_probe(endpoint_id(2));
        state.direct.insert(endpoint_id(3), DirectState::RelayOnly);

        for summary in [PathSummary::Relay, PathSummary::Mixed, PathSummary::Unknown] {
            state.observe_path(endpoint_id(1), summary);
            state.observe_path(endpoint_id(2), summary);
        }
        state.observe_path(endpoint_id(2), PathSummary::Direct);
        state.observe_path(endpoint_id(3), PathSummary::Relay);
        state.observe_path(endpoint_id(4), PathSummary::Relay);

        assert_eq!(
            state.direct.get(&endpoint_id(1)),
            Some(&DirectState::Direct),
            "a probe-proven direct peer survives a census tick that reads the relay"
        );
        assert_eq!(
            state.direct.get(&endpoint_id(2)),
            Some(&DirectState::Pending(probe)),
            "a peer with a probe in flight is not overwritten by any reading"
        );
        assert_eq!(
            state.direct.get(&endpoint_id(3)),
            Some(&DirectState::RelayOnly),
            "a relay reading confirms a relay-only link"
        );
        assert_eq!(
            state.direct.get(&endpoint_id(4)),
            Some(&DirectState::RelayOnly),
            "a peer with no state takes the reading"
        );
        state.observe_path(endpoint_id(3), PathSummary::Direct);
        assert_eq!(
            state.direct.get(&endpoint_id(3)),
            Some(&DirectState::Direct),
            "a relay-only link that punched a direct path is promoted"
        );
    }

    #[test]
    fn roster_reach_counts_the_rendezvous_link_for_the_beacon() {
        // The beacon gossips *as* the rendezvous, so a joiner's only link to
        // it is the rendezvous link (kept out of `linked_endpoints`). The
        // beacon's `PeerInfo` advertises the rendezvous endpoint, so the
        // roster must still tag it `direct` while we're rendezvous-linked.
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let rendezvous_ep = endpoint_id(7);
        state.rendezvous_id = Some(rendezvous_ep);
        state.peer_for_test("beacon");
        state.surfaced_for_test("beacon");
        state.bind_peer_endpoint(
            test_key("beacon"),
            nick("beacon"),
            iroh::EndpointAddr::new(rendezvous_ep),
        );

        let reach = |current: &EventLoopState| {
            let roster = current.roster_snapshot();
            let beacon = roster
                .peers
                .iter()
                .find(|entry| entry.nickname.as_str() == "beacon");
            beacon.expect("beacon in roster").reach
        };

        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        assert_eq!(reach(&state), Reach::Direct, "linked rendezvous → direct");

        state.rendezvous_flags.remove(&RendezvousFlag::Linked);
        assert_eq!(reach(&state), Reach::Gossip, "rendezvous down → gossip");
    }

    #[test]
    fn roster_transport_mirrors_the_send_decision() {
        use crate::transport::Lane;
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.overlay = Overlay::Meshed;
        // Known endpoint while meshed → unicast (the send path would dial it).
        state.peer_for_test("dialable");
        state.surfaced_for_test("dialable");
        state.bind_peer_endpoint(
            test_key("dialable"),
            nick("dialable"),
            iroh::EndpointAddr::new(endpoint_id(1)),
        );
        state.direct.insert(endpoint_id(1), DirectState::Direct);
        // No PeerInfo yet → nothing to dial → unreachable for directed frames.
        state.peer_for_test("unknown");
        state.surfaced_for_test("unknown");

        let lane = |current: &EventLoopState, name: &str| {
            let roster = current.roster_snapshot();
            let entry = roster
                .peers
                .iter()
                .find(|entry| entry.nickname.as_str() == name);
            entry
                .unwrap_or_else(|| panic!("{name} missing from roster"))
                .transport
        };
        assert_eq!(
            lane(&state, "dialable"),
            Lane::Unicast,
            "a dialable peer takes the unicast lane"
        );
        assert_eq!(
            lane(&state, "unknown"),
            Lane::Unreachable,
            "an unknown peer has no lane"
        );

        // Unmeshed: the known endpoint is reached via the multihop transport (iroh
        // picks a direct path when meshed, else the multihop one), so the column
        // reads `multihop` rather than a direct `unicast`.
        state.overlay = Overlay::NeverMeshed;
        assert_eq!(
            lane(&state, "dialable"),
            Lane::Multihop,
            "the lane follows the send decision for a dialable peer"
        );
    }

    #[test]
    fn quiet_field_is_capped() {
        // `quiet` is drained only on return, so the cap is what stops a churn /
        // sybil stream of one-shot nicknames from growing it without bound.
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        for index in 0..(QUIET_CAP + 5) {
            state.quiet_for_test(&format!("ghost-{index}"));
        }
        assert!(
            state.quiet.len() <= QUIET_CAP,
            "quiet stays capped under churn: {}",
            state.quiet.len()
        );
    }

    #[test]
    fn mark_seen_delegates_dedup() {
        // Smoke test the `EventLoopState` -> `BoundedFifoSet` delegation; the
        // bounded-FIFO/eviction logic itself is covered in `habilis-network-util`.
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let message = msg_with_id(&MessageId::random());
        assert!(
            !state.mark_seen(&message),
            "first sighting is not a duplicate"
        );
        assert!(state.mark_seen(&message), "second sighting is a duplicate");
    }

    /// A key that renamed owns a dial hint under each nickname it used. When it departs, every one
    /// of them goes, and the call gives back the address of each.
    #[test]
    fn a_departed_key_takes_every_dial_hint_it_owns() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let key = test_key("swift-cedar");
        let (old_endpoint, new_endpoint) = (endpoint_id(31), endpoint_id(32));
        state.peers.insert(key);
        state.names.insert(key, nick("swift-cedar"));
        state.bind_peer_endpoint(
            key,
            nick("swift-cedar"),
            iroh::EndpointAddr::new(old_endpoint),
        );
        state.names.insert(key, nick("calm-otter"));
        state.bind_peer_endpoint(
            key,
            nick("calm-otter"),
            iroh::EndpointAddr::new(new_endpoint),
        );

        let given_back = state.forget_key(key);
        let left: Vec<&Nickname> = state.peer_endpoints.keys().collect();

        assert_eq!(given_back.len(), 2, "one address for each hint that went");
        for used in [old_endpoint, new_endpoint] {
            assert!(
                given_back.contains(&iroh::EndpointAddr::new(used)),
                "the address of a hint that went was not given back"
            );
        }
        assert!(
            state.peer_endpoints.is_empty(),
            "a hint under a previous nickname of the departed key stayed: {left:?}"
        );
        assert!(
            state.hint_owner.is_empty(),
            "the owner of a hint that went stayed"
        );
    }

    /// A `PeerInfo` whose proof the table refuses (a replay of an older stamp, for an endpoint a
    /// newer key holds) makes no trust, even for a key of the roster. An endpoint has one trusted
    /// signer: the key that takes it over displaces the trust of the one before.
    #[test]
    fn only_an_accepted_proof_makes_a_signer_trusted_and_an_endpoint_has_one_trusted_signer() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (older, newer) = (test_key("swift-cedar"), test_key("calm-otter"));
        let endpoint = endpoint_id(34);
        state.peers.insert(older);
        state.peers.insert(newer);

        state.note_proven_endpoint(newer, endpoint, UnixSecs::from(10));
        state.note_proven_endpoint(older, endpoint, UnixSecs::from(3));

        assert_eq!(
            state.proven_endpoints.trusted(&older),
            None,
            "a refused replay made the older key trusted for the endpoint"
        );
        assert_eq!(
            state.proven_endpoints.trusted(&newer),
            Some(endpoint),
            "the accepted proof of the newer key makes it trusted"
        );

        state.note_proven_endpoint(older, endpoint, UnixSecs::from(20));

        assert_eq!(
            state.proven_endpoints.trusted(&older),
            Some(endpoint),
            "a newer stamp takes the endpoint back"
        );
        assert_eq!(
            state.proven_endpoints.trusted(&newer),
            None,
            "the key that lost the endpoint stayed trusted for it"
        );
    }

    /// A process that restarts keeps its endpoint and makes a new key. When its clock is behind the
    /// old one, the new `PeerInfo` carries an older stamp. The old key is quiet by then, so it
    /// holds nothing against the new key: the new key takes the endpoint, whatever the stamp.
    /// Assumption: the peers of a mesh are cooperative, so no guard against a replay of an old
    /// `PeerInfo` is kept for a holder that is not live.
    #[test]
    fn a_restarted_process_with_a_clock_behind_takes_its_endpoint_from_the_quiet_old_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (old, new) = (test_key("bob#old"), test_key("bob#new"));
        let endpoint = endpoint_id(61);
        state.peers.insert(old);
        state.note_proven_endpoint(old, endpoint, UnixSecs::from(1000));
        assert_eq!(
            state.proven_endpoints.trusted(&old),
            Some(endpoint),
            "the old key is trusted for the endpoint before the restart"
        );

        state.peers.remove(&old);
        state.quiet.insert(old);
        state.peers.insert(new);
        state.note_proven_endpoint(new, endpoint, UnixSecs::from(400));

        assert_eq!(
            state.proven_endpoints.trusted(&new),
            Some(endpoint),
            "the new key of a restarted process stayed untrusted while its clock was behind"
        );
        assert_eq!(
            state.proven_endpoints.trusted(&old),
            None,
            "the quiet old key kept the trust in the endpoint"
        );
    }

    /// A holder that is live keeps its endpoint against a proof that is not newer than its own.
    /// This is the rule for a live holder, and it does not change.
    #[test]
    fn a_live_key_keeps_its_endpoint_against_an_older_stamp_of_another_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (holder, other) = (test_key("bob#holder"), test_key("bob#other"));
        let endpoint = endpoint_id(62);
        state.peers.insert(holder);
        state.peers.insert(other);
        state.note_proven_endpoint(holder, endpoint, UnixSecs::from(1000));

        state.note_proven_endpoint(other, endpoint, UnixSecs::from(400));
        state.note_proven_endpoint(other, endpoint, UnixSecs::from(1000));

        assert_eq!(
            state.proven_endpoints.trusted(&holder),
            Some(endpoint),
            "a live holder lost its endpoint to a stamp that is not newer"
        );
        assert_eq!(
            state.proven_endpoints.trusted(&other),
            None,
            "a key took the endpoint of a live holder with a stamp that is not newer"
        );
    }

    /// After a takeover the stored stamp is the stamp of the new key, not the larger stamp of the
    /// old holder. Else a second restart with a clock still behind would be refused as the first
    /// one was.
    #[test]
    fn the_stamp_of_a_takeover_replaces_the_stamp_of_the_old_holder() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (first, second, third) = (test_key("bob#1"), test_key("bob#2"), test_key("bob#3"));
        let endpoint = endpoint_id(63);
        state.quiet.insert(first);
        state.peers.insert(second);
        state.peers.insert(third);
        state.peers.insert(first);
        state.note_proven_endpoint(first, endpoint, UnixSecs::from(1000));
        state.peers.remove(&first);

        state.note_proven_endpoint(second, endpoint, UnixSecs::from(400));
        state.note_proven_endpoint(third, endpoint, UnixSecs::from(450));

        assert_eq!(
            state.proven_endpoints.trusted(&third),
            Some(endpoint),
            "the stamp of the old holder still guarded the endpoint after the takeover"
        );
    }

    /// A live key that renamed no longer answers to its old nickname. The hint under the old name
    /// is no address of the key: a send to the key follows the hint of its current name, or its
    /// proof. A key with no name on record yet has no address either.
    #[test]
    fn a_hint_under_the_old_nickname_of_a_live_key_that_renamed_is_no_address_of_the_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let key = test_key("swift-cedar");
        state.peers.insert(key);
        state.bind_peer_endpoint(
            key,
            nick("swift-cedar"),
            iroh::EndpointAddr::new(endpoint_id(35)),
        );
        assert!(
            state.address_of(&key).is_none(),
            "the owner has no name on record yet"
        );

        state.names.insert(key, nick("swift-cedar"));
        assert_eq!(
            state.address_of(&key).map(|address| address.id),
            Some(endpoint_id(35)),
            "the owner still uses the nickname"
        );

        state.names.insert(key, nick("calm-otter"));
        assert!(
            state.address_of(&key).is_none(),
            "the owner renamed, and the old nickname still has a hint"
        );
    }

    /// A departed key makes no claim to the rendezvous any more. Another nickname can still bind
    /// its endpoint, and then the endpoint keeps its state, so the claim of the key goes with the
    /// key itself.
    #[test]
    fn a_departed_key_drops_its_rendezvous_claim_while_another_nickname_binds_its_endpoint() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let key = test_key("swift-cedar");
        let endpoint = endpoint_id(33);
        state.peers.insert(key);
        state.names.insert(key, nick("swift-cedar"));
        state.bind_peer_endpoint(key, nick("swift-cedar"), iroh::EndpointAddr::new(endpoint));
        state
            .peer_endpoints
            .insert(nick("calm-otter"), iroh::EndpointAddr::new(endpoint));
        state.rival_holders.insert(key, endpoint);

        state.forget_key(key);

        assert!(
            state.endpoint_is_bound(endpoint),
            "the other nickname still binds the endpoint"
        );
        assert!(
            !state.rival_holders.contains_key(&key),
            "the departed key still holds the rendezvous"
        );
    }

    #[test]
    fn mark_seen_keys_on_pubkey_not_id() {
        // Two messages sharing an id but signed by different keys must NOT
        // dedup against each other — the fix for the id-collision suppression
        // attack. Distinct pubkeys ⇒ distinct `dedup_key`s.
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let id = MessageId::random();
        let victim =
            messages::Verified::fixture_unchecked(plain_with_id(&id), AuthorKey::from([0xaa; 32]));
        let attacker =
            messages::Verified::fixture_unchecked(plain_with_id(&id), AuthorKey::from([0xbb; 32]));
        assert!(!state.mark_seen(&victim), "victim's message is fresh");
        assert!(
            !state.mark_seen(&attacker),
            "an id-reusing message under a different key must not be deduped as the victim's"
        );
        assert!(state.mark_seen(&victim), "victim's own resend is deduped");
    }

    // Replicates the mesh-wide CPU runaway at its mechanism: a peer whose
    // transport link flaps (each `NeighborDown` drops it from
    // `linked_endpoints`, each re-learned `PeerInfo` re-passes the novelty
    // gate) must NOT re-dial once per flap. See memory
    // `cpu-runaway-membership-amplifier`.
    #[test]
    fn relink_cooldown_caps_a_flapping_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = endpoint_id(7);
        let start = Instant::now();

        // Baseline — documents the BUG: the bare novelty gate (remove+insert)
        // re-links on EVERY flap, i.e. unbounded amplification.
        let mut bare_state = fresh_state();
        let mut bare = 0;
        for _ in 0..100u32 {
            bare_state.linked_endpoints.remove(&peer);
            if bare_state.linked_endpoints.insert(peer) {
                bare += 1;
            }
        }
        assert_eq!(
            bare, 100,
            "without a cooldown every flap re-links — the runaway"
        );

        // With the cooldown: 100 flaps inside one window collapse to ONE re-link.
        let mut cooled = fresh_state();
        let mut relinks = 0;
        for index in 0..100u32 {
            let now = start + Duration::from_millis(u64::from(index) * 10);
            cooled.linked_endpoints.remove(&peer);
            if !cooled.relink_on_cooldown(peer, now) && cooled.linked_endpoints.insert(peer) {
                cooled.note_relink(peer, now);
                relinks += 1;
            }
        }
        assert_eq!(relinks, 1, "the cooldown caps re-links to once per window");

        // Past the window a genuine re-link is allowed again (no permanent lockout).
        let later = start + RELINK_COOLDOWN + Duration::from_secs(1);
        assert!(
            !cooled.relink_on_cooldown(peer, later),
            "a cooled peer stays on cooldown at the later time"
        );
    }

    // The arrival flood goes out on the first `NeighborUp`, in the same milliseconds in
    // which the endpoint gets its home relay, so it can carry no relay. Every later
    // flood is gated by the window, and the receiver keeps the first address it saw. A
    // changed address of our own must therefore call for a flood of its own.
    #[test]
    fn a_changed_own_address_is_due_a_flood_and_an_unchanged_one_is_not() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = endpoint_id(1);
        let relay: iroh::RelayUrl = "https://relay.example".parse().expect("a relay url");
        let ip: net::SocketAddr = "192.0.2.1:4000".parse().expect("an address");
        let other_ip: net::SocketAddr = "192.0.2.2:4000".parse().expect("an address");
        let without_relay = iroh::EndpointAddr::new(id).with_ip_addr(ip);
        let with_relay = without_relay.clone().with_relay_url(relay.clone());

        let mut state = fresh_state();
        assert!(
            !state.address_flood_due(&with_relay),
            "before the first flood there is nothing to repair"
        );

        state.last_flooded_addr = Some(without_relay.clone());
        assert!(
            !state.address_flood_due(&without_relay),
            "an address that did not change is not flooded again"
        );
        assert!(
            state.address_flood_due(&with_relay),
            "the relay arrived after the flood"
        );

        state.last_flooded_addr = Some(with_relay.clone());
        assert!(
            !state.address_flood_due(&with_relay),
            "the flooded address is the current one"
        );
        assert!(
            state.address_flood_due(
                &iroh::EndpointAddr::new(id)
                    .with_relay_url(relay)
                    .with_ip_addr(other_ip)
            ),
            "an IP address changed"
        );
        assert!(
            state.address_flood_due(&iroh::EndpointAddr::new(id).with_ip_addr(ip)),
            "the relay was lost"
        );
    }

    #[test]
    fn the_order_of_the_addresses_does_not_make_an_address_differ() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = endpoint_id(1);
        let first: net::SocketAddr = "192.0.2.1:4000".parse().expect("an address");
        let second: net::SocketAddr = "192.0.2.2:4000".parse().expect("an address");
        let mut state = fresh_state();
        state.last_flooded_addr = Some(
            iroh::EndpointAddr::new(id)
                .with_ip_addr(first)
                .with_ip_addr(second),
        );
        assert!(
            !state.address_flood_due(
                &iroh::EndpointAddr::new(id)
                    .with_ip_addr(second)
                    .with_ip_addr(first)
            ),
            "reordering the addresses floods nothing new"
        );
    }

    /// **Another IP address of our own ends the wait after a failed round, and the same address does not.** The rounds
    /// that failed took the paths of before, and the endpoint publishes an address that is the same too.
    #[test]
    fn another_own_address_ends_the_wait_after_a_failed_round() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ip: net::SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let other_ip: net::SocketAddr = "192.0.2.2:4000".parse().expect("an address");
            let flooded = iroh::EndpointAddr::new(endpoint_id(1)).with_ip_addr(ip);
            let moved = iroh::EndpointAddr::new(endpoint_id(1)).with_ip_addr(other_ip);
            let peer = endpoint_id(2);
            let mut state = fresh_state();
            state.last_flooded_addr = Some(flooded.clone());
            state.webrtc_admission.note_round_failed(peer);

            assert!(!state.note_own_address(&flooded), "the same address");
            assert!(state.webrtc_admission.is_resting(&peer), "the peer rests");

            assert!(
                state.note_own_address(&moved),
                "the other address is due a flood"
            );
            assert!(
                !state.webrtc_admission.is_resting(&peer),
                "the wait of before is over"
            );
        });
    }

    /// **A move of this node to another relay does not end the wait after a failed round, and its first relay does.** A
    /// round takes the relay of the peer, so another relay of our own gives it no other path. A node that had no relay
    /// was offline, or it just started. Each of the 2 is due a flood: the peers have to learn the relay.
    #[test]
    fn a_move_to_another_relay_ends_no_wait_after_a_failed_round() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ip: net::SocketAddr = "192.0.2.1:4000".parse().expect("an address");
            let no_relay = iroh::EndpointAddr::new(endpoint_id(1)).with_ip_addr(ip);
            let relays: [iroh::RelayUrl; 2] = ["https://a.example", "https://b.example"]
                .map(|url| url.parse().expect("a relay url"));
            let [first, second] = relays.map(|relay| no_relay.clone().with_relay_url(relay));
            let peer = endpoint_id(2);

            for (flooded, current, rests, what) in [
                (&first, &second, true, "a move to another relay"),
                (&first, &no_relay, true, "the loss of the relay"),
                (&no_relay, &first, false, "the first relay"),
            ] {
                let mut state = fresh_state();
                state.last_flooded_addr = Some(flooded.clone());
                state.webrtc_admission.note_round_failed(peer);

                assert!(state.note_own_address(current), "{what} is due a flood");
                assert_eq!(
                    state.webrtc_admission.is_resting(&peer),
                    rests,
                    "whether the peer still rests after {what}"
                );
            }
        });
    }

    /// **Another address of a peer ends the longest wait after failed rounds with it, once, and only that wait.** The
    /// address is the word of the peer: if it ended each wait, the peer would say when we offer.
    #[test]
    fn another_address_of_a_peer_ends_its_longest_wait_and_no_shorter_one() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            time::pause();
            let [peer, other] = [2, 3].map(endpoint_id);
            let at = |port: u16| {
                iroh::EndpointAddr::new(peer)
                    .with_ip_addr(net::SocketAddr::from(([192, 0, 2, 1], port)))
            };
            let mut state = fresh_state();
            let admission = state.webrtc_admission.clone();
            let fail = || [peer, other].map(|id| admission.note_round_failed(id));
            let mut rests_at = |port| {
                state.bind_peer_endpoint(test_key("bob"), nick("bob"), at(port));
                [peer, other].map(|id| admission.is_resting(&id))
            };
            rests_at(1);

            fail();
            assert_eq!(rests_at(2), [true, true], "a move in a short wait");

            let mut window = tuning::FAILED_ROUND_RETRY;
            while window < tuning::FAILED_ROUND_RETRY_MAX {
                time::sleep(window * 2).await;
                fail();
                window *= 2;
            }
            assert_eq!(rests_at(2), [true, true], "the same address");
            assert_eq!(rests_at(3), [false, true], "a move in the longest wait");

            fail();
            assert_eq!(rests_at(4), [true, true], "a second move after it");
        });
    }

    // The residual flap amplifier the re-link cooldown did NOT cover: every
    // `NeighborUp` re-floods our own `PeerInfo` to the whole mesh, and a
    // flapping link re-triggers `NeighborUp` on each up-transition. Every flood
    // is also answered by a graft from each peer that hears it, and a graft at
    // a full view evicts a neighbor, so a window per neighbor lets the floods
    // cascade. The window is per flood: one flapping peer, or five peers, flood
    // once per window.
    #[test]
    fn neighbors_up_in_one_window_flood_peerinfo_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();

        let mut flapping = fresh_state();
        let mut flapping_refloods = 0;
        for index in 0..100u32 {
            let now = start + Duration::from_millis(u64::from(index) * 10);
            if flapping.neighbor_up_refloods_peerinfo(now) {
                flapping.peerinfo_flood = Some(PeerInfoFlood::at(now));
                flapping_refloods += 1;
            }
        }
        assert_eq!(
            flapping_refloods, 1,
            "a flapping peer floods once per window"
        );

        let mut state = fresh_state();
        let mut refloods = 0;
        for index in 0..5u64 {
            let now = start + Duration::from_millis(index * 10);
            if state.neighbor_up_refloods_peerinfo(now) {
                state.peerinfo_flood = Some(PeerInfoFlood::at(now));
                refloods += 1;
            }
        }
        assert_eq!(refloods, 1, "five neighbors flood once per window");

        // Past the window a neighbor up floods once more (no permanent silence).
        let later = start + RELINK_COOLDOWN + Duration::from_secs(1);
        assert!(
            state.neighbor_up_refloods_peerinfo(later),
            "the first neighbor up in a window re-floods peer info"
        );
    }

    // A neighbor that comes up inside the window of a flood does not make a
    // flood of its own. It must not wait for another `NeighborUp`: the flood is
    // paid once the window ends.
    #[test]
    fn a_held_back_neighbor_up_floods_peerinfo_when_the_window_ends() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut state = fresh_state();
        state.peerinfo_flood = Some(PeerInfoFlood::at(start));

        assert!(
            !state.neighbor_up_refloods_peerinfo(start + Duration::from_secs(1)),
            "a held-back neighbor up does not re-flood inside the window"
        );
        state.defer_peerinfo();

        assert!(
            !state.take_deferred_peerinfo(start + Duration::from_secs(1)),
            "the deferred flood is not due inside the window"
        );
        let later = start + RELINK_COOLDOWN + Duration::from_secs(1);
        assert!(
            state.take_deferred_peerinfo(later),
            "due once the window ends"
        );
        assert!(!state.take_deferred_peerinfo(later), "paid once");
    }

    #[test]
    fn nothing_is_due_when_no_neighbor_up_was_held_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut state = fresh_state();
        state.peerinfo_flood = Some(PeerInfoFlood::at(start));
        assert!(
            !state.take_deferred_peerinfo(start + RELINK_COOLDOWN + Duration::from_secs(1)),
            "an empty deferral yields no flood"
        );
    }

    // A burst of newcomers in one window: the first few are owed our address at once, the rest wait for the end of the window,
    // when the flood that the loop defers serves them together. A member that mints keys makes no more floods than that.
    #[test]
    fn a_burst_of_newcomers_gets_a_few_floods_and_the_rest_are_deferred_to_the_window_end() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut state = fresh_state();

        let mut floods = 0;
        for index in 0..40u64 {
            let now = start + Duration::from_millis(index);
            if state.joined_refloods_peerinfo(true, now) {
                state.peerinfo_flood = Some(PeerInfoFlood::at(now));
                floods += 1;
            } else {
                state.defer_peerinfo();
            }
        }
        assert_eq!(
            floods, 4,
            "a window holds the burst of its newcomers and no more"
        );
        assert!(
            !state.take_deferred_peerinfo(start + Duration::from_secs(1)),
            "the deferred flood is not due inside the window"
        );
        let later = start + RELINK_COOLDOWN + Duration::from_secs(1);
        assert!(
            state.take_deferred_peerinfo(later),
            "one flood serves the deferred newcomers when the window ends"
        );
        assert!(
            state.joined_refloods_peerinfo(true, later),
            "a new window gives a newcomer its flood again"
        );
    }

    #[test]
    fn joined_refloods_peerinfo_once_per_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut state = fresh_state();

        // Twenty re-announces from twenty peers inside one window.
        let mut refloods = 0;
        for index in 0..20u64 {
            let now = start + Duration::from_millis(index * 10);
            if state.joined_refloods_peerinfo(false, now) {
                state.peerinfo_flood = Some(PeerInfoFlood::at(now));
                refloods += 1;
            }
        }
        assert_eq!(refloods, 1, "once per window, not once per peer");

        // A first sighting inside the window is not throttled.
        assert!(
            state.joined_refloods_peerinfo(true, start + Duration::from_secs(1)),
            "a newcomer's joined re-floods peer info"
        );

        // Past the window a re-announce floods once more (no permanent silence).
        let later = start + RELINK_COOLDOWN + Duration::from_secs(1);
        assert!(
            state.joined_refloods_peerinfo(false, later),
            "a joined that is not new still re-floods once the window is open"
        );
    }

    // A `NeighborDown` drops the gossip link, not the pooled unicast
    // connection the verdict describes. Erasing the verdict with the link
    // parked every directed frame on a flap until the alive tick re-probed.
    /// A gossip neighbor is one unit of the ceiling, and so is a session to it: the peer is one
    /// unit however many of the two it holds. The ledger learns of a neighbor when the link comes
    /// up, and that the peer is not one when it goes down.
    #[test]
    fn a_gossip_link_and_a_session_to_one_peer_are_one_unit_of_the_ceiling() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let bob = endpoint_id(1);
        state.webrtc_admission.note_success(bob);
        assert_eq!(
            state.webrtc_admission.direct_units(),
            1,
            "a session is one direct unit"
        );

        state.link(bob);
        assert_eq!(
            state.webrtc_admission.direct_units(),
            1,
            "the link of a peer with a session adds no unit"
        );

        state.unlink(bob);
        assert_eq!(
            state.webrtc_admission.direct_units(),
            1,
            "the session still holds the unit"
        );

        let carol = endpoint_id(2);
        state.link(carol);
        assert_eq!(
            state.webrtc_admission.direct_units(),
            2,
            "a link alone is one unit"
        );
        state.unlink(carol);
        assert_eq!(
            state.webrtc_admission.direct_units(),
            1,
            "a peer with no link and no session leaves the count"
        );
    }

    /// A meshed member that lost every link is a silent partition once the gap outlasts a heal,
    /// not before: a link closed on purpose, or a heal on its way, shows the same zero.
    #[test]
    fn a_meshed_member_without_links_is_a_silent_partition_only_after_a_heal() {
        let _guard = ::habilis_network_test_tracing::init();
        let (bob, roster) = (endpoint_id(1), 3);
        let after = tuning::silent_partition_after();
        let mut state = fresh_state();
        state.overlay = Overlay::Meshed;

        state.link(bob);
        let far = Instant::now() + after + Duration::from_secs(1);
        assert!(!state.silent_partition_due(roster, far), "a link is up");

        state.unlink(bob);
        assert!(
            !state.silent_partition_due(roster, Instant::now()),
            "the gap is young"
        );
        assert!(
            state.silent_partition_due(roster, far),
            "the gap outlasted a heal"
        );
        assert!(
            !state.silent_partition_due(0, far),
            "there is nobody to be apart from"
        );
        state.overlay = Overlay::NeverMeshed;
        assert!(!state.silent_partition_due(roster, far), "never meshed");
        state.overlay = Overlay::Meshed;

        // An unlink of a peer that was not linked leaves the clock where it was.
        state.unlink(endpoint_id(2));
        assert!(
            state.silent_partition_due(roster, far),
            "the clock did not restart"
        );

        // A link clears the gap, and the next loss starts a new one.
        state.link(bob);
        state.unlink(bob);
        assert!(
            !state.silent_partition_due(roster, Instant::now()),
            "a new gap is young"
        );
    }

    /// A degraded node that a relayed frame heals while it holds no link is meshed with zero links.
    /// It never lost a link, so no unlink started the gap: the heal starts it, and the census calls
    /// the state a silent partition once the gap outlasts a heal.
    #[test]
    fn a_degraded_node_that_heals_without_a_link_starts_counting_the_gap() {
        let _guard = ::habilis_network_test_tracing::init();
        let roster = 3;
        let after = tuning::silent_partition_after();
        let mut state = fresh_state();
        state.overlay = Overlay::Meshed;
        state.note_degraded();
        let healed_at = Instant::now();

        assert!(state.note_inbound(healed_at), "the first inbound heals it");

        assert!(
            !state.silent_partition_due(roster, healed_at),
            "the gap is young"
        );
        assert!(
            state.silent_partition_due(roster, healed_at + after + Duration::from_secs(1)),
            "meshed with no link for longer than a heal"
        );
    }

    /// A heal does not restart a gap that already runs: the unlink that began it is the start.
    #[test]
    fn a_heal_does_not_restart_a_gap_that_already_runs() {
        let _guard = ::habilis_network_test_tracing::init();
        let (bob, roster) = (endpoint_id(1), 3);
        let after = tuning::silent_partition_after();
        let mut state = fresh_state();
        state.overlay = Overlay::Meshed;
        state.link(bob);
        state.unlink(bob);
        let began = Instant::now();
        state.note_degraded();

        assert!(
            state.note_inbound(began + after / 2),
            "the first inbound heals it"
        );

        assert!(
            state.silent_partition_due(roster, began + after + Duration::from_secs(1)),
            "the heal restarted the clock"
        );
    }

    #[test]
    fn unlinking_a_peer_keeps_its_path_verdict() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let bob = endpoint_id(1);
        state.linked_endpoints.insert(bob);
        state.direct.insert(bob, DirectState::Direct);
        state.unlink(bob);
        assert!(
            state.linked_endpoints.is_empty(),
            "unlinking a peer empties the linked set"
        );
        assert_eq!(
            state.direct.get(&bob),
            Some(&DirectState::Direct),
            "unlinking a peer keeps its path verdict"
        );
    }

    #[test]
    fn a_peer_with_an_unproven_path_has_not_answered_by_that() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.start_probe(endpoint_id(1));
        state.direct.insert(endpoint_id(2), DirectState::RelayOnly);
        assert!(
            !state.member_answered(Instant::now()),
            "both states are set for a member that never answered"
        );
    }

    #[test]
    fn a_link_to_the_beacon_of_another_holder_is_an_answer() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        assert!(
            state.member_answered(Instant::now()),
            "a node that never bound a beacon is linked to the beacon of another"
        );
    }

    /// A rung change sheds the beacon and leaves `Linked` set until its link drops.
    #[test]
    fn a_link_to_the_beacon_that_a_lone_node_shed_is_no_answer() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let begun = BeaconBegun::default();
        state
            .webrtc_admission
            .watch_own_beacon(endpoint_id(9), begun.clone());
        begun.set();
        state.rendezvous_flags.insert(RendezvousFlag::Linked);
        assert!(
            !state.member_answered(Instant::now()),
            "the link is to the beacon that this node bound and shed"
        );
    }

    #[test]
    fn forgetting_a_peer_endpoint_drops_its_path_verdict() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let bob = endpoint_id(1);
        state.bind_peer_endpoint(test_key("bob"), nick("bob"), iroh::EndpointAddr::new(bob));
        state.direct.insert(bob, DirectState::Direct);
        assert_eq!(
            state.forget_peer_endpoint("bob").map(|address| address.id),
            Some(bob),
            "forgetting a peer endpoint returns its address id"
        );
        assert!(
            state.direct.is_empty(),
            "forgetting a peer endpoint leaves no path verdict"
        );
        assert!(
            state.forget_peer_endpoint("bob").is_none(),
            "a second forget finds nothing"
        );
    }

    /// Two nicknames can bind one endpoint (a node that restarted under a new name). The goodbye
    /// of one must leave the state of the endpoint to the other.
    #[test]
    fn forgetting_one_of_two_nicknames_that_bind_an_endpoint_keeps_its_state() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let shared = endpoint_id(1);
        state.bind_peer_endpoint(
            test_key("old-bob"),
            nick("old-bob"),
            iroh::EndpointAddr::new(shared),
        );
        state.bind_peer_endpoint(
            test_key("new-bob"),
            nick("new-bob"),
            iroh::EndpointAddr::new(shared),
        );
        state.direct.insert(shared, DirectState::Direct);

        state.forget_peer_endpoint("old-bob");
        assert!(
            state.direct.contains_key(&shared) && state.endpoint_is_bound(shared),
            "the goodbye of one nickname dropped the state of an endpoint that another binds"
        );

        state.forget_peer_endpoint("new-bob");
        assert!(
            state.direct.is_empty() && !state.endpoint_is_bound(shared),
            "the last nickname that binds an endpoint left its state behind"
        );
    }

    /// A key owns the hint of a nickname, and another key of the nickname is refused a hint for
    /// the same endpoint (a node that restarted with a new signing key). The state of the endpoint
    /// stays while the refused endpoint waits for its key.
    #[test]
    fn forgetting_a_hint_keeps_the_state_of_an_endpoint_that_a_refused_key_retains() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let shared = endpoint_id(1);
        state.bind_peer_endpoint(
            test_key("old-bob"),
            nick("bob"),
            iroh::EndpointAddr::new(shared),
        );
        state.retain_refused_endpoint(test_key("new-bob"), iroh::EndpointAddr::new(shared));
        state.direct.insert(shared, DirectState::Direct);

        state.forget_peer_endpoint("bob");

        assert!(
            state.direct.contains_key(&shared),
            "the state of an endpoint that a retained endpoint names was dropped"
        );
        assert!(
            state.endpoint_is_bound(shared),
            "a retained endpoint is not counted as bound"
        );
    }

    /// A refused signer that advertises a new endpoint replaces the retained one. The address of
    /// the displaced endpoint was handed to the book and the pool, and it goes unless a hint or
    /// another refused signer still names it.
    #[test]
    fn a_replaced_refused_endpoint_leaves_the_book_unless_another_signer_names_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let (first, second, shared) = (
            iroh::EndpointAddr::new(endpoint_id(1)),
            iroh::EndpointAddr::new(endpoint_id(2)),
            iroh::EndpointAddr::new(endpoint_id(3)),
        );
        for address in [&first, &second, &shared] {
            state.unicast_pool.note_addr(address);
        }
        state.retain_refused_endpoint(test_key("rival"), first.clone());
        state.retain_refused_endpoint(test_key("other"), shared.clone());
        state.retain_refused_endpoint(test_key("rival"), shared.clone());

        assert!(
            !state.unicast_pool.remembers_address(&first),
            "the displaced endpoint stayed in the book"
        );
        state.retain_refused_endpoint(test_key("rival"), second.clone());
        assert!(
            state.unicast_pool.remembers_address(&shared),
            "the displaced endpoint left the book while another signer retains it"
        );
        assert!(
            state.unicast_pool.remembers_address(&second),
            "the new retained endpoint is not in the book"
        );
    }

    /// A peer that restarts comes back with a new endpoint id, so what the rounds with an endpoint said must go with
    /// the endpoint, or a node with much churn keeps an entry of each peer for its whole life.
    #[test]
    fn a_released_endpoint_leaves_nothing_of_its_rounds() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let mut state = fresh_state();
                for number in 0_u16..1000 {
                    let mut seed = [7_u8; 32];
                    seed[..2].copy_from_slice(&number.to_le_bytes());
                    let endpoint = iroh::SecretKey::from_bytes(&seed).public();
                    state.webrtc_admission.note_round_failed(endpoint);
                    state.forget_endpoint_state(endpoint);
                }
                assert_eq!(
                    state.webrtc_admission.remembered_rounds(),
                    0,
                    "1000 endpoints failed one round each and were released"
                );
            },
        );
    }

    /// A round that runs when its endpoint is released notes its end after the release. The sweep drops what it left. A
    /// member and the rendezvous keep theirs: it is their place in the order of the offers.
    #[test]
    fn a_sweep_keeps_the_ended_rounds_of_the_members_only() {
        use crate::embed::SilentSink;
        use crate::lifecycle::heartbeat;

        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut state = fresh_state();
            let [member, released, rendezvous] = [2, 3, 4].map(endpoint_id);
            state.names.insert(test_key("alice"), nick("alice"));
            state.peers.insert(test_key("alice"));
            state.bind_peer_endpoint(
                test_key("alice"),
                nick("alice"),
                iroh::EndpointAddr::new(member),
            );
            state.rendezvous_id = Some(rendezvous);
            state.forget_endpoint_state(released);
            for endpoint in [member, released, rendezvous] {
                state.webrtc_admission.note_round_failed(endpoint);
            }

            heartbeat::tick_sweep(&mut state, &SilentSink);

            let kept = |endpoint| state.webrtc_admission.last_round_end(&endpoint).is_some();
            assert_eq!(
                [member, released, rendezvous].map(kept),
                [true, false, true],
                "an entry for the member, the released endpoint and the rendezvous"
            );
        });
    }

    // After a failover the rendezvous keeps its id, but a refusal from the old
    // holder says nothing about the new one: the wait starts over.
    #[test]
    fn a_new_rendezvous_verdict_starts_the_refusal_wait_over() {
        use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};

        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let rendezvous = endpoint_id(7);
        state.rendezvous_id = Some(rendezvous);
        let hub = WebRtcHandle::new(WebRtcTransport::new(endpoint_id(0)));
        state.webrtc_admission.note_refused(rendezvous);
        assert!(
            state
                .webrtc_admission
                .try_admit_offer(rendezvous, &hub)
                .is_err(),
            "the refusal makes us wait"
        );

        state.forget_rendezvous_verdict();

        assert!(
            state
                .webrtc_admission
                .try_admit_offer(rendezvous, &hub)
                .is_ok(),
            "a new verdict ends the wait"
        );
    }

    // A departed peer read as riding WebRTC was nudged on every alive tick.
    #[test]
    fn forgetting_a_peer_endpoint_drops_its_path_watch() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let bob = endpoint_id(1);
        state.bind_peer_endpoint(test_key("bob"), nick("bob"), iroh::EndpointAddr::new(bob));
        state.path_watches.assume_watch(bob);
        state.path_watches.assume_kind(bob, PathKind::WebRtc);
        state.forget_peer_endpoint("bob");
        assert!(
            !state.path_watches.is_watched(bob),
            "forgetting a peer endpoint drops its path watchers"
        );
        assert!(
            state.path_watches.kind(bob).is_none(),
            "forgetting a peer endpoint drops its path kinds"
        );
    }

    // `arms_reclaim` fires on any peer loss while the mesh is beaconless, and
    // the two probe rounds are ~5 s apart: clearing the verdict there lets
    // ordinary churn starve the two-verdict rule until nobody claims.
    #[test]
    fn only_a_rendezvous_change_drops_a_free_verdict() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.claim_readings.read_free = true;

        state.arm_reclaim(Instant::now());
        assert!(
            state.claim_readings.read_free,
            "the free-read verdict holds before the rendezvous changes"
        );
        assert!(
            state.reclaim_until.is_some(),
            "the reclaim window is open after the rendezvous changes"
        );

        state.forget_rendezvous_verdict();
        assert!(
            !state.claim_readings.read_free,
            "the rendezvous change drops the free-read verdict"
        );
    }

    // The probe wait ends at the three events that reopen the rendezvous: the reclaim window
    // opens, the arbitration is forgotten, and the rendezvous gets a new address. The address of
    // any other peer does not end it.
    #[test]
    fn the_events_that_reopen_the_rendezvous_end_the_probe_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let rendezvous = endpoint_id(9);
        let stranger = endpoint_id(8);
        let relay: iroh::RelayUrl = "https://relay.example".parse().expect("a relay url");

        let mut state = fresh_state();
        state.rendezvous_id = Some(rendezvous);
        state
            .probe_backoff
            .note_verdict(true, now, Spread::new(0.0));
        assert!(!state.probe_backoff.due(now), "the wait is on");

        state.arm_reclaim(now);
        assert!(state.probe_backoff.due(now), "the reclaim window");

        state
            .probe_backoff
            .note_verdict(true, now, Spread::new(0.0));
        state.forget_rendezvous_verdict();
        assert!(state.probe_backoff.due(now), "the arbitration is forgotten");

        state
            .probe_backoff
            .note_verdict(true, now, Spread::new(0.0));
        state.note_peer_endpoint(nick("stranger"), iroh::EndpointAddr::new(stranger));
        state.note_peer_endpoint(
            nick("stranger"),
            iroh::EndpointAddr::new(stranger).with_relay_url(relay.clone()),
        );
        assert!(
            !state.probe_backoff.due(now),
            "a new address of another peer"
        );

        state.note_peer_endpoint(nick("host"), iroh::EndpointAddr::new(rendezvous));
        state.note_peer_endpoint(
            nick("host"),
            iroh::EndpointAddr::new(rendezvous).with_relay_url(relay),
        );
        assert!(
            state.probe_backoff.due(now),
            "a new address of the rendezvous"
        );
    }

    // Under a long flap storm against a steady peer set, every collection *we*
    // own stays flat — so the soak's monotonic 4.6 GB resident-memory climb is provably
    // below our layer (the iroh transport), not in daemon state. This replays
    // the per-flap state mutations the `NeighborUp`/`NeighborDown` arms +
    // `handle_peer_info` make, for many flaps over simulated hours.
    #[test]
    fn app_state_stays_bounded_under_flap_churn() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let start = Instant::now();
        // A small, *steady* roster (the soak's shape: ~10 members, ~7.4k flaps),
        // not a sybil endpoint stream — endpoints are real curve points.
        let peers: Vec<EndpointId> = (0..8u8).map(endpoint_id).collect();

        for index in 0..10_000u32 {
            let now = start + Duration::from_millis(u64::from(index) * 100);
            let peer = peers[index as usize % peers.len()];
            // NeighborUp → PeerInfo reflood gate + (via handle_peer_info) link.
            if state.neighbor_up_refloods_peerinfo(now) {
                state.peerinfo_flood = Some(PeerInfoFlood::at(now));
            }
            if !state.relink_on_cooldown(peer, now) {
                state.note_relink(peer, now);
                state.linked_endpoints.insert(peer);
                state.known_endpoints.insert(peer);
            }
            // NeighborDown drops the transport link (kept in known_endpoints).
            state.linked_endpoints.remove(&peer);
        }

        // None of our collections grew with the 10k flaps: each is bounded by
        // the roster size or its hard cap, never by the flap count.
        assert!(
            state.relink.len() <= peers.len(),
            "relink flat: {}",
            state.relink.len()
        );
        assert!(
            state.linked_endpoints.len() <= peers.len(),
            "linked_endpoints flat"
        );
        assert!(
            state.known_endpoints.len() <= KNOWN_ENDPOINTS_CAP.min(peers.len()),
            "known_endpoints bounded"
        );
    }

    #[test]
    fn relink_cooldown_is_per_peer_and_bounded() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let start = Instant::now();
        let flapping = endpoint_id(7);
        let other = endpoint_id(8);

        // One peer's cooldown never gates a different peer.
        state.note_relink(flapping, start);
        assert!(
            state.relink_on_cooldown(flapping, start),
            "a flapping peer is on cooldown at the start"
        );
        assert!(
            !state.relink_on_cooldown(other, start),
            "another peer is not on cooldown"
        );

        // Many distinct peers re-linked across more than a full window:
        // expired entries are pruned, so the map never accumulates them all.
        for seed in 0..50u8 {
            let when = start + Duration::from_secs(u64::from(seed));
            state.note_relink(endpoint_id(seed), when);
        }
        assert!(
            state.relink.len()
                <= usize::try_from(RELINK_COOLDOWN.as_secs())
                    .expect("a cooldown in whole seconds fits a usize")
                    + 1,
            "expired cooldown entries are pruned (map stays bounded)"
        );
    }

    const STARVE: Duration = Duration::from_secs(10);

    // The watchdog must only ever fire for a node that (a) was part of a
    // mesh and (b) knows a real peer to re-dial — a lone creator is alone
    // by construction, not starved.
    #[test]
    fn starvation_due_requires_announce_known_peers_and_silence() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let past_threshold = Instant::now() + STARVE + Duration::from_secs(1);
        assert!(
            !state.starvation_due(past_threshold, STARVE),
            "never announced => never starved"
        );
        state.standing.insert(Standing::Announced);
        assert!(
            !state.starvation_due(past_threshold, STARVE),
            "no known peers => alone, not starved"
        );
        state.known_endpoints.insert(endpoint_id(1));
        assert!(
            state.starvation_due(past_threshold, STARVE),
            "starvation is due after the threshold with known peers and silence"
        );
        // Fresh inbound disarms it until the threshold passes again.
        state.note_inbound(past_threshold);
        assert!(
            !state.starvation_due(past_threshold, STARVE),
            "starvation is not due before the threshold"
        );
        assert!(
            state.starvation_due(past_threshold + STARVE + Duration::from_secs(1), STARVE),
            "starvation is due again past the threshold plus the window"
        );
    }

    #[test]
    fn starvation_recovery_backs_off_then_resets_on_inbound() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.standing.insert(Standing::Announced);
        state.known_endpoints.insert(endpoint_id(1));
        let first = Instant::now() + STARVE + Duration::from_secs(1);
        assert!(
            state.starvation_due(first, STARVE),
            "starvation is due at the first silence"
        );
        state.note_recovery(first);
        // One trip: the next attempt waits 2x the threshold, not 1x.
        assert!(
            !state.starvation_due(first + STARVE + Duration::from_secs(1), STARVE),
            "starvation is not due again inside the backoff"
        );
        let second = first + (STARVE * 2) + Duration::from_secs(1);
        assert!(
            state.starvation_due(second, STARVE),
            "the second starvation is due at its time"
        );
        state.note_recovery(second);
        // Two trips: 4x.
        assert!(
            !state.starvation_due(second + (STARVE * 2) + Duration::from_secs(1), STARVE),
            "the backoff doubles after the second trip"
        );
        assert!(
            state.starvation_due(second + (STARVE * 4) + Duration::from_secs(1), STARVE),
            "the backoff quadruples after the second trip"
        );
        // Any inbound resets the backoff to the base threshold.
        let healed = second + (STARVE * 4) + Duration::from_secs(2);
        state.note_inbound(healed);
        assert_eq!(
            state.recovery_trips, 0,
            "an inbound message resets the recovery trips"
        );
        assert!(
            !state.starvation_due(healed + STARVE, STARVE),
            "no starvation is due right after healing"
        );
        assert!(
            state.starvation_due(healed + STARVE + Duration::from_secs(1), STARVE),
            "starvation is due again a threshold after healing"
        );
    }

    #[test]
    fn starvation_backoff_caps_at_eight_threshold() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.standing.insert(Standing::Announced);
        state.known_endpoints.insert(endpoint_id(1));
        let mut last_recovery = Instant::now() + STARVE + Duration::from_secs(1);
        // Trip well past the cap (`recovery_trips.min(3)` => 8x ceiling).
        for _ in 0..6 {
            state.note_recovery(last_recovery);
            last_recovery += STARVE * 8 + Duration::from_secs(1);
        }
        state.note_recovery(last_recovery);
        assert!(
            !state.starvation_due(last_recovery + STARVE * 8, STARVE),
            "inside the capped backoff window"
        );
        assert!(
            state.starvation_due(last_recovery + STARVE * 8 + Duration::from_secs(1), STARVE),
            "the backoff never grows past 8x the threshold"
        );
    }

    // `meshed` restoration on inbound is gated on the `degraded` fault
    // flag: a fresh joiner's pre-mesh inbound (relayed backlog) must not
    // flip `meshed` early — that stays the first real-peer NeighborUp's
    // job — while a degraded node heals on the first proof of traffic.
    #[test]
    fn note_inbound_restores_meshed_only_when_degraded() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let now = Instant::now();
        assert!(
            !state.note_inbound(now),
            "pre-mesh inbound never flips meshed"
        );
        assert!(
            !state.overlay.is_meshed(),
            "meshed stays off while nothing is degraded"
        );
        state.overlay = Overlay::Meshed;
        assert!(!state.note_inbound(now), "healthy meshed: no edge");
        assert!(
            state.overlay.is_meshed(),
            "a degraded node is meshed again by an inbound message"
        );
        state.note_degraded();
        assert!(
            !state.overlay.is_meshed(),
            "the degraded state drops meshed again"
        );
        assert!(
            state.note_inbound(now),
            "degraded node heals on first inbound (caller flushes)"
        );
        assert!(
            state.overlay.is_meshed(),
            "an inbound message restores meshed"
        );
        assert!(
            !state.overlay.is_degraded(),
            "an inbound message clears degraded"
        );
    }

    /// A hard resume edge on a joiner that never meshed must not make it degraded: its first relayed inbound
    /// frame would then read as the heal of a mesh it was never in, set `meshed`, and flush the buffered
    /// outbound content into an overlay that cannot carry it yet.
    #[test]
    fn a_resume_edge_does_not_degrade_a_node_that_never_meshed() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let now = Instant::now();

        state.note_degraded();

        assert!(
            !state.note_inbound(now),
            "the first inbound frame of a node that never meshed is not the heal of a degraded mesh"
        );
        assert!(
            !state.overlay.is_meshed(),
            "a node that never meshed stays unmeshed until its first real-peer link"
        );
    }

    /// The second probe of a round is due at the middle of the window, and only once.
    #[test]
    fn the_second_probe_is_due_at_the_middle_of_the_window_and_only_once() {
        let _guard = ::habilis_network_test_tracing::init();
        let t1 = TokioInstant::now();
        let first = Message::new_ping(&MeshId::from("test"), &nick("alice"));
        let mut round = PingRound::new(&first, t1, t1 + Duration::from_secs(10), None);

        assert_eq!(
            round.second_probe_at(),
            Some(t1 + Duration::from_secs(5)),
            "the second probe is due at the middle of the window"
        );
        let second = Message::new_ping(&MeshId::from("test"), &nick("alice"));
        round.probes.insert(second.id, t1 + Duration::from_secs(5));
        assert_eq!(
            round.second_probe_at(),
            None,
            "the second probe is sent only once"
        );
    }

    /// A pong reads its RTT from the probe it names, so a peer that answers only the second
    /// probe gets a true RTT.
    #[test]
    fn a_pong_reads_its_rtt_from_the_probe_it_names() {
        let _guard = ::habilis_network_test_tracing::init();
        let t1 = TokioInstant::now();
        let mesh = MeshId::from("test");
        let first = Message::new_ping(&mesh, &nick("alice"));
        let second = Message::new_ping(&mesh, &nick("alice"));
        let mut round = PingRound::new(&first, t1, t1 + Duration::from_secs(10), None);
        round
            .probes
            .insert(second.id.clone(), t1 + Duration::from_secs(5));

        let at = t1 + Duration::from_secs(5) + Duration::from_millis(30);
        assert!(
            round.record_pong(test_key("bob"), nick("bob"), &second.id, at),
            "a pong from bob is recorded against the probe it names"
        );
        assert!(
            round.record_pong(
                test_key("carol"),
                nick("carol"),
                &first.id,
                t1 + Duration::from_millis(40)
            ),
            "a pong from carol is recorded against the first probe"
        );

        assert_eq!(
            round.pongs[&test_key("bob")].rtt,
            Duration::from_millis(30),
            "bob's round trip reads 30 ms from its probe"
        );
        assert_eq!(
            round.pongs[&test_key("carol")].rtt,
            Duration::from_millis(40),
            "carol's round trip reads 40 ms from its probe"
        );
    }

    /// The first pong of a peer is the one kept: the answer to the second probe does not replace
    /// it.
    #[test]
    fn the_first_pong_of_a_peer_is_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let t1 = TokioInstant::now();
        let mesh = MeshId::from("test");
        let first = Message::new_ping(&mesh, &nick("alice"));
        let second = Message::new_ping(&mesh, &nick("alice"));
        let mut round = PingRound::new(&first, t1, t1 + Duration::from_secs(10), None);
        round
            .probes
            .insert(second.id.clone(), t1 + Duration::from_secs(5));

        round.record_pong(
            test_key("bob"),
            nick("bob"),
            &first.id,
            t1 + Duration::from_millis(10),
        );
        round.record_pong(
            test_key("bob"),
            nick("bob"),
            &second.id,
            t1 + Duration::from_secs(5) + Duration::from_millis(20),
        );

        assert_eq!(
            round.pongs[&test_key("bob")].rtt,
            Duration::from_millis(10),
            "the first pong from bob is kept against a later one"
        );
    }

    /// A pong that names no probe of the round, such as the answer to a round that is over, is
    /// dropped.
    #[test]
    fn a_pong_that_names_no_probe_of_the_round_is_dropped() {
        let _guard = ::habilis_network_test_tracing::init();
        let t1 = TokioInstant::now();
        let first = Message::new_ping(&MeshId::from("test"), &nick("alice"));
        let mut round = PingRound::new(&first, t1, t1 + Duration::from_secs(10), None);

        assert!(
            !round.record_pong(
                test_key("bob"),
                nick("bob"),
                &MessageId::random(),
                t1 + Duration::from_millis(5)
            ),
            "a pong naming an unknown probe is not recorded"
        );
        assert!(
            round.pongs.is_empty(),
            "no pong is recorded for an unknown probe"
        );
    }

    /// No frame repairs a member that missed a `PeerInfo`; only the flood of its sender does. A
    /// meshed node floods its own again once the refresh period has passed since its last flood:
    /// at least 5 min, and 5 s for each live member, spread by a factor drawn with each flood.
    #[test]
    fn the_peerinfo_refresh_is_due_after_the_period_of_the_roster_and_not_before() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        state.overlay = Overlay::Meshed;
        let flooded = Instant::now();
        let after = |wait: Duration| flooded + wait;
        assert!(
            !state.peerinfo_refresh_due(after(Duration::from_hours(9))),
            "a refresh was due before the first flood"
        );

        // The spread is fixed, so that the period is the same in every run.
        let flood = PeerInfoFlood {
            at: flooded,
            spread: 1.0,
        };
        state.peerinfo_flood = Some(flood);
        let least = tuning::PEERINFO_REFRESH_MIN;
        assert!(
            !state.peerinfo_refresh_due(after(least.saturating_sub(Duration::from_secs(1)))),
            "a refresh was due before the period"
        );
        assert!(
            state.peerinfo_refresh_due(after(least)),
            "no refresh was due at the period"
        );

        state.peerinfo_flood = Some(PeerInfoFlood {
            spread: 1.25,
            ..flood
        });
        assert!(
            !state.peerinfo_refresh_due(after(least)),
            "the spread of 1.25 did not delay the refresh"
        );
        assert!(
            state.peerinfo_refresh_due(after(least.mul_f64(1.25))),
            "no refresh was due at the spread period"
        );

        state.peerinfo_flood = Some(PeerInfoFlood {
            spread: 1.0,
            ..flood
        });
        for index in 0..100 {
            state.peers.insert(test_key(&format!("member-{index}")));
        }
        let grown = tuning::PEERINFO_REFRESH_PER_PEER * 101;
        assert!(
            !state.peerinfo_refresh_due(after(least)),
            "a roster of 101 members refreshed at the least period"
        );
        assert!(
            state.peerinfo_refresh_due(after(grown)),
            "no refresh was due at the period of 101 members"
        );

        state.overlay = Overlay::NeverMeshed;
        assert!(
            !state.peerinfo_refresh_due(after(grown)),
            "a node that is not meshed refreshed"
        );
    }

    /// The starvation clock follows the link transitions, not only the count points. A node that
    /// held G - 1 peers for almost `STARVED` reaches G, and then loses a link before the next
    /// count: the new shortfall has lasted seconds, so the clock starts again. A node that stays
    /// below G keeps its first timestamp.
    #[test]
    fn a_link_that_reaches_g_and_a_link_that_goes_before_the_next_count_restart_the_starvation_clock()
     {
        let _guard = ::habilis_network_test_tracing::init();
        let long_ago = Instant::now()
            .checked_sub(Duration::from_secs(290))
            .expect("the host has been up for 5 minutes");
        let mut state = fresh_state();
        for seed in [11, 12, 13] {
            state.link(endpoint_id(seed));
        }
        state.note_link_count(4, long_ago);
        assert_eq!(
            state.below_target_since,
            Some(long_ago),
            "3 of 4 peers: the clock runs from the count"
        );
        state.link(endpoint_id(14));
        assert_eq!(
            state.below_target_since, None,
            "a link that reaches G stops the clock at once"
        );

        state.unlink(endpoint_id(14));

        let restarted = state
            .below_target_since
            .expect("below G again: the clock runs");
        assert!(
            restarted > long_ago,
            "the new shortfall kept the timestamp of the old one"
        );
        state.unlink(endpoint_id(13));
        assert_eq!(
            state.below_target_since,
            Some(restarted),
            "a node that stays below G keeps its first timestamp"
        );
    }

    /// A receiver that holds the `joined` proof of a session that `member` signed for the nickname `proved`, and
    /// has that session in its roster under the nickname `shown`. `claimant_enters` false keeps the proof pending.
    fn receiver_with_a_proved_peer(
        member: &protocol::identity::Identity,
        proved: &str,
        shown: &str,
        claimant_enters: bool,
    ) -> (EventLoopState, AuthorKey) {
        let mut receiver = fresh_state();
        let mesh = MeshId::from("💬test");
        let session = protocol::identity::Identity::generate();
        let key = session.author_key();
        let proof = member.prove(&key, proved, mesh.as_ref(), JsUint::from(1));
        let joined = Message::new_joined_with_proof(&mesh, &nick(proved), &proof).sign(&session);
        receiver.note_joined_proof(&joined, &mesh, &nick("reader"), claimant_enters);
        receiver.peers.insert(key);
        receiver.names.insert(key, nick(shown));
        receiver.exposure.surface(key);
        (receiver, key)
    }

    /// The roster shows the member key that a held proof of the session names, for the nickname that
    /// the proof names.
    #[test]
    fn the_roster_shows_the_member_key_that_a_held_proof_names() {
        let _guard = ::habilis_network_test_tracing::init();
        let member = protocol::identity::Identity::generate();
        let (receiver, _) = receiver_with_a_proved_peer(&member, "alice", "alice", true);

        let snapshot = receiver.roster_snapshot();

        let row = snapshot.peers.first().expect("the peer is in the roster");
        assert_eq!(
            row.member,
            Some(member.author_key()),
            "the member key of a verified proof"
        );
    }

    /// A pending proof (valid, and its sender is not live) is never shown for a row, a peer with no proof
    /// shows null, and a session that proved one nickname and speaks as another shows null for it.
    #[test]
    fn the_roster_shows_no_member_key_for_a_pending_proof_no_proof_or_another_nickname() {
        let _guard = ::habilis_network_test_tracing::init();
        let member = protocol::identity::Identity::generate();

        let (pending, _) = receiver_with_a_proved_peer(&member, "alice", "alice", false);
        let (renamed, _) = receiver_with_a_proved_peer(&member, "alice", "mallory", true);
        let mut bare = fresh_state();
        bare.peer_for_test("swift-cedar");
        bare.surfaced_for_test("swift-cedar");

        assert_eq!(
            pending
                .roster_snapshot()
                .peers
                .first()
                .map(|row| row.member),
            Some(None),
            "a pending proof is not shown for a live row"
        );
        assert_eq!(
            renamed
                .roster_snapshot()
                .peers
                .first()
                .map(|row| row.member),
            Some(None),
            "a session that proved alice shows null as mallory"
        );
        assert_eq!(
            bare.roster_snapshot().peers.first().map(|row| row.member),
            Some(None),
            "a peer with no proof shows null"
        );
    }

    /// A quiet peer keeps the member key of its held proof, and the snapshot names our own member key.
    #[test]
    fn a_quiet_row_keeps_its_member_key_and_the_snapshot_names_our_own() {
        let _guard = ::habilis_network_test_tracing::init();
        let member = protocol::identity::Identity::generate();
        let (mut receiver, key) = receiver_with_a_proved_peer(&member, "alice", "alice", true);
        receiver.peers.remove(&key);
        receiver.quiet.insert(key);

        let snapshot = receiver.roster_snapshot();

        let row = snapshot
            .peers
            .first()
            .expect("the quiet peer is in the roster");
        assert!(row.quiet, "the premise: the row is quiet");
        assert_eq!(
            row.member,
            Some(member.author_key()),
            "a quiet row keeps it"
        );
        assert_eq!(
            snapshot.own_member,
            receiver
                .member_identity
                .as_ref()
                .map(|own| own.author_key()),
            "the snapshot names our own member key"
        );
        assert!(
            snapshot.own_member.is_some(),
            "a test state has a member key"
        );
    }

    /// The JSON of a row has the key `member`: the 64 hex digits, or null.
    #[test]
    fn the_json_of_a_roster_row_has_a_member_field() {
        let _guard = ::habilis_network_test_tracing::init();
        let member = protocol::identity::Identity::generate();
        let (receiver, _) = receiver_with_a_proved_peer(&member, "alice", "alice", true);

        let json = serde_json::to_value(receiver.roster_snapshot()).expect("a snapshot serializes");

        assert_eq!(
            json["peers"][0]["member"],
            serde_json::Value::String(member.author_key().to_string()),
            "the member key as hex"
        );
    }

    /// Nothing names a released endpoint any more, so no step that was planned for it is left: no re-graft, no
    /// wanted session, and no route that it was dialed over.
    #[test]
    fn a_released_endpoint_has_no_planned_step_left() {
        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let peer = endpoint_id(7);
        let mut state = fresh_state();
        state.note_path_known(peer);
        state.path_watches.assume_kind(peer, PathKind::Ip);
        state.on_link_loss(peer, now, Spread::new(0.0));
        assert!(state.regraft_planned(peer), "a lost link plans a re-graft");
        state.want_lane_session(peer, now);
        let route = iroh::TransportAddr::Ip(([192, 0, 2, 1], 7).into());
        state.route_dialed.insert(peer, route);

        state.forget_endpoint_state(peer);

        let left = (
            state.regraft_planned(peer),
            state.lane_session_wanted(peer, now),
            state.route_dialed.contains_key(&peer),
        );
        assert_eq!(
            left,
            (false, false, false),
            "(planned re-graft, wanted session, dialed route) of a released endpoint"
        );
    }

    /// A confirmed departure (`Left` / `Replaced`) clears reconnect state immediately even while the
    /// gossip link is still draining, so `NeighborDown` 500ms later cannot regraft or relay-race
    /// back to the dead endpoint. A quiet silence prune (`release_unbound_endpoint`) keeps
    /// `known_endpoints` intact for partition recovery, for as long as the peer is quiet: the sweep
    /// drops the endpoint once the key lapses after the quiet TTL (habilis-network#69).
    #[test]
    fn a_confirmed_departure_clears_reconnect_state_while_linked_and_a_quiet_prune_keeps_known_endpoints()
     {
        use iroh::{EndpointAddr, TransportAddr};
        use std::net::SocketAddr;

        let _guard = ::habilis_network_test_tracing::init();
        let now = Instant::now();
        let peer = endpoint_id(7);
        let socket: SocketAddr = "127.0.0.1:4242".parse().expect("valid address");
        let address = EndpointAddr::from_parts(peer, [TransportAddr::Ip(socket)]);
        let mut state = two_link_node();
        state.known_endpoints.insert(peer);
        state.linked_endpoints.insert(peer);
        state.direct.insert(peer, DirectState::Direct);
        lookup::add_peer_addr(&state.address_book, address);

        state.release_unbound_endpoint(peer);
        assert!(
            state.known_endpoints.contains(&peer),
            "a quiet prune of a linked peer keeps known_endpoints for partition recovery"
        );
        assert!(
            state.direct.contains_key(&peer),
            "a quiet prune of a linked peer keeps direct state for regraft on link loss"
        );

        state.clear_departed_reconnect_state(peer);
        assert!(
            !state.known_endpoints.contains(&peer),
            "a confirmed departure drops the endpoint from known_endpoints"
        );
        assert!(
            !state.direct.contains_key(&peer),
            "a confirmed departure drops direct state"
        );
        assert!(
            state.address_book.info_of(peer).is_none(),
            "a confirmed departure removes the address book entry"
        );

        state.unlink(peer);
        assert!(
            !planned(&mut state, peer, now, Spread::new(0.0)),
            "NeighborDown after confirmed departure must not plan a regraft"
        );
        assert!(
            state.on_link_loss(peer, now, Spread::new(0.0)).is_none(),
            "NeighborDown after confirmed departure must not start a relay race"
        );
    }

    #[tokio::test]
    async fn is_unrescuable_relay_only_checks_policy_direct_state_and_live_paths() {
        let mut state = two_link_node();
        let peer_key = test_key("bob");
        let peer_eid = endpoint_id(9);
        state.names.insert(peer_key, nick("bob"));
        state.peers.insert(peer_key);
        state.place_endpoint(peer_key, &nick("bob"), iroh::EndpointAddr::new(peer_eid));
        state.relay_transport = PayloadPath::DirectOnly;
        state.direct.insert(peer_eid, DirectState::RelayOnly);

        assert!(
            state.is_unrescuable_relay_only(&peer_key).await,
            "a RelayOnly peer on a lookup-only mesh with no warm connection, route, or active WebRTC is unrescuable"
        );

        state.unicast_arrival = Some(peer_eid);
        assert!(
            !state.is_unrescuable_relay_only(&peer_key).await,
            "a live unicast arrival means a direct path is active"
        );
        state.unicast_arrival = None;

        state.direct.insert(peer_eid, DirectState::Direct);
        assert!(
            !state.is_unrescuable_relay_only(&peer_key).await,
            "a Direct peer is not unrescuable relay-only"
        );
        state.direct.insert(peer_eid, DirectState::RelayOnly);

        state.relay_transport = PayloadPath::RelayAllowed;
        assert!(
            !state.is_unrescuable_relay_only(&peer_key).await,
            "when relay payload is allowed, a RelayOnly peer is deliverable"
        );
    }
}

#[cfg(test)]
mod wire_vectors;
