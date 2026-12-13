//! A member that misses a slice of an author pulls it from a neighbour on the digest round, without a new
//! write from the author.
//!
//! Alice writes her whole log as one slice. Carol drops Alice's State and Meta frames after the dedup gate,
//! so the frame is seen and lost, as on a real network. The hook goes off and Alice writes nothing more. The
//! digest round of the tick then pulls the slice to Carol within the bound.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use habilis_network::protocol::messages::Authored;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::ops::{StateMergeParams, broadcast_state_merge};
use habilis_network::protocol::{
    AuthorKey, Channel, LookupOpts, Mesh, MeshConfig, MeshName, MessageKind, Nickname, Password,
    PresenceSubtype, Seed,
};
use habilis_network::runtime::{
    Node, SetupKind, SetupParams, SignalHandling, derive_topic_mesh_with, setup_mesh,
};
use tokio::sync::{Notify, oneshot};

use tokio::time::{self, Instant};

/// The keys of Alice's log. One slice carries the whole log, so it must fit one frame.
const WRITES: usize = 80;

/// The bound of the repair: the backfill tick (10 s), the settle delay (1 s) with its jitter (0.5 s), and a margin
/// of 5 s. The sum is 16.5 s.
const REPAIR_BOUND: Duration = Duration::from_millis(16_500);

enum Request {
    Write(serde_json::Value, oneshot::Sender<()>),
    Read(oneshot::Sender<serde_json::Value>),
    Key(oneshot::Sender<AuthorKey>),
    DropFrom(Option<AuthorKey>, oneshot::Sender<()>),
    DropLeft(Option<AuthorKey>, oneshot::Sender<()>),
    WriteMeta(serde_json::Value, oneshot::Sender<()>),
    ReadMeta(oneshot::Sender<serde_json::Value>),
}

/// Presence alone forms the mesh; members write and read the state document, and drop frames on request.
struct Store;

#[habilis_network::async_trait]
impl NodeApp for Store {
    fn classify(&self, _message: &Authored) -> AppClass {
        AppClass::BEAT.union(AppClass::VALID)
    }

    async fn on_app_frame(
        &mut self,
        _frame: InboundApp<'_>,
        _state: &mut EventLoopState,
        _ctx: &HandlerCtx<'_>,
    ) -> bool {
        false
    }
}

#[habilis_network::async_trait]
impl NodeDriver for Store {
    type Session = Request;
    type Http = ();
    type Ipc = serde_json::Value;

    async fn handle_session(
        &mut self,
        request: Self::Session,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) -> bool {
        match request {
            Request::Write(merge, done) => {
                broadcast_state_merge(
                    state,
                    StateMergeParams::new(context.into(), Channel::State, merge).surface(false),
                )
                .await
                .expect("a small merge is accepted");
                let _ = done.send(());
                true
            }
            Request::Read(response) => {
                let _ = response.send(state.view(Channel::State));
                false
            }
            Request::Key(response) => {
                let _ = response.send(state.identity().author_key());
                false
            }
            Request::DropFrom(author, done) => {
                state.drop_slices_from(author);
                let _ = done.send(());
                false
            }
            Request::DropLeft(author, done) => {
                state.drop_left_from(author);
                let _ = done.send(());
                false
            }
            Request::WriteMeta(merge, done) => {
                broadcast_state_merge(
                    state,
                    StateMergeParams::new(context.into(), Channel::Meta, merge).surface(false),
                )
                .await
                .expect("a small merge is accepted");
                let _ = done.send(());
                true
            }
            Request::ReadMeta(response) => {
                let _ = response.send(state.view(Channel::Meta));
                false
            }
        }
    }
}

/// Records every `joined` presence the engine surfaces.
#[derive(Default)]
struct Joined {
    peers: Mutex<Vec<Nickname>>,
    changed: Notify,
}

impl NodeSink for Joined {
    fn emit(&self, event: NodeEvent) {
        if let NodeEvent::Presence { message, .. } = event
            && let MessageKind::Presence {
                subtype: PresenceSubtype::Joined,
            } = message.kind
        {
            self.peers
                .lock()
                .expect("no poison")
                .push(message.author.clone());
            self.changed.notify_waiters();
        }
    }
}

impl Joined {
    async fn wait_for(&self, nick: &Nickname, deadline: Duration) -> bool {
        let seen = || self.peers.lock().expect("no poison").contains(nick);
        let wait = async {
            loop {
                let changed = self.changed.notified();
                if seen() {
                    return;
                }
                changed.await;
            }
        };
        time::timeout(deadline, wait).await.is_ok() || seen()
    }
}

fn nick(name: &str) -> Nickname {
    Nickname::try_new(name).expect("valid nickname")
}

// The sink is shared: the node holds it, and the test reads what the node emitted into it.
async fn spawn(topic: &str, name: &str) -> (Node<Store>, Arc<Joined>) {
    // shared with the node that emits into it, and read by the test
    let sink = Arc::new(Joined::default());
    let mesh =
        derive_topic_mesh_with(topic, LookupOpts::loopback()).expect("derive a loopback mesh");
    let config = setup_mesh(
        SetupKind::Topic {
            mesh,
            topic_string: topic.to_owned(),
        },
        SetupParams::new(nick(name), Arc::clone(&sink)).max_connections(16),
    )
    .await
    .expect("setup_mesh on a loopback mesh must not touch the network");
    (
        Node::spawn(config, Store, None, SignalHandling::Leave),
        sink,
    )
}

async fn write_log(node: &Node<Store>, writes: usize) {
    let merge: serde_json::Map<String, serde_json::Value> = (0..writes)
        .map(|index| (format!("k{index}"), serde_json::json!(index)))
        .collect();
    let (done_tx, done_rx) = oneshot::channel();
    node.send(Request::Write(serde_json::Value::Object(merge), done_tx))
        .await
        .expect("the write reaches the loop");
    done_rx.await.expect("the write is applied");
}

async fn read(node: &Node<Store>) -> serde_json::Value {
    let (tx, rx) = oneshot::channel();
    node.send(Request::Read(tx))
        .await
        .expect("the read reaches the loop");
    rx.await.expect("the loop answers")
}

async fn key_of(node: &Node<Store>) -> AuthorKey {
    let (tx, rx) = oneshot::channel();
    node.send(Request::Key(tx))
        .await
        .expect("the key request reaches the loop");
    rx.await.expect("the loop answers")
}

async fn drop_frames_from(node: &Node<Store>, author: Option<AuthorKey>) {
    let (tx, rx) = oneshot::channel();
    node.send(Request::DropFrom(author, tx))
        .await
        .expect("the drop request reaches the loop");
    rx.await.expect("the loop answers");
}

async fn drop_left_from(node: &Node<Store>, author: Option<AuthorKey>) {
    let (tx, rx) = oneshot::channel();
    node.send(Request::DropLeft(author, tx))
        .await
        .expect("the drop request reaches the loop");
    rx.await.expect("the loop answers");
}

/// The log keys in every author's slice of the state document.
fn key_count(document: &serde_json::Value) -> usize {
    let mut count = 0;
    if let Some(authors) = document.as_object() {
        for slice in authors.values() {
            if let Some(fields) = slice.as_object() {
                count += fields.keys().filter(|key| key.starts_with('k')).count();
            }
        }
    }
    count
}

/// A node holds the log of the keys that it should once it has `want` of them, or the bound runs out.
async fn held_within(node: &Node<Store>, want: usize, bound: Duration) -> usize {
    let started = Instant::now();
    loop {
        let held = key_count(&read(node).await);
        if held >= want || started.elapsed() > bound {
            return held;
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// Carol misses Alice's write, then pulls it from a neighbour on the digest round, within the bound.
#[test]
fn a_member_that_missed_a_write_pulls_it_from_a_neighbor() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let nonce: u64 = rand::random();
        let topic = format!("slice-repair-{nonce}");

        let (alice, _) = spawn(&topic, "alice").await;
        let (bob, bob_saw) = spawn(&topic, "bob").await;
        let (carol, carol_saw) = spawn(&topic, "carol").await;
        assert!(
            bob_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "bob never saw alice join"
        );
        assert!(
            carol_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "carol never saw alice join"
        );

        let alice_key = key_of(&alice).await;
        drop_frames_from(&carol, Some(alice_key)).await;
        write_log(&alice, WRITES).await;
        time::sleep(Duration::from_secs(3)).await;
        drop_frames_from(&carol, None).await;

        let held = held_within(&carol, WRITES, REPAIR_BOUND).await;
        assert!(
            held >= WRITES,
            "carol holds {held} of alice's {WRITES} keys within the repair bound"
        );

        alice.leave().await.expect("alice leaves");
        bob.leave().await.expect("bob leaves");
        carol.leave().await.expect("carol leaves");
    });
}

/// The bound of a farewell: the tombstone of a leaving member reaches a peer within this time.
const FAREWELL_BOUND: Duration = Duration::from_secs(2);

/// The keys of an author that a peer still holds, once they are gone or the bound runs out.
async fn kept_within(node: &Node<Store>, bound: Duration) -> usize {
    let started = Instant::now();
    loop {
        let kept = key_count(&read(node).await);
        if kept == 0 || started.elapsed() > bound {
            return kept;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
}

/// The keys that a peer holds after the wait: a control reads what remains with no farewell to act on.
async fn kept_after(node: &Node<Store>, wait: Duration) -> usize {
    time::sleep(wait).await;
    key_count(&read(node).await)
}

/// Bob misses alice's Left, and her tombstone still drops her slice from his view within the farewell bound.
/// Carol misses both the Left and the tombstone, so she keeps the slice: the control.
#[test]
fn a_member_that_misses_the_left_drops_the_slice_by_the_tombstone() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let nonce: u64 = rand::random();
        let topic = format!("slice-tombstone-{nonce}");

        let (alice, _) = spawn(&topic, "alice").await;
        let (bob, bob_saw) = spawn(&topic, "bob").await;
        let (carol, carol_saw) = spawn(&topic, "carol").await;
        assert!(
            bob_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "bob never saw alice join"
        );
        assert!(
            carol_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "carol never saw alice join"
        );

        let alice_key = key_of(&alice).await;
        drop_left_from(&bob, Some(alice_key)).await;
        write_log(&alice, WRITES).await;
        let bob_held = held_within(&bob, WRITES, REPAIR_BOUND).await;
        assert!(
            bob_held >= WRITES,
            "bob holds {bob_held} of alice's {WRITES} keys before she leaves"
        );
        let carol_held = held_within(&carol, WRITES, REPAIR_BOUND).await;
        assert!(
            carol_held >= WRITES,
            "carol holds {carol_held} of alice's {WRITES} keys before she leaves"
        );
        drop_left_from(&carol, Some(alice_key)).await;
        drop_frames_from(&carol, Some(alice_key)).await;

        alice.leave().await.expect("alice leaves");
        let bob_kept = kept_within(&bob, FAREWELL_BOUND).await;
        assert_eq!(
            bob_kept, 0,
            "bob still holds {bob_kept} of alice's keys {FAREWELL_BOUND:?} after she left"
        );
        let carol_kept = kept_after(&carol, FAREWELL_BOUND).await;
        assert_eq!(
            carol_kept, WRITES,
            "control: carol misses the Left and the tombstone, so she keeps alice's log"
        );

        bob.leave().await.expect("bob leaves");
        carol.leave().await.expect("carol leaves");
    });
}

/// Alice writes a burst of five versions, then leaves. Bob misses her Left, and her tombstone still drops her slice,
/// though the tombstone comes after a burst that spent her write tokens.
#[test]
fn a_tombstone_after_a_write_burst_still_drops_the_slice() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let nonce: u64 = rand::random();
        let topic = format!("slice-burst-{nonce}");

        let (alice, _) = spawn(&topic, "alice").await;
        let (bob, bob_saw) = spawn(&topic, "bob").await;
        assert!(
            bob_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "bob never saw alice join"
        );

        let alice_key = key_of(&alice).await;
        drop_left_from(&bob, Some(alice_key)).await;
        for _ in 0..5 {
            write_log(&alice, 1).await;
        }
        let bob_held = held_within(&bob, 1, REPAIR_BOUND).await;
        assert!(
            bob_held >= 1,
            "bob holds {bob_held} keys of alice before she leaves"
        );

        alice.leave().await.expect("alice leaves");
        let bob_kept = kept_within(&bob, FAREWELL_BOUND).await;
        assert_eq!(
            bob_kept, 0,
            "bob still holds {bob_kept} keys of alice {FAREWELL_BOUND:?} after she left"
        );

        bob.leave().await.expect("bob leaves");
    });
}

/// The bound of a cold join, counted from the moment the joiner sees the writer. The test pins the result inside this
/// bound, not the path that delivers it: `late_joiner_backfill_loopback.rs` pins the backfill, with the digest round off.
const COLD_JOIN_BOUND: Duration = Duration::from_secs(6);

async fn write_meta(node: &Node<Store>, keys: usize) {
    let merge: serde_json::Map<String, serde_json::Value> = (0..keys)
        .map(|index| (format!("m{index}"), serde_json::json!(index)))
        .collect();
    let (done_tx, done_rx) = oneshot::channel();
    node.send(Request::WriteMeta(
        serde_json::Value::Object(merge),
        done_tx,
    ))
    .await
    .expect("the meta write reaches the loop");
    done_rx.await.expect("the meta write is applied");
}

async fn read_meta(node: &Node<Store>) -> serde_json::Value {
    let (tx, rx) = oneshot::channel();
    node.send(Request::ReadMeta(tx))
        .await
        .expect("the meta read reaches the loop");
    rx.await.expect("the loop answers")
}

/// The meta keys that start with `m` in every author's slice of the meta document.
fn meta_key_count(document: &serde_json::Value) -> usize {
    let mut count = 0;
    if let Some(authors) = document.as_object() {
        for slice in authors.values() {
            if let Some(fields) = slice.as_object() {
                count += fields.keys().filter(|key| key.starts_with('m')).count();
            }
        }
    }
    count
}

/// The keys of both documents that a node holds, once it holds `want` of each or the bound runs out.
async fn converged_within(node: &Node<Store>, want: usize, bound: Duration) -> (usize, usize) {
    let started = Instant::now();
    loop {
        let state_keys = key_count(&read(node).await);
        let meta_keys = meta_key_count(&read_meta(node).await);
        if (state_keys >= want && meta_keys >= want) || started.elapsed() > bound {
            return (state_keys, meta_keys);
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// A cold joiner meets a meshed pair after a member wrote both documents, and its state and meta views converge on
/// the writer's slices.
#[test]
fn a_cold_joiner_converges_on_state_and_meta() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let nonce: u64 = rand::random();
        let topic = format!("slice-cold-{nonce}");

        let (alice, _) = spawn(&topic, "alice").await;
        let (bob, bob_saw) = spawn(&topic, "bob").await;
        assert!(
            bob_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "bob never saw alice join"
        );
        write_log(&alice, 20).await;
        write_meta(&alice, 20).await;

        let (carol, carol_saw) = spawn(&topic, "carol").await;
        assert!(
            carol_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "carol never saw alice join"
        );
        let (state_keys, meta_keys) = converged_within(&carol, 20, COLD_JOIN_BOUND).await;
        assert_eq!(
            (state_keys, meta_keys),
            (20, 20),
            "the cold joiner holds {state_keys} state keys and {meta_keys} meta keys of alice's 20 of each"
        );

        alice.leave().await.expect("alice leaves");
        bob.leave().await.expect("bob leaves");
        carol.leave().await.expect("carol leaves");
    });
}

/// A node of a given mesh, with the password of the mesh when it has one. The sink is shared: the node holds it, and
/// the test reads what the node emitted into it.
// shared: the node holds the sink, and the test reads it
async fn spawn_in(
    mesh: &Mesh,
    name: &str,
    password: Option<Password>,
    // shared: the node holds the sink, and the test reads it
) -> (Node<Store>, Arc<Joined>) {
    // shared with the node that emits into it, and read by the test
    let sink = Arc::new(Joined::default());
    let config = setup_mesh(
        SetupKind::Join {
            mesh: mesh.clone(),
            password,
        },
        SetupParams::new(nick(name), Arc::clone(&sink)).max_connections(16),
    )
    .await
    .expect("setup_mesh on a loopback mesh must not touch the network");
    (
        Node::spawn(config, Store, None, SignalHandling::Leave),
        sink,
    )
}

/// The meta keys of the writer that a node holds once it has `want` of them, or when the bound runs out.
async fn meta_within(node: &Node<Store>, want: usize, bound: Duration) -> usize {
    let started = Instant::now();
    loop {
        let held = meta_key_count(&read_meta(node).await);
        if held >= want || started.elapsed() > bound {
            return held;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
}

/// Two nodes of a passworded mesh: the meta write of one is sealed with the key of the mesh, and the other opens it and
/// reads the keys in clear.
#[test]
fn a_sealed_meta_write_is_read_by_a_peer_of_a_passworded_mesh() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
        let mut mesh = Mesh::try_new(
            Seed::new(rand::random()),
            MeshName::try_new("sealed-meta").expect("a name"),
            config,
        )
        .expect("a mesh");
        mesh.set_password(Password::new("correct horse battery".to_owned()));
        let password = || Password::new("correct horse battery".to_owned());

        let (alice, _) = spawn_in(&mesh, "alice", Some(password())).await;
        let (bob, bob_saw) = spawn_in(&mesh, "bob", Some(password())).await;
        assert!(
            bob_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "bob never saw alice join"
        );
        write_meta(&alice, 5).await;
        let held = meta_within(&bob, 5, Duration::from_secs(10)).await;
        assert_eq!(held, 5, "bob reads {held} of alice's 5 sealed meta keys");
        let alice_hex = String::from_utf8_lossy(&key_of(&alice).await.hex()).into_owned();
        let meta = read_meta(&bob).await;
        for index in 0..5 {
            assert_eq!(
                meta[&alice_hex][format!("m{index}")],
                index,
                "bob reads the value that alice wrote for m{index}"
            );
        }

        alice.leave().await.expect("alice leaves");
        bob.leave().await.expect("bob leaves");
    });
}

/// Review round 4, G2: F1's own regression test (`unicast_acceptor.rs`,
/// `f1_a_members_connection_proof_on_a_password_mesh_promotes_it`) hand-builds its mesh's
/// `FrameMacKey` and its connection proof directly, so a reviewer could not tell it apart from a
/// test that would also pass with the bug still in place: a mismatched key on *both* ends of a
/// hand-built proof still verifies against itself. This test takes the real path end to end
/// through `setup_mesh` instead: alice and bob are 2 full nodes of a passworded mesh, and their
/// own `daemon::setup` (the acceptor's check) and `daemon::event_loop` (every dialer's own
/// proof) are the only things that ever touch a `FrameMacKey` here.
///
/// Review round 5, J1: this test proves only that traffic keeps crossing alice and bob's pair 7
/// s in, past the 5 s unproven grace (security assessment E7) — `write_meta`'s
/// `broadcast_state_merge` never names which connection carried a write, so a silent redial, or
/// the gossip plane, could make this pass with no promotion ever happening. The proof that the
/// connection itself was genuinely promoted, not merely that some path kept working, is
/// `unicast_acceptor.rs`'s
/// `j1_a_members_connection_on_a_password_mesh_is_genuinely_promoted_past_the_unproven_grace`,
/// which reaches alice's own connection by hand and shows its `held_cap` reached
/// `MAX_HELD_FRAMES`, not the unproven pool's 1.
#[test]
fn g2_a_members_connection_on_a_password_mesh_survives_past_the_unproven_grace_and_still_carries_traffic()
 {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
        let mut mesh = Mesh::try_new(
            Seed::new(rand::random()),
            MeshName::try_new("promotes-past-grace").expect("a name"),
            config,
        )
        .expect("a mesh");
        mesh.set_password(Password::new("correct horse battery".to_owned()));
        let password = || Password::new("correct horse battery".to_owned());

        let (alice, _) = spawn_in(&mesh, "alice", Some(password())).await;
        let (bob, bob_saw) = spawn_in(&mesh, "bob", Some(password())).await;
        assert!(
            bob_saw
                .wait_for(&nick("alice"), Duration::from_secs(45))
                .await,
            "bob never saw alice join"
        );
        write_meta(&alice, 1).await;
        let held = meta_within(&bob, 1, Duration::from_secs(10)).await;
        assert_eq!(held, 1, "bob reads alice's first sealed meta key");

        // The unproven grace is 5 s (security assessment E7); wait well past it with the
        // connection otherwise idle, then prove it is still open and usable.
        time::sleep(Duration::from_secs(7)).await;

        write_meta(&alice, 2).await;
        let held_after_grace = meta_within(&bob, 2, Duration::from_secs(10)).await;
        assert_eq!(
            held_after_grace, 2,
            "bob reads alice's 2nd sealed meta key over a connection that outlived the 5 s \
             unproven grace: it was never closed as unproven, so it was promoted"
        );

        alice.leave().await.expect("alice leaves");
        bob.leave().await.expect("bob leaves");
    });
}
