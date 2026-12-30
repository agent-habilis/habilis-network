//! A run that a newer run of its member supersedes stays until its app quits. It keeps a state file that names the
//! newer run, so that its app still finds it. A start beside it is refused at once, unless its owner is gone. When
//! the app quits, the run ends and says so in its key lock, so that a new start on its state file waits for it. Its
//! end does not take the graceful shutdown, so these tests pin the line and the file on that path.
//!
//! A run that ends, or that leaves the mesh for a newer run, answers nobody for a time. These tests also pin that its
//! registry record says so before that time starts.

#![cfg(all(unix, feature = "host", feature = "iroh-test-utils"))]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use std::{fs, process};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::net::Bind;
use habilis_network::protocol::messages::{Authored, MessageBody};
use habilis_network::protocol::{AppFrameParams, AppTag, Message, Nickname};
use habilis_network::runtime::{
    Departure, EventLoopConfig, Node, SetupError, SetupKind, SetupParams, daemon_lock_path,
    read_record, setup_mesh,
};
use habilis_network::util::tuning::{self, Tuning};
use habilis_network::{membership, ops};
use habilis_network_iroh_webrtc_transport::{
    IceConfig, WebRtcHandle, WebRtcTransport, answer_with, offer_with,
};
use iroh::{EndpointId, SecretKey};
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{mpsc, oneshot};
use tokio::time;

/// How long the two runs may take to meet. It only bounds a test that hangs.
const MEET_BOUND: Duration = Duration::from_mins(1);
/// The period of the application tick in the test that counts the ticks. The stall detector reads the wall clock in
/// whole seconds, so it takes a shorter period for a suspended process. The other tests of this file get it too.
const TICK: Duration = Duration::from_secs(1);
/// How long the far end of a session may hold it after the run closed its endpoint.
const SESSION_END_BOUND: Duration = Duration::from_secs(5);

/// The count of the ticks of 1 run. The app of the run adds to it, and the test reads it.
type TickCount = Arc<AtomicUsize>;

#[derive(Default)]
struct TestApp {
    /// How many times the engine called the periodic work of the application.
    ticks: TickCount,
    /// The ping round that a caller waits for, as an application keeps it.
    waited: Option<WaitedRound>,
    /// Where the run reports what its registry record says when it tells the app that it shuts down.
    registry: Option<RegistryWatch>,
}

/// The runtime base of a run, and where to report the departure that its record says.
type RegistryWatch = (PathBuf, mpsc::UnboundedSender<Option<Departure>>);

type PingRows = Vec<(Nickname, u64)>;

/// The rows of a ping round, and the caller that waits for them.
type WaitedRound = (
    oneshot::Receiver<PingRows>,
    oneshot::Sender<Option<PingRows>>,
);

/// What a test asks a run to do.
enum Request {
    /// Broadcast one frame on the raw sender of the engine, and answer with the outcome.
    Broadcast(oneshot::Sender<Result<(), String>>),
    /// Start a ping round. The answer is its rows, or `None` when the round ended with no report.
    Ping(oneshot::Sender<Option<PingRows>>),
}

#[habilis_network::async_trait]
impl NodeApp for TestApp {
    fn classify(&self, _message: &Authored) -> AppClass {
        AppClass::NONE
    }

    async fn on_app_frame(
        &mut self,
        _frame: InboundApp<'_>,
        _state: &mut EventLoopState,
        _ctx: &HandlerCtx<'_>,
    ) -> bool {
        true
    }
}

#[habilis_network::async_trait]
impl NodeDriver for TestApp {
    type Session = Request;
    type Http = ();
    type Ipc = ();

    async fn on_tick(&mut self, _state: &mut EventLoopState, _context: &HandlerCtx<'_>) {
        self.ticks.fetch_add(1, Ordering::Relaxed);
    }

    // The first step of a departure in which the loop answers nobody.
    async fn on_shutdown(&mut self, _state: &mut EventLoopState, context: &HandlerCtx<'_>) {
        let Some((base, seen)) = self.registry.as_ref() else {
            return;
        };
        let path = daemon_lock_path(base, context.mesh, context.author);
        let departure = read_record(&path)
            .expect("the lock file reads")
            .expect("a record")
            .departure();
        // The test stopped listening: it has what it waited for.
        let _ = seen.send(departure);
    }

    async fn handle_session(
        &mut self,
        request: Self::Session,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) {
        let reply = match request {
            Request::Broadcast(reply) => reply,
            Request::Ping(caller) => {
                let (rows_tx, rows) = oneshot::channel();
                ops::start_ping_round(state, context, Some(rows_tx))
                    .await
                    .expect("the run is a member");
                self.waited = Some((rows, caller));
                return;
            }
        };
        let params = AppFrameParams::new(
            AppTag::try_new("app_msg").expect("a tag"),
            None,
            None,
            MessageBody::from("raw"),
        );
        let frame = Message::new_app(context.mesh, context.author, params).sign(context.identity);
        let bytes = frame.serialize().expect("serialize");
        let sent = context.sender.broadcast(bytes).await;
        // The test stopped listening: it has what it waited for.
        let _ = reply.send(sent.map_err(|error| error.to_string()));
    }

    fn drain_surfaced(&mut self) {
        let Some((rows, _)) = self.waited.as_mut() else {
            return;
        };
        let told = match rows.try_recv() {
            Err(TryRecvError::Empty) => return,
            Ok(rows) => Some(rows),
            Err(TryRecvError::Closed) => None,
        };
        if let Some((_, caller)) = self.waited.take() {
            // The test stopped listening: it has what it waited for.
            let _ = caller.send(told);
        }
    }
}

/// What a test waits for from a run or from a start.
#[derive(Debug)]
enum Heard {
    Superseded,
    Waits,
}

/// Reports what a run or a start says.
struct Listener(mpsc::UnboundedSender<Heard>);

impl NodeSink for Listener {
    fn emit(&self, event: NodeEvent) {
        let heard = if matches!(event, NodeEvent::Superseded { .. }) {
            Heard::Superseded
        } else if matches!(event, NodeEvent::WaitsForEarlierRun { .. }) {
            Heard::Waits
        } else {
            return;
        };
        // The test stopped listening: it has what it waited for.
        let _ = self.0.send(heard);
    }
}

/// A folder that goes away when the test ends, also when an assert fails.
struct TestFolder(PathBuf);

impl Drop for TestFolder {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

fn private_dir(dir: &Path) {
    // For `Permissions::from_mode`: a setup refuses a folder that the group or the others can write.
    use std::os::unix::fs::PermissionsExt as _;
    fs::create_dir_all(dir).expect("a temp dir");
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("a private temp dir");
}

/// The setup of one run of the member `member` whose state file is `<dir>/member.json`.
async fn setup(
    kind: SetupKind,
    dir: PathBuf,
    heard: mpsc::UnboundedSender<Heard>,
) -> Result<EventLoopConfig, SetupError> {
    let base = dir.join("run");
    private_dir(&base);
    let nickname = Nickname::try_new("member").expect("a nickname");
    let params: SetupParams = SetupParams::new(nickname, Listener(heard))
        .runtime_base(base)
        .state_file(dir.join("member.json"));
    setup_mesh(kind, params).await
}

fn spawn(config: EventLoopConfig) -> Node<TestApp> {
    Node::spawn(config, TestApp::default(), None)
}

/// [`spawn`] with the count of the periodic work that the run does.
fn spawn_counted(config: EventLoopConfig) -> (Node<TestApp>, TickCount) {
    let app = TestApp::default();
    let ticks = Arc::clone(&app.ticks);
    (Node::spawn(config, app, None), ticks)
}

/// The start of another run on the mesh `mesh`.
fn join_of(mesh: &str) -> SetupKind {
    let loopback = membership::JoinOptions::default().bind(Bind::Loopback);
    let same_mesh = loopback.mesh(Some(mesh.to_string()));
    let (join, _) = membership::resolve_kind(&same_mesh, None).expect("the mesh id");
    join
}

/// A run that a copy of its member superseded, and the run of that copy.
struct Pair {
    old: PathBuf,
    new: PathBuf,
    mesh: String,
    old_run: Node<TestApp>,
    new_run: Node<TestApp>,
    old_ticks: TickCount,
    new_ticks: TickCount,
    departures: mpsc::UnboundedReceiver<Option<Departure>>,
    // last, so that the folder goes after the runs
    _folder: TestFolder,
}

/// The first run of a member, before a run of a copy of its member starts.
struct FirstRun {
    old: PathBuf,
    new: PathBuf,
    mesh: String,
    run: Node<TestApp>,
    webrtc: WebRtcHandle,
    ticks: TickCount,
    heard: mpsc::UnboundedReceiver<Heard>,
    departures: mpsc::UnboundedReceiver<Option<Departure>>,
    folder: TestFolder,
}

/// Start the first run of a member, with `owner` as its owner.
async fn first_run(name: &str, owner: Option<u32>) -> FirstRun {
    // A short base, as a unix socket path is capped at 104 bytes on macOS.
    let folder =
        TestFolder(PathBuf::from("/tmp").join(format!("habilis-{name}-{}", process::id())));
    drop(fs::remove_dir_all(&folder.0));
    let (old, new) = (folder.0.join("old"), folder.0.join("new"));
    private_dir(&old);
    private_dir(&new);

    let loopback = membership::JoinOptions::default().bind(Bind::Loopback);
    let (create, _) = membership::resolve_kind(&loopback, None).expect("a new mesh");
    let (heard_tx, heard) = mpsc::unbounded_channel();
    let mut config = setup(create, old.clone(), heard_tx)
        .await
        .expect("the setup of the first run");
    if let Some(owner) = owner {
        config = config.set_owner_pid(owner).expect("a live owner");
    }
    let webrtc = config.webrtc_handle();
    let (departures_tx, departures) = mpsc::unbounded_channel();
    let app = TestApp {
        registry: Some((old.join("run"), departures_tx)),
        ..TestApp::default()
    };
    let old_ticks = Arc::clone(&app.ticks);
    let old_run = Node::spawn(config, app, None);
    let mesh = old_run.mesh_id().to_string();
    FirstRun {
        old,
        new,
        mesh,
        run: old_run,
        webrtc,
        ticks: old_ticks,
        heard,
        departures,
        folder,
    }
}

/// The far end of a session with `run`, whose handle is `webrtc`. It is no member of the mesh.
struct FarEnd {
    // the crate of the transport gives it out as a shared handle
    transport: Arc<WebRtcTransport>,
    run: EndpointId,
}

impl FarEnd {
    async fn new(run: EndpointId, webrtc: &WebRtcHandle) -> Self {
        let far = SecretKey::generate().public();
        let ice = IceConfig::host_only();
        let (offering, offer) = offer_with(far, &ice).await.expect("an offer");
        let (answering, answer) = answer_with(run, &offer, &ice).await.expect("an answer");
        let (far_half, half_of_the_run) = tokio::join!(
            offering.complete(&answer, MEET_BOUND),
            answering.complete(MEET_BOUND),
        );
        let transport = WebRtcTransport::new(far);
        transport
            .attach(run, far_half.expect("the far half opens"))
            .expect("the far half attaches");
        webrtc
            .attach(far, half_of_the_run.expect("the half of the run opens"))
            .expect("the half of the run attaches");
        Self { transport, run }
    }

    fn holds_the_session(&self) -> bool {
        self.transport.has_session(&self.run)
    }

    /// Whether the session ends in [`SESSION_END_BOUND`].
    async fn lets_the_session_go(&self) -> bool {
        time::timeout(SESSION_END_BOUND, async {
            while self.holds_the_session() {
                time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok()
    }
}

impl FirstRun {
    /// Start a run of a copy of the member, and wait until that run superseded this one.
    async fn supersede(self) -> Pair {
        let FirstRun {
            old,
            new,
            mesh,
            run: old_run,
            webrtc: _,
            ticks: old_ticks,
            mut heard,
            departures,
            folder,
        } = self;
        // The same member: a copy of the key and of the run counter of the first run.
        for file in ["member.key", "member.run"] {
            fs::copy(old.join(file), new.join(file)).expect("a copy of the first run's file");
        }
        let (new_tx, _new_heard) = mpsc::unbounded_channel();
        let joined = setup(join_of(&mesh), new.clone(), new_tx)
            .await
            .expect("the setup of the newer run");
        let (new_run, new_ticks) = spawn_counted(joined);

        let told = time::timeout(MEET_BOUND, heard.recv())
            .await
            .expect("the first run is superseded")
            .expect("the sink of the first run lives");
        assert!(
            matches!(told, Heard::Superseded),
            "the first run said something else: {told:?}"
        );
        Pair {
            old,
            new,
            mesh,
            old_run,
            new_run,
            old_ticks,
            new_ticks,
            departures,
            _folder: folder,
        }
    }
}

/// Start a run, with `owner` as its owner, and then a run of a copy of its member.
async fn superseded_pair(name: &str, owner: Option<u32>) -> Pair {
    first_run(name, owner).await.supersede().await
}

fn says_it_ends(dir: &Path) -> bool {
    fs::read_to_string(dir.join("member.key.lock"))
        .expect("the key lock file")
        .ends_with(" ends\n")
}

#[test]
fn a_superseded_run_says_at_its_end_that_it_ends() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let pair = superseded_pair("superseded", None).await;
        let said_while_it_stayed = says_it_ends(&pair.old);
        pair.old_run.leave().await.expect("the superseded run ends");
        let said_at_its_end = says_it_ends(&pair.old);
        pair.new_run.leave().await.expect("the newer run ends");

        assert!(
            !said_while_it_stayed,
            "a superseded run that stays said that it ends"
        );
        assert!(said_at_its_end, "a superseded run ended and did not say so");
    });
}

/// A run that a newer run replaced stays, but its endpoint does not. So the far end of each session of the run hears
/// the end of it.
#[test]
fn a_superseded_run_ends_its_sessions() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let first = first_run("superseded-session", None).await;
        let far = Box::pin(FarEnd::new(first.run.endpoint_id(), &first.webrtc)).await;
        assert!(far.holds_the_session(), "the run is a member");
        let pair = first.supersede().await;
        wait_until_no_member(&pair.old).await;
        let let_go = far.lets_the_session_go().await;
        pair.old_run.leave().await.expect("the superseded run ends");
        pair.new_run.leave().await.expect("the newer run ends");

        assert!(let_go, "a superseded run kept its session");
    });
}

/// The handle of the sessions is public, so an application can hold it for longer than its node.
#[test]
fn a_node_that_left_ends_its_sessions_beside_a_kept_handle() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let first = first_run("left-session", None).await;
        let far = Box::pin(FarEnd::new(first.run.endpoint_id(), &first.webrtc)).await;
        assert!(far.holds_the_session(), "the run is a member");
        first.run.leave().await.expect("the run ends");
        let let_go = far.lets_the_session_go().await;

        assert_eq!(
            first.webrtc.session_count(),
            0,
            "the handle of a node that left counts a session"
        );
        assert!(let_go, "a node that left kept its session");
    });
}

fn document_of(dir: &Path) -> Option<serde_json::Value> {
    let bytes = fs::read(dir.join("member.json")).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Wait until the superseded run stopped as its member. It reports the event before that: then its state file no
/// longer shows it as a member.
async fn wait_until_no_member(dir: &Path) {
    time::timeout(MEET_BOUND, async {
        while document_of(dir).is_some_and(|document| document.get("superseded_by").is_none()) {
            time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the superseded run stops as its member");
}

#[test]
fn a_superseded_run_keeps_a_state_file_that_names_the_newer_run() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let pair = superseded_pair("superseded-file", None).await;
        wait_until_no_member(&pair.old).await;
        let written = document_of(&pair.old);
        let counter = fs::read(pair.new.join("member.run")).expect("the counter of the newer run");
        let newer = u64::from_le_bytes(counter.try_into().expect("a counter of 8 bytes"));
        let newer_lock =
            fs::read(pair.new.join("member.key.lock")).expect("the lock of the newer run");
        pair.old_run.leave().await.expect("the superseded run ends");
        let left = document_of(&pair.old);
        let kept = ["member.key", "member.run"].map(|file| pair.old.join(file).exists());
        let newer_lock_after = fs::read(pair.new.join("member.key.lock"));
        pair.new_run.leave().await.expect("the newer run ends");

        let document = written.expect("the superseded run has no state file");
        assert_eq!(
            document["superseded_by"], newer,
            "another run than the newer one"
        );
        assert_eq!(document["peer_count"], 0, "it is no member of the mesh");
        let left = left.expect("the end of the replaced run removed its state file");
        assert_eq!(left["superseded_by"], newer, "after its end");
        assert_eq!(left["ready"], false, "no daemon serves it after its end");
        assert_eq!(
            kept,
            [true, true],
            "the key and the run counter of the member"
        );
        assert_eq!(
            newer_lock_after.expect("the lock of the newer run is there"),
            newer_lock,
            "the replaced run wrote in the lock of the newer run"
        );
    });
}

/// An application tries a send again on its next tick when it did not start. A superseded run does no tick, so no
/// such send is tried for ever.
#[test]
fn a_superseded_run_does_no_periodic_work_of_its_application() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    tuning::init(Tuning::default().sweep_interval(TICK));
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let pair = superseded_pair("superseded-tick", None).await;
        wait_until_no_member(&pair.old).await;
        let before = (
            pair.old_ticks.load(Ordering::Relaxed),
            pair.new_ticks.load(Ordering::Relaxed),
        );
        time::sleep(TICK * 4).await;
        let after = (
            pair.old_ticks.load(Ordering::Relaxed),
            pair.new_ticks.load(Ordering::Relaxed),
        );
        pair.old_run.leave().await.expect("the superseded run ends");
        pair.new_run.leave().await.expect("the newer run ends");

        assert!(
            after.1 > before.1,
            "the live run did no tick, so the test shows nothing"
        );
        assert_eq!(after.0, before.0, "the superseded run did a tick");
    });
}

/// The raw sender has no state to refuse by. The run left the topic, so the sender fails and does not take a frame
/// that reaches nobody.
#[test]
fn the_raw_sender_of_a_superseded_run_fails() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let pair = superseded_pair("superseded-raw", None).await;
        wait_until_no_member(&pair.old).await;
        let (reply, answer) = oneshot::channel();
        pair.old_run
            .send(Request::Broadcast(reply))
            .await
            .expect("the run takes the request");
        let answer = time::timeout(MEET_BOUND, answer)
            .await
            .expect("the run answers")
            .expect("the run keeps the reply");
        pair.old_run.leave().await.expect("the superseded run ends");
        pair.new_run.leave().await.expect("the newer run ends");

        assert!(answer.is_err(), "the raw sender took a frame: {answer:?}");
    });
}

/// A superseded run left the network, so no pong can reach a ping round that it has in flight. The caller of the
/// round must hear that, and not wait until the run ends.
#[test]
fn a_superseded_run_ends_the_ping_round_that_it_has_in_flight() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let first = first_run("superseded-ping", None).await;
        let (caller, answer) = oneshot::channel();
        first
            .run
            .send(Request::Ping(caller))
            .await
            .expect("the run takes the request");
        let asked_at = time::Instant::now();
        let pair = first.supersede().await;
        let superseded_after = asked_at.elapsed();
        let answer = time::timeout(tuning::ping_window() * 2, answer).await;
        pair.old_run.leave().await.expect("the superseded run ends");
        pair.new_run.leave().await.expect("the newer run ends");

        assert!(
            superseded_after < tuning::ping_window(),
            "the round was over before the run was superseded, so the test shows nothing"
        );
        let answer = answer
            .expect("the caller of the ping round still waits")
            .expect("the run keeps the caller");
        assert_eq!(answer, None, "a superseded run gave a report");
    });
}

/// The owner of a daemon that a newer run superseded goes, and an agent starts again at once: the old daemon ends
/// now, so the start waits for it.
#[test]
fn a_start_waits_for_a_superseded_run_whose_owner_is_gone() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    guard.expect_warn(
        "habilis_network::lifecycle",
        "waits for the earlier daemon on this state file to end",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let mut owner = process::Command::new("sleep")
            .arg("600")
            .spawn()
            .expect("a sleep process stands in for an agent");
        let pair = superseded_pair("superseded-owner", Some(owner.id())).await;
        owner.kill().expect("the owner is stopped");
        owner.wait().expect("the owner ended");
        wait_until_no_member(&pair.old).await;

        let (heard_tx, mut heard) = mpsc::unbounded_channel();
        let mut start = tokio::spawn(setup(join_of(&pair.mesh), pair.old.clone(), heard_tx));
        let waits = tokio::select! {
            Some(Heard::Waits) = heard.recv() => true,
            _ = &mut start => false,
        };
        // A run with no signal handling does not watch its owner, so the test ends it.
        pair.old_run.leave().await.expect("the superseded run ends");
        if waits {
            let config = start
                .await
                .expect("the start runs to its end")
                .expect("the start takes the state file after the run ends");
            spawn(config).leave().await.expect("the next run ends");
        }
        pair.new_run.leave().await.expect("the newer run ends");

        assert!(waits, "the start did not wait for a run that ends");
    });
}

/// A start on the state file in `dir`, from the runtime base `base`.
async fn start_on(mesh: &str, base: PathBuf, dir: &Path) -> Result<EventLoopConfig, SetupError> {
    private_dir(&base);
    let nickname = Nickname::try_new("member").expect("a nickname");
    let (heard_tx, _heard) = mpsc::unbounded_channel();
    let params: SetupParams = SetupParams::new(nickname, Listener(heard_tx))
        .runtime_base(base)
        .state_file(dir.join("member.json"));
    setup_mesh(join_of(mesh), params).await
}

fn says_it_was_replaced(dir: &Path) -> bool {
    fs::read_to_string(dir.join("member.key.lock"))
        .expect("the key lock file")
        .contains(" replaced")
}

#[test]
fn a_take_back_of_the_member_leaves_no_word_of_the_replaced_run_in_its_key_lock() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let pair = superseded_pair("replaced-word", None).await;
        wait_until_no_member(&pair.old).await;
        let replaced = says_it_was_replaced(&pair.old);
        let current = says_it_was_replaced(&pair.new);
        pair.old_run.leave().await.expect("the superseded run ends");
        let (heard_tx, _heard) = mpsc::unbounded_channel();
        let back = setup(join_of(&pair.mesh), pair.old.clone(), heard_tx)
            .await
            .expect("the path is free");
        let back = spawn(back);
        let after = says_it_was_replaced(&pair.old);
        back.leave().await.expect("the run that took back ends");
        pair.new_run.leave().await.expect("the newer run ends");

        assert!(replaced, "the lock of the replaced run does not say so");
        assert!(
            !current,
            "the lock of the current run says that it was replaced"
        );
        assert!(
            !after,
            "the run that took the member back says that it was replaced"
        );
    });
}

#[test]
fn a_start_on_the_path_of_a_replaced_run_is_told_that_it_was_replaced() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let pair = superseded_pair("replaced-holder", None).await;
        wait_until_no_member(&pair.old).await;

        // The same runtime base meets the daemon lock of the nickname, and another one meets the key lock only.
        let mut beside_the_replaced_run = Vec::new();
        for base in ["run", "elsewhere"] {
            let refused = start_on(&pair.mesh, pair.old.join(base), &pair.old).await;
            beside_the_replaced_run.push(
                refused
                    .map(drop)
                    .expect_err("the replaced run holds the path"),
            );
        }
        let beside_the_current_run = start_on(&pair.mesh, pair.new.join("run"), &pair.new)
            .await
            .map(drop)
            .expect_err("the newer run holds the path");
        pair.old_run.leave().await.expect("the superseded run ends");
        pair.new_run.leave().await.expect("the newer run ends");

        for refused in beside_the_replaced_run {
            assert!(
                refused
                    .to_string()
                    .contains("a newer session of this member replaced"),
                "the replaced holder: {refused}"
            );
            // What to do about it is advice of the app, which knows its reader. The library states the fact.
            assert!(
                !refused.to_string().contains("join again"),
                "the library tells its reader to take the member back: {refused}"
            );
            assert!(
                matches!(refused, SetupError::HolderReplaced { holder } if holder == process::id()),
                "the type of the refusal: {refused:?}"
            );
        }
        assert!(
            matches!(beside_the_current_run, SetupError::DaemonRuns { .. }),
            "the current holder: {beside_the_current_run:?}"
        );
    });
}

#[test]
fn a_run_says_that_it_ends_before_it_stops_to_answer() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let FirstRun {
            run,
            mut departures,
            folder: _folder,
            ..
        } = first_run("departs-end", None).await;
        // A reply shows that the loop serves. A quit before that ends the run with no departure to tell.
        let (reply, answer) = oneshot::channel();
        run.send(Request::Broadcast(reply))
            .await
            .expect("the run takes the request");
        let _sent = time::timeout(MEET_BOUND, answer)
            .await
            .expect("the run answers")
            .expect("the run keeps the reply");

        run.leave().await.expect("the run ends");

        assert_eq!(
            departures.try_recv(),
            Ok(Some(Departure::Ends)),
            "what the record said as the run stopped to answer"
        );
    });
}

/// A replaced run answers nobody while it leaves the mesh, and answers its app again after that.
#[test]
fn a_replaced_run_says_that_it_retires_and_then_that_it_serves() {
    let guard = habilis_network_test_tracing::init();
    guard.expect_warn(
        "habilis_network::lifecycle",
        "a newer run of our member is active",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 2, async {
        let mut pair = superseded_pair("departs-retire", None).await;
        // The run is in its retire, or past it: it answers this when the retire ends.
        wait_until_no_member(&pair.old).await;
        let (reply, answer) = oneshot::channel();
        pair.old_run
            .send(Request::Broadcast(reply))
            .await
            .expect("the run takes the request");
        time::timeout(MEET_BOUND, answer)
            .await
            .expect("the run answers")
            .expect("the run keeps the reply")
            .expect_err("a replaced run sends nothing");
        let nickname = Nickname::try_new("member").expect("a nickname");
        let path = daemon_lock_path(&pair.old.join("run"), pair.old_run.mesh_id(), &nickname);
        let record = read_record(&path)
            .expect("the lock file reads")
            .expect("a record");
        let lines = fs::read_to_string(&path).expect("the lock file reads");
        let at_shutdown = pair.departures.try_recv();
        pair.old_run.leave().await.expect("the superseded run ends");
        pair.new_run.leave().await.expect("the newer run ends");

        assert_eq!(
            at_shutdown,
            Ok(Some(Departure::Retires)),
            "what the record said as the run began to retire"
        );
        assert_eq!(record.departure(), None, "{lines}");
        assert_eq!(lines.lines().count(), 1, "a line after the record: {lines}");
    });
}
