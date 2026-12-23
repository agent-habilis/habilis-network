//! A second signal ends a daemon whose leave hangs: the first one asks for the graceful shutdown,
//! and a user who asks again must not need `kill -9`. The node runs in a child process, because
//! the quit of a CLI daemon ends the process.

#![cfg(all(unix, feature = "host"))]

use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::io::{BufRead as _, BufReader, Read};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{env, fs, future, process, thread};
use tokio::time;

use habilis_network_iroh_transport_util::ProtocolSet;
use habilis_network_util::process as signals;
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
    SilentSink,
};
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{
    Mesh, MeshConfig, MeshName, MessageKind, Nickname, PresenceSubtype, Seed,
};
use habilis_network::runtime::state_file::StateFile;
use habilis_network::runtime::tuning::{self, Tuning};
use habilis_network::runtime::{
    CoHostPolicy, Node, SetupKind, SetupParams, SignalHandling, run, setup_mesh,
};

/// The test binary runs a test again, in a process of its own, with the state folder in this
/// variable.
const CHILD: &str = "HABILIS_TEST_SECOND_SIGNAL_CHILD";
/// With this variable the leave of the child ends after 2 s. Without it the leave never ends.
const SLOW_LEAVE: &str = "HABILIS_TEST_SECOND_SIGNAL_SLOW_LEAVE";

/// With this variable the child joins the mesh of this seed. Without it, it creates a mesh.
const MESH_SEED: &str = "HABILIS_TEST_SECOND_SIGNAL_MESH_SEED";

/// With this variable the leave of the child sends its `Left` and then waits for a close that never
/// ends.
const HUNG_CLOSE: &str = "HABILIS_TEST_SECOND_SIGNAL_HUNG_CLOSE";
/// The pid of the owner of the child, and the grace in milliseconds of its forced exit.
const OWNER: &str = "HABILIS_TEST_SECOND_SIGNAL_OWNER";
const GRACE_MS: &str = "HABILIS_TEST_SECOND_SIGNAL_GRACE_MS";
/// The child blocks its only runtime thread once it is up.
const BLOCK: &str = "HABILIS_TEST_SECOND_SIGNAL_BLOCK";

/// A protocol handler whose shutdown never ends.
#[derive(Debug, Clone)]
struct Hung;

impl ProtocolHandler for Hung {
    fn accept(
        &self,
        _connection: Connection,
    ) -> impl Future<Output = Result<(), AcceptError>> + Send {
        future::ready(Ok(()))
    }

    async fn shutdown(&self) {
        let never: future::Pending<()> = future::pending();
        never.await;
    }
}

/// The mesh that the test and its child both make from 1 number.
/// The seed of the mesh of a test. The clock has steps of about 1 µs on macOS and the tests start together, so two
/// tests can read the same time and join one mesh; the name of the test makes each seed differ.
fn seed_of(test: &str) -> u128 {
    let mut hasher = DefaultHasher::new();
    test.hash(&mut hasher);
    let clock = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_nanos();
    clock ^ u128::from(process::id()) ^ (u128::from(hasher.finish()) << 64)
}

fn mesh_of(seed: u128) -> Mesh {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(&seed.to_le_bytes());
    Mesh::try_new(
        Seed::new(bytes),
        MeshName::try_new("second-signal").expect("a name"),
        MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
    )
    .expect("a mesh")
}

/// The presence that the other member saw: the nickname, and whether it said `Left`.
#[derive(Default)]
struct Seen(Mutex<Vec<(Nickname, bool)>>);

impl NodeSink for Seen {
    fn emit(&self, event: NodeEvent) {
        let NodeEvent::Presence { message, .. } = event else {
            return;
        };
        let MessageKind::Presence { subtype } = message.kind else {
            return;
        };
        let left = if subtype == PresenceSubtype::Left {
            true
        } else if subtype == PresenceSubtype::Joined {
            false
        } else {
            return;
        };
        self.0
            .lock()
            .expect("no poison")
            .push((message.author.clone(), left));
    }
}

impl Seen {
    async fn saw(&self, left: bool, deadline: Instant) -> bool {
        let member = Nickname::try_new("member").expect("a nickname");
        loop {
            if self
                .0
                .lock()
                .expect("no poison")
                .contains(&(member.clone(), left))
            {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// The member of the test process, which only watches.
struct Watching;

#[habilis_network::async_trait]
impl NodeApp for Watching {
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
impl NodeDriver for Watching {
    type Session = ();
    type Http = ();
    type Ipc = ();

    async fn handle_session(
        &mut self,
        (): Self::Session,
        _state: &mut EventLoopState,
        _context: &HandlerCtx<'_>,
    ) -> bool {
        false
    }
}

// The test reads the presence that the node writes into the sink.
async fn watcher(mesh: Mesh) -> (Node<Watching>, Arc<Seen>) {
    // The same sink goes to the setup and back to the caller.
    let seen = Arc::new(Seen::default());
    let nickname = Nickname::try_new("watcher").expect("a nickname");
    let params = SetupParams::new(nickname, Arc::clone(&seen)).cohost(CoHostPolicy::Eager);
    let kind = SetupKind::Join {
        mesh,
        password: None,
    };
    let config = setup_mesh(kind, params)
        .await
        .expect("the setup of the watcher");
    (
        Node::spawn(config, Watching, None, SignalHandling::Leave),
        seen,
    )
}

/// A driver whose leave never ends.
struct HungLeave;

#[habilis_network::async_trait]
impl NodeApp for HungLeave {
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
impl NodeDriver for HungLeave {
    type Session = ();
    type Http = ();
    type Ipc = ();

    async fn handle_session(
        &mut self,
        _request: Self::Session,
        _state: &mut EventLoopState,
        _context: &HandlerCtx<'_>,
    ) -> bool {
        true
    }

    fn init_state_file(&self, _state_file: Option<&StateFile>) {
        println!("\nREADY");
    }

    async fn on_shutdown(&mut self, _state: &mut EventLoopState, _context: &HandlerCtx<'_>) {
        println!("\nLEAVING");
        if env::var_os(HUNG_CLOSE).is_some() {
            return;
        }
        if let Ok(slow) = env::var(SLOW_LEAVE) {
            if slow == "1" {
                time::sleep(Duration::from_secs(2)).await;
            }
        } else {
            let never: future::Pending<()> = future::pending();
            never.await;
        }
    }
}

fn private_dir(dir: &Path) {
    // For `Permissions::from_mode`: a setup refuses a folder that the group or the others can write.
    use std::os::unix::fs::PermissionsExt as _;
    fs::create_dir_all(dir).expect("a temp dir");
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("a private temp dir");
}

/// The child: a CLI daemon of a new mesh. Its quit ends the process, so this never returns.
fn run_child(dir: &Path) {
    let guard = habilis_network_test_tracing::init();
    if env::var_os(BLOCK).is_some() {
        habilis_network_test_tracing::run(guard, child_daemon(dir));
    } else {
        habilis_network_test_tracing::run_multi_thread(guard, 2, child_daemon(dir));
    }
}

async fn child_daemon(dir: &Path) {
    let base = dir.join("run");
    private_dir(&base);
    let kind: SetupKind = match env::var(MESH_SEED) {
        Ok(seed) => SetupKind::Join {
            mesh: mesh_of(seed.parse().expect("a number")),
            password: None,
        },
        Err(_) => SetupKind::Create {
            name: MeshName::try_new("second-signal").expect("a name"),
            config: MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
            advertise: None,
            password: None,
            invite_only: false,
        },
    };
    let nickname = Nickname::try_new("member").expect("a nickname");
    let mut params: SetupParams = SetupParams::new(nickname, SilentSink::default())
        .runtime_base(base)
        .state_file(dir.join("member.json"));
    if env::var_os(HUNG_CLOSE).is_some() {
        params.protocols = ProtocolSet::default().protocol(b"habilis-test/hung/1".to_vec(), Hung);
    }
    let config = setup_mesh(kind, params)
        .await
        .expect("the setup of the mesh");
    let config = match env::var(OWNER) {
        Ok(owner) => {
            let grace = env::var(GRACE_MS)
                .expect("a grace")
                .parse()
                .expect("a number");
            tuning::init(
                Tuning::default()
                    .ppid_watch_interval(Duration::from_millis(50))
                    .owner_exit_grace(Duration::from_millis(grace)),
            );
            let pid: u32 = owner.parse().expect("a pid");
            config
                .set_owner_pid(pid)
                .expect("a live owner")
                .set_exit_when_owner_lost()
        }
        Err(_) => config,
    };
    if env::var_os(BLOCK).is_some() {
        tokio::spawn(async {
            time::sleep(Duration::from_secs(1)).await;
            println!("\nBLOCKED");
            thread::sleep(Duration::from_hours(1));
        });
    }
    let ended = Box::pin(run(config, HungLeave, None, None)).await;
    panic!("run returned though its leave hangs: {ended:?}");
}

fn signal(child: &Child, name: &str) {
    let pid = child.id().to_string();
    let sent: ExitStatus = Command::new("kill")
        .args([name, &pid])
        .status()
        .expect("kill can be run");
    assert!(sent.success(), "kill could not signal the child");
}

fn wait_for_line(lines: &mpsc::Receiver<String>, mark: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let line = lines
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| panic!("the child never said {mark}: {error}"));
        if line.contains(mark) {
            return;
        }
    }
}

/// Sends each line of `pipe` until the pipe or the channel closes.
fn forward_lines(pipe: impl Read + Send + 'static, lines: mpsc::Sender<String>) {
    thread::spawn(move || {
        let read = BufReader::new(pipe).lines().map_while(Result::ok);
        for line in read {
            if lines.send(line).is_err() {
                return;
            }
        }
    });
}

/// A child daemon that dies with its test. A failed assert unwinds past each kill in the test, and
/// a child whose leave hangs then lives until someone kills it.
struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Deref for Daemon {
    type Target = Child;

    fn deref(&self) -> &Child {
        &self.0
    }
}

impl DerefMut for Daemon {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

/// A child daemon in its own state folder, started with the signals in `ignored` set to ignore, as
/// `nohup` starts a program. Gives the child, its folder and the lines that it writes.
fn spawn_daemon(
    test: &str,
    ignored: &str,
    envs: &[(&str, &str)],
) -> (Daemon, PathBuf, mpsc::Receiver<String>) {
    // Short, and not below `temp_dir`: the IPC socket below it must fit the 104 bytes that macOS
    // gives a socket name.
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let number = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = PathBuf::from("/tmp").join(format!("hn2s-{}-{number}", process::id()));
    private_dir(&dir);
    let binary = env::current_exe().expect("the test binary");
    let mut command = if ignored.is_empty() {
        Command::new(binary)
    } else {
        let mut shell = Command::new("sh");
        shell
            .args(["-c", &format!("trap '' {ignored}; exec \"$0\" \"$@\"")])
            .arg(binary);
        shell
    };
    // The tests read the WARN lines of the child, and the default filter prints ERROR only.
    command.env("RUST_LOG", "warn");
    command.envs(envs.iter().copied());
    command
        .args(["--exact", test, "--nocapture", "--test-threads=1"])
        .env(CHILD, &dir);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = Daemon(command.spawn().expect("run the test binary"));
    let (line_tx, lines) = mpsc::channel();
    forward_lines(child.stdout.take().expect("a pipe"), line_tx.clone());
    forward_lines(child.stderr.take().expect("a pipe"), line_tx);
    (child, dir, lines)
}

/// The child that runs inside [`spawn_daemon`] never returns from here.
fn be_the_child_if_asked() {
    if let Some(dir) = env::var_os(CHILD) {
        run_child(&PathBuf::from(dir));
        unreachable!("the child ends by its signal");
    }
}

/// Fails when the daemon starts its leave, or ends, within 3 s.
fn assert_keeps_running(child: &mut Child, lines: &mpsc::Receiver<String>) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while let Ok(line) = lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        assert!(
            !line.contains("LEAVING"),
            "an ignored signal started the leave"
        );
    }
    let status = child.try_wait().expect("the child can be polled");
    assert!(
        status.is_none(),
        "an ignored signal ended the daemon: {status:?}"
    );
}

/// The exit code of a child daemon that gets `first` and, once its leave hangs, `second`.
fn exit_code_after(test: &str, first: &str, second: &str) -> Option<i32> {
    be_the_child_if_asked();
    let (mut child, dir, lines) = spawn_daemon(test, "", &[]);
    wait_for_line(&lines, "READY");
    signal(&child, first);
    wait_for_line(&lines, "LEAVING");
    let state_file = dir.join("member.json");
    assert!(state_file.exists(), "the daemon made no state file");
    signal(&child, second);
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().expect("the child can be polled") {
            break Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        thread::sleep(Duration::from_millis(50));
    };
    let left = state_file.exists();
    fs::remove_dir_all(&dir).ok();
    assert!(
        !left,
        "the forced exit left the state file: a ghost in the statusline"
    );
    status
        .expect("the daemon did not end within 10 s of its second signal")
        .code()
}

/// A shell that starts a job in the background with no job control ignores SIGINT for it, and the
/// child inherits that.
fn assert_interrupt_not_ignored() {
    let ignored = env::var_os(CHILD).is_none() && signals::ignores_signal(2);
    assert!(!ignored, "run this test with SIGINT at its default action");
}

#[test]
fn a_second_interrupt_ends_a_daemon_whose_leave_hangs() {
    assert_interrupt_not_ignored();
    let code = exit_code_after(
        "a_second_interrupt_ends_a_daemon_whose_leave_hangs",
        "-INT",
        "-INT",
    );
    assert_eq!(code, Some(130), "128 + SIGINT");
}

#[test]
fn a_terminate_after_an_interrupt_ends_a_daemon_whose_leave_hangs() {
    assert_interrupt_not_ignored();
    let code = exit_code_after(
        "a_terminate_after_an_interrupt_ends_a_daemon_whose_leave_hangs",
        "-INT",
        "-TERM",
    );
    assert_eq!(code, Some(143), "128 + SIGTERM");
}

#[test]
fn a_terminate_after_a_hangup_ends_a_daemon_whose_leave_hangs() {
    let code = exit_code_after(
        "a_terminate_after_a_hangup_ends_a_daemon_whose_leave_hangs",
        "-HUP",
        "-TERM",
    );
    assert_eq!(code, Some(143), "128 + SIGTERM");
}

/// A closed terminal can send SIGHUP at any time, and more than 1 time, so it never cuts a leave.
#[test]
fn a_hangup_after_a_terminate_lets_the_leave_go_on() {
    be_the_child_if_asked();
    let test = "a_hangup_after_a_terminate_lets_the_leave_go_on";
    let (mut child, dir, lines) = spawn_daemon(test, "", &[]);
    wait_for_line(&lines, "READY");
    signal(&child, "-TERM");
    wait_for_line(&lines, "LEAVING");
    signal(&child, "-HUP");
    assert_keeps_running(&mut child, &lines);
    drop(child);
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn two_hangups_give_one_leave_and_a_member_sees_left() {
    be_the_child_if_asked();
    let test = "two_hangups_give_one_leave_and_a_member_sees_left";
    habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        4,
        async {
            let seed = seed_of(test);
            let (other, watched) = watcher(mesh_of(seed)).await;
            let (mut child, dir, lines) = spawn_daemon(
                test,
                "",
                &[(SLOW_LEAVE, "1"), (MESH_SEED, &seed.to_string())],
            );
            wait_for_line(&lines, "READY");
            let joined = watched
                .saw(false, Instant::now() + Duration::from_secs(20))
                .await;
            assert!(joined, "the watcher never saw the daemon join");

            let asked = Instant::now();
            signal(&child, "-HUP");
            wait_for_line(&lines, "LEAVING");
            signal(&child, "-HUP");
            let said_left = watched.saw(true, asked + Duration::from_secs(5)).await;

            let deadline = Instant::now() + Duration::from_secs(30);
            let status = loop {
                if let Some(status) = child.try_wait().expect("the child can be polled") {
                    break status;
                }
                assert!(Instant::now() < deadline, "the leave did not end in 30 s");
                time::sleep(Duration::from_millis(50)).await;
            };
            let state_left = dir.join("member.json").exists();
            fs::remove_dir_all(&dir).ok();
            let _ = other.leave().await;
            assert!(
                said_left,
                "no 'Left' from the daemon within 5 s of its first hangup"
            );
            assert_eq!(status.code(), Some(0), "the daemon ends by its leave");
            assert!(!state_left, "the leave removes the state file");
        },
    );
}

#[test]
fn a_daemon_started_with_hangup_ignored_stays_when_its_terminal_closes() {
    be_the_child_if_asked();
    let test = "a_daemon_started_with_hangup_ignored_stays_when_its_terminal_closes";
    let (mut child, dir, lines) = spawn_daemon(test, "HUP", &[]);
    wait_for_line(&lines, "READY");
    signal(&child, "-HUP");
    assert_keeps_running(&mut child, &lines);
    signal(&child, "-TERM");
    wait_for_line(&lines, "LEAVING");
    drop(child);
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_daemon_started_with_all_its_quit_signals_ignored_keeps_running() {
    be_the_child_if_asked();
    let test = "a_daemon_started_with_all_its_quit_signals_ignored_keeps_running";
    let (mut child, dir, lines) = spawn_daemon(test, "HUP INT QUIT TERM", &[]);
    wait_for_line(&lines, "READY");
    for name in ["-HUP", "-INT", "-QUIT", "-TERM"] {
        signal(&child, name);
    }
    assert_keeps_running(&mut child, &lines);
    drop(child);
    fs::remove_dir_all(&dir).ok();
}

fn wait_for_end(child: &mut Child) -> ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = child.try_wait().expect("the child can be polled") {
            return status;
        }
        assert!(Instant::now() < deadline, "the daemon never ended");
        thread::sleep(Duration::from_millis(50));
    }
}

/// The time runs from the `Left` that a member sees. Without the limit the end comes after the bound
/// of the router, which is 8 s after the `Left` wait.
#[test]
fn a_daemon_ends_within_7_s_of_its_left_when_a_close_never_ends() {
    be_the_child_if_asked();
    let test = "a_daemon_ends_within_7_s_of_its_left_when_a_close_never_ends";
    habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        4,
        async {
            let seed = seed_of(test);
            let (other, watched) = watcher(mesh_of(seed)).await;
            let (mut child, dir, lines) = spawn_daemon(
                test,
                "",
                &[(HUNG_CLOSE, "1"), (MESH_SEED, &seed.to_string())],
            );
            wait_for_line(&lines, "READY");
            let joined = watched
                .saw(false, Instant::now() + Duration::from_secs(20))
                .await;
            assert!(joined, "the watcher never saw the daemon join");

            signal(&child, "-TERM");
            let said_left = watched
                .saw(true, Instant::now() + Duration::from_secs(20))
                .await;
            let left_at = Instant::now();
            let status = wait_for_end(&mut child);
            let took = left_at.elapsed();
            let state_left = dir.join("member.json").exists();
            fs::remove_dir_all(&dir).ok();
            let _ = other.leave().await;
            let lines: Vec<String> = lines.iter().collect();
            assert!(said_left, "the watcher never saw 'Left'");
            assert!(
                took < Duration::from_secs(7),
                "the daemon ended {took:?} after its 'Left'"
            );
            assert_eq!(status.code(), Some(0), "the daemon ends by its leave");
            assert!(!state_left, "the leave removes the state file");
            assert!(
                lines.iter().any(|line| line.contains("did not end within")
                    && line.contains("the beacon and the endpoints")),
                "no line names what did not end: {lines:?}"
            );
        },
    );
}

/// No time is asserted: a normal leave takes some seconds on a loaded host.
#[test]
fn a_normal_leave_ends_by_itself_before_the_limit() {
    be_the_child_if_asked();
    let test = "a_normal_leave_ends_by_itself_before_the_limit";
    let (mut child, dir, lines) = spawn_daemon(test, "", &[(SLOW_LEAVE, "0")]);
    wait_for_line(&lines, "READY");
    signal(&child, "-TERM");
    let status = wait_for_end(&mut child);
    fs::remove_dir_all(&dir).ok();
    assert_eq!(status.code(), Some(0), "the daemon ends by its leave");
    // The pipes are closed once the child is gone.
    let lines: Vec<String> = lines.iter().collect();
    assert!(
        !lines.iter().any(|line| line.contains("did not end within")),
        "a normal leave reached the limit: {lines:?}"
    );
}

/// A process that stands for the owner of a child daemon.
fn spawn_owner() -> Child {
    Command::new("sleep")
        .arg("60")
        .spawn()
        .expect("spawn sleep")
}

fn lose_owner(mut owner: Child) {
    owner.kill().expect("the owner can be killed");
    owner.wait().expect("the owner can be reaped");
}

/// The quit that the lost owner asks for cannot run on a stuck runtime: the process ends anyway.
#[test]
fn a_daemon_whose_runtime_is_stuck_ends_when_its_owner_is_lost() {
    be_the_child_if_asked();
    let test = "a_daemon_whose_runtime_is_stuck_ends_when_its_owner_is_lost";
    let owner = spawn_owner();
    let pid = owner.id().to_string();
    let (mut child, dir, lines) =
        spawn_daemon(test, "", &[(OWNER, &pid), (GRACE_MS, "2000"), (BLOCK, "1")]);
    wait_for_line(&lines, "BLOCKED");
    lose_owner(owner);
    let lost_at = Instant::now();
    let status = wait_for_end(&mut child);
    let took = lost_at.elapsed();
    let state_left = dir.join("member.json").exists();
    fs::remove_dir_all(&dir).ok();
    assert!(
        took < Duration::from_secs(12),
        "the daemon ended {took:?} after its owner was lost"
    );
    assert_eq!(status.code(), Some(0), "the forced exit");
    assert!(!state_left, "the forced exit removes the state file");
}

/// The control: a runtime that works leaves in the normal way, long before the grace.
#[test]
fn a_daemon_whose_owner_is_lost_leaves_before_the_grace() {
    be_the_child_if_asked();
    let test = "a_daemon_whose_owner_is_lost_leaves_before_the_grace";
    habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        4,
        async {
            let seed = seed_of(test);
            let (other, watched) = watcher(mesh_of(seed)).await;
            let owner = spawn_owner();
            let pid = owner.id().to_string();
            let (mut child, dir, lines) = spawn_daemon(
                test,
                "",
                &[
                    (OWNER, &pid),
                    (GRACE_MS, "30000"),
                    (SLOW_LEAVE, "0"),
                    (MESH_SEED, &seed.to_string()),
                ],
            );
            wait_for_line(&lines, "READY");
            let joined = watched
                .saw(false, Instant::now() + Duration::from_secs(20))
                .await;
            assert!(joined, "the watcher never saw the daemon join");

            lose_owner(owner);
            let lost_at = Instant::now();
            let said_left = watched
                .saw(true, Instant::now() + Duration::from_secs(20))
                .await;
            let status = wait_for_end(&mut child);
            let took = lost_at.elapsed();
            fs::remove_dir_all(&dir).ok();
            let _ = other.leave().await;
            assert!(said_left, "the watcher never saw 'Left'");
            assert!(
                took < Duration::from_secs(20),
                "the daemon ended {took:?} after its owner was lost"
            );
            assert_eq!(status.code(), Some(0), "the daemon ends by its leave");
        },
    );
}
