//! The signals of a process belong to the program that owns it. An in-process node registers no
//! signal handler, so SIGTERM keeps its default action while the node runs and after it ended, in
//! each way that it can end. A CLI run owns its process and registers the handlers, which stay for
//! the rest of the process; once the run is over, a SIGTERM must take its default action again,
//! also after a run that ended before its loop.
//!
//! Each case runs in a child process, because the default action of the signal ends the process.
//! The child sends its own process SIGTERM after the case, then waits: a child that prints
//! `SURVIVED` caught the signal and dropped it.

#![cfg(all(unix, feature = "host"))]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use std::{env, fs, io, process, thread};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, SilentSink,
};
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{MeshConfig, MeshName, Nickname};
use habilis_network::runtime::{
    EventLoopConfig, Node, SetupKind, SetupParams, daemon_lock_path, run, setup_mesh,
};
use habilis_network::util;
use tokio::sync::oneshot;

/// The test binary runs a case again, in a process of its own: this variable names the case, and
/// [`DIR`] its folder.
const CASE: &str = "HABILIS_TEST_SIGNALS_CASE";

/// The folder of the child.
const DIR: &str = "HABILIS_TEST_SIGNALS_DIR";

/// SIGTERM, as the status of a process that it ended reports it.
const SIGTERM: i32 = 15;

/// A node that answers each request from its loop, so an answer proves that the loop runs.
struct Idle;

#[habilis_network::async_trait]
impl NodeApp for Idle {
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
impl NodeDriver for Idle {
    type Session = oneshot::Sender<()>;
    type Http = ();
    type Ipc = ();

    async fn handle_session(
        &mut self,
        request: Self::Session,
        _state: &mut EventLoopState,
        _context: &HandlerCtx<'_>,
    ) -> bool {
        let _ = request.send(());
        true
    }
}

/// What the child does before it signals itself.
#[derive(Clone, Copy, Debug)]
enum Case {
    /// An in-process node whose loop runs.
    InProcessRunning,
    /// An in-process node that left.
    InProcessLeft,
    /// An in-process node whose chunk store does not open.
    InProcessFailedStore,
    /// An in-process node whose lock file is gone since the setup, so its claim is refused.
    InProcessRefusedClaim,
    /// A CLI run whose chunk store does not open.
    CliFailedStore,
    /// A CLI run whose lock file is gone since the setup.
    CliRefusedClaim,
}

impl Case {
    const fn name(self) -> &'static str {
        match self {
            Self::InProcessRunning => "in-process-running",
            Self::InProcessLeft => "in-process-left",
            Self::InProcessFailedStore => "in-process-failed-store",
            Self::InProcessRefusedClaim => "in-process-refused-claim",
            Self::CliFailedStore => "cli-failed-store",
            Self::CliRefusedClaim => "cli-refused-claim",
        }
    }

    /// The name of the test that runs this case, for `--exact` in the child.
    const fn test(self) -> &'static str {
        match self {
            Self::InProcessRunning => "sigterm_ends_the_process_while_an_in_process_node_runs",
            Self::InProcessLeft => "sigterm_ends_the_process_after_an_in_process_node_left",
            Self::InProcessFailedStore => {
                "sigterm_ends_the_process_after_an_in_process_node_failed_on_its_store"
            }
            Self::InProcessRefusedClaim => {
                "sigterm_ends_the_process_after_an_in_process_node_was_refused_its_claim"
            }
            Self::CliFailedStore => "sigterm_ends_the_process_after_a_cli_run_failed_on_its_store",
            Self::CliRefusedClaim => {
                "sigterm_ends_the_process_after_a_cli_run_was_refused_its_claim"
            }
        }
    }

    const fn is_cli(self) -> bool {
        matches!(self, Self::CliFailedStore | Self::CliRefusedClaim)
    }
}

fn private_dir(dir: &Path) {
    // For `Permissions::from_mode`: a setup refuses a folder that the group or the others can write.
    use std::os::unix::fs::PermissionsExt as _;
    fs::create_dir_all(dir).expect("a temp dir");
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("a private temp dir");
}

/// The setup of a new loopback mesh whose runtime files live under `base`.
async fn setup(base: &Path, nickname: &Nickname) -> EventLoopConfig {
    let kind = SetupKind::Create {
        name: MeshName::try_new("signals").expect("a name"),
        config: MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
        advertise: None,
        password: None,
        invite_only: false,
    };
    let params: SetupParams =
        SetupParams::new(nickname.clone(), SilentSink::default()).runtime_base(base.to_path_buf());
    setup_mesh(kind, params)
        .await
        .expect("the setup of the mesh")
}

/// A file in the place of the chunk folder, so that the store of the run does not open.
fn break_the_store(base: &Path, config: &EventLoopConfig, nickname: &Nickname) {
    let mesh_dir = util::mesh_runtime_dir(base, config.mesh_id().as_str());
    private_dir(&mesh_dir);
    fs::write(mesh_dir.join(format!("{nickname}.chunks")), b"not a folder")
        .expect("a file in the place of the chunk folder");
}

/// The lock file that the setup took goes, so that the run refuses its claim.
fn take_the_lock_away(base: &Path, config: &EventLoopConfig, nickname: &Nickname) {
    let lock = daemon_lock_path(base, config.mesh_id(), nickname);
    fs::remove_file(&lock).expect("the lock file of the setup can be removed");
}

/// An in-process node: the case reaches its end state, and the child prints where it is.
async fn in_process(case: Case, base: &Path, nickname: &Nickname) {
    let config = setup(base, nickname).await;
    match case {
        Case::InProcessFailedStore => break_the_store(base, &config, nickname),
        Case::InProcessRefusedClaim => take_the_lock_away(base, &config, nickname),
        _ => {}
    }
    let node = Node::spawn(config, Idle, None);
    match case {
        Case::InProcessRunning => {
            let (running, answered) = oneshot::channel();
            node.send(running)
                .await
                .expect("the request reaches the loop");
            answered.await.expect("the loop of the node runs");
            println!("REACHED");
            signal_self();
            // The node stays: its loop runs when the signal comes.
            thread::sleep(Duration::from_secs(2));
            println!("SURVIVED");
            drop(node.leave().await);
        }
        Case::InProcessLeft => {
            let (running, answered) = oneshot::channel();
            node.send(running)
                .await
                .expect("the request reaches the loop");
            answered.await.expect("the loop of the node runs");
            node.leave().await.expect("the node leaves");
            println!("REACHED");
        }
        _ => {
            // A request that no loop answers: its channel closes when the run ends on its own. A
            // leave sent first would end the claim wait with a quit, before the failure.
            let (running, answered) = oneshot::channel();
            let sent = node.send(running).await;
            assert!(
                sent.is_err() || answered.await.is_err(),
                "the loop of a start that must fail answered"
            );
            let ended = node.leave().await;
            assert!(ended.is_err(), "the start must fail: {ended:?}");
            println!("REACHED");
        }
    }
}

/// A CLI run whose start fails before its loop.
async fn cli(case: Case, base: &Path, nickname: &Nickname) {
    let config = setup(base, nickname).await;
    if matches!(case, Case::CliFailedStore) {
        break_the_store(base, &config, nickname);
    } else {
        take_the_lock_away(base, &config, nickname);
    }
    let ended = Box::pin(run(config, Idle, None, None)).await;
    assert!(ended.is_err(), "the start must fail: {ended:?}");
    println!("REACHED");
}

fn signal_self() {
    let sent: ExitStatus = Command::new("kill")
        .args(["-TERM", &process::id().to_string()])
        .status()
        .expect("kill can be run");
    assert!(sent.success(), "kill could not signal this process");
}

fn run_child(case: Case, dir: &Path) {
    habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        2,
        async {
            let base = dir.join("run");
            private_dir(&base);
            let nickname = Nickname::try_new("member").expect("a nickname");
            if case.is_cli() {
                cli(case, &base, &nickname).await;
            } else {
                in_process(case, &base, &nickname).await;
            }
        },
    );
    if !matches!(case, Case::InProcessRunning) {
        signal_self();
        thread::sleep(Duration::from_secs(2));
        println!("SURVIVED");
    }
}

/// A new private folder under `/tmp`: the IPC socket of a run lives under it, and a unix socket
/// path is capped at 104 bytes on macOS.
fn new_dir() -> PathBuf {
    let base = PathBuf::from("/tmp");
    // `create_dir` refuses a path that exists, a symlink that another local user planted in the
    // shared `/tmp` included, and a random suffix makes the name unguessable.
    let dir = loop {
        let suffix: u32 = rand::random();
        let candidate = base.join(format!("habilis-sig-{}-{suffix:08x}", process::id()));
        match fs::create_dir(&candidate) {
            Ok(()) => break candidate,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("a private temp dir {}: {error}", candidate.display()),
        }
    };
    private_dir(&dir);
    dir
}

/// Run `case` in a child, or be that child. The child must end by SIGTERM, with its default action.
fn check(case: Case) {
    // For `read_to_string` on the pipe of the child.
    use std::io::Read as _;
    // For `ExitStatus::signal`, the signal that ended the child.
    use std::os::unix::process::ExitStatusExt as _;
    if env::var(CASE).as_deref() == Ok(case.name()) {
        let dir = env::var_os(DIR).expect("the folder of the child");
        run_child(case, &PathBuf::from(dir));
        return;
    }
    let dir = new_dir();
    let mut command = Command::new(env::current_exe().expect("the test binary"));
    command
        .args(["--exact", case.test(), "--nocapture", "--test-threads=1"])
        .env(CASE, case.name())
        .env(DIR, &dir);
    let mut child: Child = command
        .stdout(Stdio::piped())
        .spawn()
        .expect("run the test binary");
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().expect("the child can be polled") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child of {} did not end within 60 s", case.name());
        }
        thread::sleep(Duration::from_millis(50));
    };
    let mut stdout = String::new();
    if let Some(mut pipe) = child.stdout.take() {
        pipe.read_to_string(&mut stdout)
            .expect("the output of the child can be read");
    }
    fs::remove_dir_all(&dir).ok();
    assert!(
        stdout.contains("REACHED"),
        "the child of {} did not reach its end state (child {status}): {stdout}",
        case.name()
    );
    assert_eq!(
        status.signal(),
        Some(SIGTERM),
        "{}: SIGTERM must take its default action and end the process (child {status}): {stdout}",
        case.name()
    );
}

#[test]
fn sigterm_ends_the_process_while_an_in_process_node_runs() {
    check(Case::InProcessRunning);
}

#[test]
fn sigterm_ends_the_process_after_an_in_process_node_left() {
    check(Case::InProcessLeft);
}

#[test]
fn sigterm_ends_the_process_after_an_in_process_node_failed_on_its_store() {
    check(Case::InProcessFailedStore);
}

#[test]
fn sigterm_ends_the_process_after_an_in_process_node_was_refused_its_claim() {
    check(Case::InProcessRefusedClaim);
}

#[test]
fn sigterm_ends_the_process_after_a_cli_run_failed_on_its_store() {
    check(Case::CliFailedStore);
}

#[test]
fn sigterm_ends_the_process_after_a_cli_run_was_refused_its_claim() {
    check(Case::CliRefusedClaim);
}
