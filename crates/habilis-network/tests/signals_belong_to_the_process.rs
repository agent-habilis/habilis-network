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
use std::process::{Child, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::mpsc;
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
use tokio::time::timeout;

/// The test binary runs a case again, in a process of its own: this variable names its test, and
/// [`DIR`] its folder.
const CASE: &str = "HABILIS_TEST_SIGNALS_CASE";

/// The folder of the child.
const DIR: &str = "HABILIS_TEST_SIGNALS_DIR";

/// SIGTERM, as the status of a process that it ended reports it.
const SIGTERM: i32 = 15;

/// The longest that the child waits for the end of a run that must fail: more than the cap of the
/// locks folder (30 s) and the bounds of the close (8 s and 4 s with the default tuning, which the
/// child has) together, and less than the limit of the parent.
const FAILED_RUN_ENDS_WITHIN: Duration = Duration::from_secs(45);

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

/// How a run fails before its loop.
#[derive(Clone, Copy, Debug)]
enum Failure {
    /// The chunk store does not open.
    Store,
    /// The lock file is gone since the setup, so the claim is refused.
    Claim,
}

/// What the child does before it signals itself.
#[derive(Clone, Copy, Debug)]
enum Case {
    /// An in-process node whose loop runs.
    Running,
    /// An in-process node that left.
    Left,
    /// An in-process node whose start fails.
    InProcessFailed(Failure),
    /// A CLI run whose start fails.
    CliFailed(Failure),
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

/// The run of `config` fails before its loop, as `failure` says.
fn make_fail(failure: Failure, base: &Path, config: &EventLoopConfig, nickname: &Nickname) {
    match failure {
        Failure::Store => break_the_store(base, config, nickname),
        Failure::Claim => take_the_lock_away(base, config, nickname),
    }
}

/// An in-process node whose loop answers a request: the loop runs.
async fn running_node(base: &Path, nickname: &Nickname) -> Node<Idle> {
    let node = Node::spawn(setup(base, nickname).await, Idle, None);
    let (running, answered) = oneshot::channel();
    node.send(running)
        .await
        .expect("the request reaches the loop");
    answered.await.expect("the loop of the node runs");
    node
}

/// An in-process node whose start fails, once its run has ended on its own.
async fn failed_node(failure: Failure, base: &Path, nickname: &Nickname) {
    let config = setup(base, nickname).await;
    make_fail(failure, base, &config, nickname);
    let node = Node::spawn(config, Idle, None);
    // A request that no loop answers: its channel closes when the run ends on its own. A leave
    // sent first would end the claim wait with a quit, before the failure.
    let (running, answered) = oneshot::channel();
    let sent = node.send(running).await;
    let answer = timeout(FAILED_RUN_ENDS_WITHIN, answered)
        .await
        .expect("the failed run did not return: the child waits for it, before its signal");
    assert!(
        sent.is_err() || answer.is_err(),
        "the loop of a start that must fail answered"
    );
    let ended = node.leave().await;
    assert!(ended.is_err(), "the start must fail: {ended:?}");
}

/// A CLI run whose start fails before its loop.
async fn failed_cli_run(failure: Failure, base: &Path, nickname: &Nickname) {
    let config = setup(base, nickname).await;
    make_fail(failure, base, &config, nickname);
    let ended = Box::pin(run(config, Idle, None, None)).await;
    assert!(ended.is_err(), "the start must fail: {ended:?}");
}

fn signal_self() {
    let sent: ExitStatus = Command::new("kill")
        .args(["-TERM", &process::id().to_string()])
        .status()
        .expect("kill can be run");
    assert!(sent.success(), "kill could not signal this process");
}

/// The child: reach the end state of `case`, then signal this process. A child that survives the
/// signal prints `SURVIVED`.
fn run_child(case: Case, dir: &Path) {
    habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        2,
        async {
            let base = dir.join("run");
            private_dir(&base);
            let nickname = Nickname::try_new("member").expect("a nickname");
            match case {
                Case::Running => {
                    let node = running_node(&base, &nickname).await;
                    println!("REACHED");
                    signal_self();
                    // The node stays: its loop runs when the signal comes.
                    thread::sleep(Duration::from_secs(2));
                    println!("SURVIVED");
                    drop(node.leave().await);
                    return;
                }
                Case::Left => {
                    let node = running_node(&base, &nickname).await;
                    node.leave().await.expect("the node leaves");
                }
                Case::InProcessFailed(failure) => failed_node(failure, &base, &nickname).await,
                Case::CliFailed(failure) => failed_cli_run(failure, &base, &nickname).await,
            }
            println!("REACHED");
            signal_self();
        },
    );
    thread::sleep(Duration::from_secs(2));
    println!("SURVIVED");
}

/// A new private folder under `/tmp`: the IPC socket of a run lives under it, and a unix socket
/// path is capped at 104 bytes on macOS.
fn private_temp_dir() -> PathBuf {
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

/// The threads of the process `pid` and their stacks, from `sample` of macOS, cut to a size that a
/// panic message can hold. Another system has no such program, and the text says so.
fn stacks_of(pid: u32) -> String {
    let id = pid.to_string();
    let sampled = Command::new("sample")
        .args([id.as_str(), "2", "-mayDie"])
        .output();
    let report = match sampled {
        Ok(done) => String::from_utf8_lossy(&done.stdout).into_owned(),
        Err(error) => return format!("no stacks: {error}"),
    };
    let graph = report
        .find("Call graph:")
        .map_or(report.as_str(), |start| &report[start..]);
    let graph = graph
        .split_once("Binary Images:")
        .map_or(graph, |(stacks, _)| stacks);
    let mut short = String::new();
    let first_lines = graph.lines().take(200);
    for line in first_lines {
        short.extend(line.chars().take(200));
        short.push('\n');
    }
    short
}

/// Each path under `dir`, so that a child that did not end shows how far its run came.
fn files_under(dir: &Path) -> String {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) => return format!("{}: {error}\n", dir.display()),
    };
    let mut list = String::new();
    let paths = entries.flatten().map(|entry| entry.path());
    for path in paths {
        list.push_str(&path.display().to_string());
        list.push('\n');
        if path.is_dir() {
            list.push_str(&files_under(&path));
        }
    }
    list
}

/// What a dead child wrote to `pipe`. A process that the child started can hold the pipe open, so
/// the wait for more has a limit.
fn written_to(mut pipe: ChildStdout) -> String {
    // For `read` on the pipe.
    use std::io::Read as _;
    let (sender, chunks) = mpsc::channel();
    thread::spawn(move || {
        let mut chunk = [0; 4096];
        while let Ok(read @ 1..) = pipe.read(&mut chunk) {
            if sender.send(chunk[..read].to_vec()).is_err() {
                break;
            }
        }
    });
    let mut bytes = Vec::new();
    while let Ok(more) = chunks.recv_timeout(Duration::from_secs(1)) {
        bytes.extend(more);
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Run `case` in a child, or be that child: the test named `name`. The child must end by SIGTERM,
/// with its default action.
fn check(name: &str, case: Case) {
    // For `read_to_string` on the pipe of the child.
    use std::io::Read as _;
    // For `ExitStatus::signal`, the signal that ended the child.
    use std::os::unix::process::ExitStatusExt as _;
    if env::var(CASE).as_deref() == Ok(name) {
        let dir = env::var_os(DIR).expect("the folder of the child");
        run_child(case, &PathBuf::from(dir));
        return;
    }
    let dir = private_temp_dir();
    let mut command = Command::new(env::current_exe().expect("the test binary"));
    command
        .args(["--exact", name, "--nocapture", "--test-threads=1"])
        .env(CASE, name)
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
            let stacks = stacks_of(child.id());
            let _ = child.kill();
            let _ = child.wait();
            let written = child.stdout.take().map(written_to).unwrap_or_default();
            let reached = written.contains("REACHED");
            let files = files_under(&dir);
            panic!(
                "the child of {name} did not end within 60 s (reached its end state: {reached})\n\
                 --- its folder\n{files}--- its stacks\n{stacks}\n--- its stdout\n{written}"
            );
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
        "the child of {name} did not reach its end state (child {status}): {stdout}"
    );
    assert_eq!(
        status.signal(),
        Some(SIGTERM),
        "{name}: SIGTERM must take its default action and end the process (child {status}): {stdout}"
    );
}

#[test]
fn sigterm_ends_the_process_while_an_in_process_node_runs() {
    check(
        "sigterm_ends_the_process_while_an_in_process_node_runs",
        Case::Running,
    );
}

#[test]
fn sigterm_ends_the_process_after_an_in_process_node_left() {
    check(
        "sigterm_ends_the_process_after_an_in_process_node_left",
        Case::Left,
    );
}

#[test]
fn sigterm_ends_the_process_after_an_in_process_node_failed_on_its_store() {
    check(
        "sigterm_ends_the_process_after_an_in_process_node_failed_on_its_store",
        Case::InProcessFailed(Failure::Store),
    );
}

#[test]
fn sigterm_ends_the_process_after_an_in_process_node_was_refused_its_claim() {
    check(
        "sigterm_ends_the_process_after_an_in_process_node_was_refused_its_claim",
        Case::InProcessFailed(Failure::Claim),
    );
}

#[test]
fn sigterm_ends_the_process_after_a_cli_run_failed_on_its_store() {
    check(
        "sigterm_ends_the_process_after_a_cli_run_failed_on_its_store",
        Case::CliFailed(Failure::Store),
    );
}

#[test]
fn sigterm_ends_the_process_after_a_cli_run_was_refused_its_claim() {
    check(
        "sigterm_ends_the_process_after_a_cli_run_was_refused_its_claim",
        Case::CliFailed(Failure::Claim),
    );
}
