//! The exit of a CLI daemon waits for the replies of the IPC commands that it took, for a bounded
//! time. The node runs in a child process, because the quit of a CLI daemon ends the process.

#![cfg(all(unix, feature = "host"))]

use std::io::{BufRead as _, BufReader, Read, Write as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};
use std::{env, fs, process, thread};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, IpcRequest, NodeApp, NodeDriver, SilentSink,
};
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{MeshConfig, MeshName, Nickname};
use habilis_network::runtime::{SetupKind, SetupParams, run, setup_mesh};

/// The test binary runs a test again, in a process of its own, with the state folder in this
/// variable.
const CHILD: &str = "HABILIS_TEST_REPLY_BEFORE_EXIT_CHILD";
/// More than a socket holds, so the daemon is still writing while the client does not read.
const REPLY_BYTES: usize = 8 * 1024 * 1024;

/// Answers each IPC command with [`REPLY_BYTES`] bytes.
struct Answering;

#[habilis_network::async_trait]
impl NodeApp for Answering {
    fn classify(&self, _message: &Authored) -> AppClass {
        AppClass::NONE
    }

    async fn on_app_frame(
        &mut self,
        _frame: InboundApp<'_>,
        _state: &mut EventLoopState,
        _context: &HandlerCtx<'_>,
    ) -> bool {
        false
    }
}

#[habilis_network::async_trait]
impl NodeDriver for Answering {
    type Session = ();
    type Http = ();
    type Ipc = serde_json::Value;

    async fn handle_session(
        &mut self,
        (): Self::Session,
        _state: &mut EventLoopState,
        _context: &HandlerCtx<'_>,
    ) -> bool {
        false
    }

    async fn on_startup(&mut self, _state: &mut EventLoopState, _context: &HandlerCtx<'_>) {
        println!("\nREADY");
    }

    async fn on_shutdown(&mut self, _state: &mut EventLoopState, _context: &HandlerCtx<'_>) {
        println!("\nLEAVING");
    }

    async fn handle_ipc(
        &mut self,
        request: IpcRequest<'_, Self::Ipc>,
        _state: &mut EventLoopState,
        _context: &HandlerCtx<'_>,
    ) -> bool {
        // A client that is gone takes no answer.
        drop(request.response.send("x".repeat(REPLY_BYTES)));
        println!("\nANSWERED");
        false
    }
}

async fn child_daemon(dir: PathBuf) {
    let base = dir.join("run");
    private_dir(&base);
    let kind = SetupKind::Create {
        name: MeshName::try_new("reply-exit").expect("a name"),
        config: MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
        advertise: None,
        password: None,
        invite_only: false,
    };
    let nickname = Nickname::try_new("member").expect("a nickname");
    let params: SetupParams = SetupParams::new(nickname, SilentSink::default()).runtime_base(base);
    let config = setup_mesh(kind, params)
        .await
        .expect("the setup of the mesh");
    let ended = Box::pin(run(config, Answering, None, None)).await;
    panic!("the quit of a CLI daemon ends the process, but run returned {ended:?}");
}

/// The child that runs inside [`Daemon::start`] never returns from here.
fn be_the_child_if_asked() {
    if let Some(dir) = env::var_os(CHILD) {
        habilis_network_test_tracing::run_multi_thread(
            habilis_network_test_tracing::init(),
            2,
            child_daemon(PathBuf::from(dir)),
        );
    }
}

fn private_dir(dir: &Path) {
    // For `Permissions::from_mode`: a setup refuses a folder that the group or the others can write.
    use std::os::unix::fs::PermissionsExt as _;
    fs::create_dir_all(dir).expect("a temp dir");
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("a private temp dir");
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

/// A child daemon that dies with its test.
struct Daemon {
    child: Child,
    dir: PathBuf,
    lines: mpsc::Receiver<String>,
}

impl Daemon {
    fn start(test: &str, number: u8) -> Self {
        // Short, and not below `temp_dir`: the IPC socket below it must fit the 104 bytes that
        // macOS gives a socket name.
        let dir = PathBuf::from("/tmp").join(format!("hnre-{}-{number}", process::id()));
        private_dir(&dir);
        let mut command = Command::new(env::current_exe().expect("the test binary"));
        command
            .args(["--exact", test, "--nocapture", "--test-threads=1"])
            .env(CHILD, &dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("run the test binary");
        let (line_sender, lines) = mpsc::channel();
        forward_lines(child.stdout.take().expect("a pipe"), line_sender.clone());
        forward_lines(child.stderr.take().expect("a pipe"), line_sender);
        let daemon = Self { child, dir, lines };
        daemon.wait_for_line("READY");
        daemon
    }

    fn wait_for_line(&self, mark: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let line = self
                .lines
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("the child never said {mark}: {error}"));
            if line.contains(mark) {
                return;
            }
        }
    }

    fn connect(&self) -> UnixStream {
        let folders = fs::read_dir(self.dir.join("run")).expect("the runtime base");
        for folder in folders.flatten() {
            let socket = folder.path().join("member.ipc.sock");
            if socket.exists() {
                return UnixStream::connect(socket).expect("the daemon takes a connection");
            }
        }
        panic!("the daemon has no socket");
    }

    /// A connection whose command the daemon has answered, with no byte of the reply read.
    fn send_command(&self) -> UnixStream {
        let mut stream = self.connect();
        stream.write_all(b"{}\n").expect("send the command");
        self.wait_for_line("ANSWERED");
        stream
    }

    fn terminate(&self) {
        let pid = self.child.id().to_string();
        let mut kill = Command::new("kill");
        kill.args(["-TERM", &pid]);
        let sent = kill.status().expect("kill can be run");
        assert!(sent.success(), "kill could not signal the child");
    }

    /// Terminates the daemon and gives the time that it took to end.
    fn leave(&mut self) -> Duration {
        let asked = Instant::now();
        self.terminate();
        while self
            .child
            .try_wait()
            .expect("the child can be polled")
            .is_none()
        {
            assert!(
                asked.elapsed() < Duration::from_secs(60),
                "the daemon never ended"
            );
            thread::sleep(Duration::from_millis(10));
        }
        asked.elapsed()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
        drop(fs::remove_dir_all(&self.dir));
    }
}

#[test]
fn a_reply_that_is_being_written_when_the_daemon_leaves_arrives_whole() {
    be_the_child_if_asked();
    let daemon = Daemon::start(
        "a_reply_that_is_being_written_when_the_daemon_leaves_arrives_whole",
        0,
    );
    let mut stream = daemon.send_command();
    daemon.terminate();
    // Past the propagation wait of the `Left` (500 ms), and inside the bound of the reply (1 s).
    thread::sleep(Duration::from_millis(900));

    let mut reply = Vec::new();
    stream.read_to_end(&mut reply).expect("read the reply");

    assert_eq!(reply.len(), REPLY_BYTES + 1, "the reply and its newline");
}

#[test]
fn a_client_that_never_reads_holds_the_exit_for_the_bound_only() {
    be_the_child_if_asked();
    let mut daemon = Daemon::start(
        "a_client_that_never_reads_holds_the_exit_for_the_bound_only",
        1,
    );
    let _stream = daemon.send_command();

    let took = daemon.leave();

    // The `Left` wait and the bound, and well under the 10 s of the write deadline and the 5 s
    // limit of the exit.
    assert!(
        took >= Duration::from_millis(1400) && took < Duration::from_secs(4),
        "the daemon ended after {took:?}"
    );
}

#[test]
fn an_idle_connection_does_not_delay_the_exit() {
    be_the_child_if_asked();
    let mut daemon = Daemon::start("an_idle_connection_does_not_delay_the_exit", 2);
    let _idle = daemon.connect();

    let took = daemon.leave();

    // The `Left` wait and the bound of a reply make 1.5 s.
    assert!(
        took < Duration::from_millis(1400),
        "the daemon ended after {took:?}"
    );
}

/// The loop takes no command once it leaves, so such a command waits in the channel of the loop.
#[test]
fn a_command_that_the_leave_does_not_take_gets_its_reply() {
    be_the_child_if_asked();
    let daemon = Daemon::start("a_command_that_the_leave_does_not_take_gets_its_reply", 3);
    daemon.terminate();
    daemon.wait_for_line("LEAVING");
    let mut stream = daemon.connect();
    stream.write_all(b"{}\n").expect("send the command");

    let mut reply = String::new();
    stream.read_to_string(&mut reply).expect("read the reply");

    assert!(reply.contains("response channel dropped"), "{reply:?}");
}
