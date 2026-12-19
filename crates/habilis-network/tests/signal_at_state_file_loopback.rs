//! A daemon that gets a signal when its state file is made still takes the graceful shutdown, which
//! removes the file. A handler that is not in yet leaves the default action: the process ends and
//! the file of a dead process stays, a ghost pill on the statusline. The node runs in a child
//! process, because the default action, and the quit of a CLI daemon, end the process.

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
use habilis_network::runtime::state_file::StateFile;
use habilis_network::runtime::{SetupKind, SetupParams, run, setup_mesh};

/// The test binary runs this test again, in a process of its own, with the state folder in this
/// variable.
const CHILD: &str = "HABILIS_TEST_SIGNAL_AT_STATE_FILE_CHILD";

const NAME: &str = "a_signal_when_the_state_file_is_made_takes_the_graceful_shutdown";

/// Sends its own process a signal from the hook that seeds the state file.
struct SignalAtStateFile;

#[habilis_network::async_trait]
impl NodeApp for SignalAtStateFile {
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
impl NodeDriver for SignalAtStateFile {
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
        let sent: ExitStatus = Command::new("kill")
            .args(["-HUP", &process::id().to_string()])
            .status()
            .expect("kill can be run");
        assert!(sent.success(), "kill could not signal this process");
        // Block, so that the signal lands before the start goes on.
        thread::sleep(Duration::from_millis(200));
        println!("SIGNAL_SENT");
    }
}

fn private_dir(dir: &Path) {
    // For `Permissions::from_mode`: a setup refuses a folder that the group or the others can write.
    use std::os::unix::fs::PermissionsExt as _;
    fs::create_dir_all(dir).expect("a temp dir");
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("a private temp dir");
}

/// The child: a CLI daemon of a new mesh whose state file is `<dir>/member.json`. It exits the
/// process on its quit, so this never returns when the signal takes the graceful shutdown.
fn run_child(dir: &Path) {
    habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        2,
        async {
            let base = dir.join("run");
            private_dir(&base);
            let kind = SetupKind::Create {
                name: MeshName::try_new("signal-at-state-file").expect("a name"),
                config: MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
                advertise: None,
                password: None,
                invite_only: false,
            };
            let nickname = Nickname::try_new("member").expect("a nickname");
            let params: SetupParams = SetupParams::new(nickname, SilentSink::default())
                .runtime_base(base)
                .state_file(dir.join("member.json"));
            let config = setup_mesh(kind, params)
                .await
                .expect("the setup of the mesh");
            let ended = Box::pin(run(config, SignalAtStateFile, None, None)).await;
            // A `dhat-heap` build does not exit the process on a quit, so that dhat can write its
            // profile: there the graceful shutdown returns `Ok`.
            if cfg!(feature = "dhat-heap") && ended.is_ok() {
                return;
            }
            // A CLI quit exits the process, so a return is a start that failed or ended some other way.
            panic!("run returned instead of exiting on its quit: {ended:?}");
        },
    );
}

#[test]
fn a_signal_when_the_state_file_is_made_takes_the_graceful_shutdown() {
    // For `read_to_string` on the pipe of the child.
    use std::io::Read as _;
    if let Some(dir) = env::var_os(CHILD) {
        run_child(&PathBuf::from(dir));
        return;
    }
    // A short base: the IPC socket of the child lives under this directory, and a unix socket path is capped at 104 bytes
    // (`sun_path`) on macOS. Under `env::temp_dir()` (`/var/folders/..../T/`) with the long name that was 118 bytes: the bind failed
    // and the child exited with 101.
    let base = if cfg!(unix) {
        PathBuf::from("/tmp")
    } else {
        env::temp_dir()
    };
    // Created here, exclusively: `create_dir` refuses a path that exists, a symlink that another local user planted in the
    // shared `/tmp` included, and a random suffix makes the name unguessable. On a clash, another name.
    let dir = loop {
        let suffix: u32 = rand::random();
        let candidate = base.join(format!("habilis-sigsf-{}-{suffix:08x}", process::id()));
        match fs::create_dir(&candidate) {
            Ok(()) => break candidate,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("a private temp dir {}: {error}", candidate.display()),
        }
    };
    private_dir(&dir);
    let mut command = Command::new(env::current_exe().expect("the test binary"));
    command
        .args(["--exact", NAME, "--nocapture", "--test-threads=1"])
        .env(CHILD, &dir);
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
            panic!("the daemon did not end within 60 s of its signal");
        }
        thread::sleep(Duration::from_millis(50));
    };
    let mut stdout = String::new();
    if let Some(mut pipe) = child.stdout.take() {
        pipe.read_to_string(&mut stdout)
            .expect("the output of the child can be read");
    }
    let left = dir.join("member.json").exists();
    fs::remove_dir_all(&dir).ok();
    assert_eq!(
        status.code(),
        Some(0),
        "the signal did not take the graceful shutdown (child {status})"
    );
    assert!(
        stdout.contains("SIGNAL_SENT"),
        "the daemon reached no state file, so no signal was sent: {stdout}"
    );
    assert!(!left, "the graceful shutdown removes the state file");
}
