//! A start that fails on its chunk store leaves the termination signals as it found them. A handler
//! that a start registered stays for the rest of the process (tokio does not restore the default
//! action), so an embedder that goes on after the failure would no longer end on SIGTERM. The chunk
//! store opens before the handlers, so its failure registers none, and the failed start still
//! removes what an unclean run left at its default path. The node runs in a child process, because
//! the default action of the signal ends the process.

#![cfg(all(unix, feature = "host"))]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use std::{env, fs, process, thread};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, SilentSink,
};
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{MeshConfig, MeshName, Nickname};
use habilis_network::runtime::{SetupKind, SetupParams, run, setup_mesh};
use habilis_network::util;

/// The test binary runs this test again, in a process of its own, with the state folder in this
/// variable.
const CHILD: &str = "HABILIS_TEST_SIGNAL_AFTER_FAILED_START_CHILD";

const NAME: &str = "a_start_whose_chunk_store_does_not_open_leaves_sigterm_to_its_default";

/// SIGTERM, as the status of a process that it ended reports it.
const SIGTERM: i32 = 15;

/// A node that does nothing: the start fails before its loop.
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
}

fn private_dir(dir: &Path) {
    // For `Permissions::from_mode`: a setup refuses a folder that the group or the others can write.
    use std::os::unix::fs::PermissionsExt as _;
    fs::create_dir_all(dir).expect("a temp dir");
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("a private temp dir");
}

/// The child: a CLI daemon of a new mesh whose chunk folder is a file, so its store does not open.
/// After the failed start it sends its own process SIGTERM. With the default action the process
/// ends there; a handler that the failed start left would catch it, and the child goes on.
fn run_child(dir: &Path) {
    habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        2,
        async {
            let base = dir.join("run");
            private_dir(&base);
            let kind = SetupKind::Create {
                name: MeshName::try_new("signal-after-failed-start").expect("a name"),
                config: MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
                advertise: None,
                password: None,
                invite_only: false,
            };
            let nickname = Nickname::try_new("member").expect("a nickname");
            let params: SetupParams = SetupParams::new(nickname.clone(), SilentSink::default())
                .runtime_base(base.clone());
            let config = setup_mesh(kind, params)
                .await
                .expect("the setup of the mesh");
            let mesh_dir = util::mesh_runtime_dir(&base, config.mesh_id().as_str());
            private_dir(&mesh_dir);
            fs::write(mesh_dir.join(format!("{nickname}.chunks")), b"not a folder")
                .expect("a file in the place of the chunk folder");
            // What an unclean run of the same nickname left at the default path. A failed start
            // drops its state file, and the drop removes them.
            let leftovers: Vec<PathBuf> = ["state.json", "state.key", "state.run"]
                .iter()
                .map(|extension| mesh_dir.join(format!("{nickname}.{extension}")))
                .collect();
            for leftover in &leftovers {
                fs::write(leftover, b"{}").expect("a leftover of an unclean run");
            }
            let ended = Box::pin(run(config, Idle, None, None)).await;
            assert!(
                ended.is_err(),
                "the start must fail on its chunk store: {ended:?}"
            );
            println!("START_FAILED");
            let left: Vec<&PathBuf> = leftovers.iter().filter(|path| path.exists()).collect();
            if left.is_empty() {
                println!("LEFTOVERS_REMOVED");
            } else {
                println!("LEFTOVERS_KEPT {left:?}");
            }
        },
    );
    let sent: ExitStatus = Command::new("kill")
        .args(["-TERM", &process::id().to_string()])
        .status()
        .expect("kill can be run");
    assert!(sent.success(), "kill could not signal this process");
    thread::sleep(Duration::from_secs(2));
    println!("SURVIVED");
}

#[test]
fn a_start_whose_chunk_store_does_not_open_leaves_sigterm_to_its_default() {
    // For `read_to_string` on the pipe of the child.
    use std::io::Read as _;
    // For `ExitStatus::signal`, the signal that ended the child.
    use std::os::unix::process::ExitStatusExt as _;
    if let Some(dir) = env::var_os(CHILD) {
        run_child(&PathBuf::from(dir));
        return;
    }
    let dir = env::temp_dir().join(format!(
        "habilis-signal-after-failed-start-{}",
        process::id()
    ));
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
            panic!("the child did not end within 60 s");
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
        stdout.contains("START_FAILED"),
        "the start did not fail on its chunk store: {stdout}"
    );
    assert!(
        stdout.contains("LEFTOVERS_REMOVED"),
        "a failed start removes what an unclean run left at its default path: {stdout}"
    );
    assert_eq!(
        status.signal(),
        Some(SIGTERM),
        "SIGTERM after a failed start must end the process (child {status}): {stdout}"
    );
}
