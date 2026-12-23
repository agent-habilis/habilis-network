//! A run that a newer run of its member supersedes stays until its app quits, and a start beside it is refused at
//! once. When the app quits, the run ends and says so in its key lock, so that a new start on its state file waits
//! for it. Its end does not take the graceful shutdown, so this test pins the line on that path.

#![cfg(all(unix, feature = "host", feature = "iroh-test-utils"))]

use std::path::{Path, PathBuf};
use std::time::Duration;
use std::{fs, process};

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, NodeEvent, NodeSink,
};
use habilis_network::membership;
use habilis_network::net::Bind;
use habilis_network::protocol::Nickname;
use habilis_network::protocol::messages::Authored;
use habilis_network::runtime::{Node, SetupKind, SetupParams, SignalHandling, setup_mesh};
use tokio::sync::mpsc;
use tokio::time;

/// How long the two runs may take to meet. It only bounds a test that hangs.
const MEET_BOUND: Duration = Duration::from_mins(1);

struct NoApp;

#[habilis_network::async_trait]
impl NodeApp for NoApp {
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
impl NodeDriver for NoApp {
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

/// Reports the `Superseded` event of a run.
struct Superseded(mpsc::UnboundedSender<()>);

impl NodeSink for Superseded {
    fn emit(&self, event: NodeEvent) {
        if matches!(event, NodeEvent::Superseded { .. }) {
            // The test stopped listening: it has what it waited for.
            let _ = self.0.send(());
        }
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

/// One run of the member `member` whose state file is `<dir>/member.json`.
async fn start(
    kind: SetupKind,
    dir: &Path,
    superseded: mpsc::UnboundedSender<()>,
) -> (Node<NoApp>, String) {
    let base = dir.join("run");
    private_dir(&base);
    let nickname = Nickname::try_new("member").expect("a nickname");
    let params: SetupParams = SetupParams::new(nickname, Superseded(superseded))
        .runtime_base(base)
        .state_file(dir.join("member.json"));
    let config = setup_mesh(kind, params).await.expect("the setup of a run");
    let node = Node::spawn(config, NoApp, None, SignalHandling::Leave);
    let mesh = node.mesh_id().to_string();
    (node, mesh)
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
        // A short base, as a unix socket path is capped at 104 bytes on macOS.
        let folder =
            TestFolder(PathBuf::from("/tmp").join(format!("habilis-superseded-{}", process::id())));
        drop(fs::remove_dir_all(&folder.0));
        let (old, new) = (folder.0.join("old"), folder.0.join("new"));
        private_dir(&old);
        private_dir(&new);

        let loopback = membership::JoinOptions::default().bind(Bind::Loopback);
        let (create, _) = membership::resolve_kind(&loopback, None).expect("a new mesh");
        let (superseded_tx, mut superseded_rx) = mpsc::unbounded_channel();
        let (old_run, mesh) = start(create, &old, superseded_tx).await;

        // The same member: a copy of the key and of the run counter of the first run.
        for file in ["member.key", "member.run"] {
            fs::copy(old.join(file), new.join(file)).expect("a copy of the first run's file");
        }
        let same_mesh = loopback.mesh(Some(mesh));
        let (join, _) = membership::resolve_kind(&same_mesh, None).expect("the mesh id");
        let (new_tx, _new_rx) = mpsc::unbounded_channel();
        let (new_run, _) = start(join, &new, new_tx).await;

        time::timeout(MEET_BOUND, superseded_rx.recv())
            .await
            .expect("the first run is superseded")
            .expect("the sink of the first run lives");
        let said_while_it_stayed = says_it_ends(&old);
        old_run.leave().await.expect("the superseded run ends");
        let said_at_its_end = says_it_ends(&old);
        new_run.leave().await.expect("the newer run ends");

        assert!(
            !said_while_it_stayed,
            "a superseded run that stays said that it ends"
        );
        assert!(said_at_its_end, "a superseded run ended and did not say so");
    });
}
