//! A CLI daemon whose control socket path does not fit in `sun_path` must stop with an error that
//! names the path, its length and the limit. It must not join the mesh and serve with no socket:
//! a client that cannot reach the socket sees a node that is up and cannot be told anything.

#![cfg(all(unix, feature = "host"))]

use std::path::{Path, PathBuf};
use std::time::Duration;
use std::{fs, io, process};
use tokio::time;

use habilis_network::embed::{
    AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver, SilentSink,
};
use habilis_network::protocol::messages::Authored;
use habilis_network::protocol::{MeshConfig, MeshName, Nickname};
use habilis_network::runtime::{SetupKind, SetupParams, run, setup_mesh};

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

/// A private base below `/tmp` whose socket path is longer than any `sun_path`: 130 bytes.
fn long_base() -> PathBuf {
    use std::os::unix::fs::PermissionsExt as _;
    // `<base>/<16 bytes of the mesh id>/<nick>.ipc.sock` with the nickname `member`.
    const ABOVE_BASE: usize = 1 + 16 + 1 + "member.ipc.sock".len();
    const SOCKET_PATH: usize = 130;
    let prefix = format!("/tmp/habilis-ipcl-{}-", process::id());
    let pad = SOCKET_PATH - ABOVE_BASE - prefix.len();
    let base = Path::new(&format!("{prefix}{}", "x".repeat(pad))).to_path_buf();
    match fs::create_dir(&base) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => panic!("a temp base {}: {error}", base.display()),
    }
    fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).expect("a private base");
    base
}

#[test]
fn a_cli_daemon_with_a_socket_path_over_the_limit_stops_with_the_limit_in_the_error() {
    let base = long_base();
    let cleanup = base.clone();
    let outcome = habilis_network_test_tracing::run_multi_thread(
        habilis_network_test_tracing::init(),
        2,
        async move {
            let kind = SetupKind::Create {
                name: MeshName::try_new("ipc-path-limit").expect("a name"),
                config: MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
                advertise: None,
                password: None,
                invite_only: false,
            };
            let nickname = Nickname::try_new("member").expect("a nickname");
            let params: SetupParams =
                SetupParams::new(nickname, SilentSink::default()).runtime_base(base);
            let config = setup_mesh(kind, params)
                .await
                .expect("the setup of the mesh");
            time::timeout(
                Duration::from_secs(20),
                Box::pin(run(config, Idle, None, None)),
            )
            .await
        },
    );
    fs::remove_dir_all(&cleanup).ok();

    let ended = outcome.expect("the daemon stops at once; it does not join with no socket");
    let error = ended.expect_err("a socket path over the limit ends the run with an error");
    let text = format!("{error:?}");
    assert!(
        text.contains("bytes") && text.contains("limit of"),
        "the error names the path length and the limit: {text}"
    );
}
