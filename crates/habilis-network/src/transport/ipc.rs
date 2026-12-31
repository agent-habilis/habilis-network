mod addressed;
pub use addressed::Addressed;
mod client;
pub use client::{active_socket_paths, daemon_answers, send, send_to_path};
mod ipc_error;
pub use ipc_error::IpcError;
mod json_reply;
pub use json_reply::{json_ack, json_error, json_ok_msg};
mod listener;
pub(crate) use listener::{bind, serve, socket_path};
mod no_daemon;
pub use no_daemon::NoDaemon;
mod reply_gate;
pub(crate) use reply_gate::ReplyGate;
mod unsafe_runtime_base;
pub use unsafe_runtime_base::UnsafeRuntimeBase;

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::{Addressed, ReplyGate, client, json_reply, listener};
    use crate::protocol::{MeshId, Nickname};
    use crate::transport::IpcMessage;
    use tokio::sync::mpsc;

    use crate::gossip::event;
    use crate::util;
    use crate::util::tuning;
    use std::time::Duration;
    use std::{fs, path, process, sync};
    use tokio::time;
    /// A minimal mesh-addressed command standing in for the app's real
    /// `IpcCommand` (which lives app-side): exercises the engine's generic
    /// socket framing without naming any application type.
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(tag = "command")]
    enum TestCommand {
        #[serde(rename = "msg")]
        Msg { mesh: MeshId, body: String },
        #[serde(rename = "ping")]
        Ping { mesh: MeshId },
    }

    impl Addressed for TestCommand {
        fn mesh_id(&self) -> Option<&MeshId> {
            match self {
                TestCommand::Msg { mesh, .. } | TestCommand::Ping { mesh } => Some(mesh),
            }
        }
    }

    // ── pure functions ─────────────────────────────────────────────

    #[test]
    fn json_ok_is_valid_json() {
        let _guard = ::habilis_network_test_tracing::init();
        let json = json_reply::json_ok("abc-123");
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("the json the ipc reply writes parses");
        assert_eq!(
            parsed["ok"], true,
            "a json ok reply is an object with ok true"
        );
        assert_eq!(parsed["id"], "abc-123", "a json ok reply carries the id");
    }

    #[test]
    fn json_error_is_valid_json() {
        let _guard = ::habilis_network_test_tracing::init();
        let json = json_reply::json_error("something broke");
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("the json the ipc reply writes parses");
        assert_eq!(
            parsed["ok"], false,
            "a json error reply is an object with ok false"
        );
        assert_eq!(
            parsed["error"], "something broke",
            "a json error reply carries the error text"
        );
    }

    #[test]
    fn json_ok_escapes_special_chars() {
        let _guard = ::habilis_network_test_tracing::init();
        let json = json_reply::json_ok(r#"id"with"quotes"#);
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("the json the ipc reply writes parses");
        assert_eq!(
            parsed["id"], r#"id"with"quotes"#,
            "an id with quotes is escaped in a json ok reply"
        );
    }

    #[test]
    fn json_error_escapes_special_chars() {
        let _guard = ::habilis_network_test_tracing::init();
        let json = json_reply::json_error(r#"error: "bad input""#);
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("the json the ipc reply writes parses");
        assert_eq!(
            parsed["error"], r#"error: "bad input""#,
            "an error with quotes is escaped in a json error reply"
        );
    }

    /// A base of this suite's own, so a test that binds a real socket can never
    /// collide with (or be found by) a daemon running under a product's base.
    fn test_base() -> path::PathBuf {
        util::runtime_base("habilis-network-ipc-test")
    }

    /// The mesh folder of a test under the shared base, removed with its socket when the test ends, also when an
    /// assert fails. The mesh id of each test holds its name and the pid, so no other test uses the folder.
    struct MeshFolder(path::PathBuf);

    impl MeshFolder {
        fn of(mesh: &MeshId) -> Self {
            Self(util::mesh_runtime_dir(&test_base(), mesh.as_str()))
        }
    }

    impl Drop for MeshFolder {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    #[test]
    fn socket_path_format() {
        let _guard = ::habilis_network_test_tracing::init();
        let mesh = MeshId::from("abcdefghijkmnpqr");
        let base = test_base();
        let path = listener::socket_path(&base, &mesh, &Nickname::from("my-nick"));
        assert!(
            path.starts_with(&*base.to_string_lossy()),
            "the socket path starts in the base directory"
        );
        assert!(
            path.ends_with("/my-nick.ipc.sock"),
            "the socket path ends with the nickname socket name"
        );
        assert!(
            path.contains(&util::mesh_prefix(mesh.as_str())),
            "the socket path carries the mesh prefix"
        );
    }

    // ── property-based tests ───────────────────────────────────────

    mod prop {
        use arbitrary::{Result, Unstructured};
        use habilis_network_property::{Property, collection, text};

        use crate::protocol::MeshId;
        use crate::transport::ipc::json_reply;
        use crate::util;

        /// The characters that JSON escapes.
        const ESCAPED: &str = "\"\\/\n\r\t";
        const BASE58: &str = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

        fn printable(input: &mut Unstructured<'_>) -> Result<String> {
            let bytes: Vec<u8> =
                collection(input, 0..=199, |input| input.int_in_range(0x20_u8..=0x7d))?;
            Ok(bytes.into_iter().map(char::from).collect())
        }

        fn mesh(input: &mut Unstructured<'_>) -> Result<MeshId> {
            Ok(MeshId::from(text(input, 4..=24, BASE58)?.as_str()))
        }

        fn parsed(json: &str) -> serde_json::Value {
            serde_json::from_str(json).expect("the json the ipc reply writes parses")
        }

        fn assert_ok_reply(id: &str) {
            let reply = parsed(&json_reply::json_ok(id));
            assert_eq!(reply["ok"], true, "{id:?}");
            assert_eq!(reply["id"], id, "the id of the reply");
        }

        fn assert_error_reply(message: &str) {
            let reply = parsed(&json_reply::json_error(message));
            assert_eq!(reply["ok"], false, "{message:?}");
            assert_eq!(reply["error"], message, "the error of the reply");
        }

        // ── JSON response validity ────────────────────────────

        #[test]
        fn prop_json_ok_always_valid() {
            let _guard = ::habilis_network_test_tracing::init();
            Property::new(256).check(|input| {
                assert_ok_reply(&printable(input)?);
                Ok(())
            });
        }

        #[test]
        fn prop_json_error_always_valid() {
            let _guard = ::habilis_network_test_tracing::init();
            Property::new(256).check(|input| {
                assert_error_reply(&printable(input)?);
                Ok(())
            });
        }

        // ── Injection safety ──────────────────────────────────

        #[test]
        fn prop_json_ok_injection_safe() {
            let _guard = ::habilis_network_test_tracing::init();
            Property::new(128).check(|input| {
                assert_ok_reply(&text(input, 1..=50, ESCAPED)?);
                Ok(())
            });
        }

        #[test]
        fn prop_json_error_injection_safe() {
            let _guard = ::habilis_network_test_tracing::init();
            Property::new(128).check(|input| {
                assert_error_reply(&text(input, 1..=50, ESCAPED)?);
                Ok(())
            });
        }

        // ── Socket prefix ─────────────────────────────────────

        #[test]
        fn prop_mesh_prefix_max_16_chars() {
            let _guard = ::habilis_network_test_tracing::init();
            Property::new(64).check(|input| {
                let prefix = util::mesh_prefix(mesh(input)?.as_str());
                assert!(prefix.chars().count() <= 16, "{prefix}");
                Ok(())
            });
        }

        #[test]
        fn prop_mesh_prefix_is_prefix_of_input() {
            let _guard = ::habilis_network_test_tracing::init();
            Property::new(64).check(|input| {
                let mesh = mesh(input)?;
                let prefix = util::mesh_prefix(mesh.as_str());
                assert!(mesh.as_str().starts_with(&prefix), "{prefix}");
                Ok(())
            });
        }
    }

    // ── IPC round-trip via local socket ────────────────────────────

    /// Answer exactly one inbound command, then return. Split out of
    /// `ipc_listen_and_send_msg` so the match arms aren't nested inside the
    /// spawned future's `if let`.
    async fn respond_once(mut rx: mpsc::Receiver<IpcMessage<TestCommand>>) {
        let Some((command, resp_tx)) = rx.recv().await else {
            return;
        };
        match command {
            TestCommand::Msg { body, .. } => {
                let _ = resp_tx.send(json_reply::json_ok(&format!("got: {body}")));
            }
            TestCommand::Ping { .. } => {
                let _ = resp_tx.send(json_reply::json_error("unexpected command"));
            }
        }
    }

    // A cleaner deleted the lock file of a live daemon, and a twin bound its own socket at the same path. The end of
    // the first daemon drops its listener: the socket of the twin must stay.
    #[test]
    fn a_dropped_listener_leaves_the_socket_that_a_twin_bound_at_its_path() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let pid_b58 = bs58::encode(process::id().to_le_bytes()).into_string();
            let mesh = MeshId::from(format!("ipctwin{pid_b58}").as_str());
            let nickname = Nickname::from("twin-nick");
            let _folder = MeshFolder::of(&mesh);
            let first = listener::bind(&test_base(), &mesh, &nickname).expect("the first socket");
            let twin = listener::bind(&test_base(), &mesh, &nickname).expect("the twin socket");
            drop(first);

            let answers = client::daemon_answers(&test_base(), &mesh, &nickname).await;
            drop(twin);
            assert!(
                answers,
                "the drop of the first listener removed the socket of the twin"
            );
        });
    }

    #[test]
    fn ipc_listen_and_send_msg() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // Base58-encode the pid so the mesh id passes strict charset validation.
            let pid_b58 = bs58::encode(process::id().to_le_bytes()).into_string();
            let mesh = MeshId::from(format!("ipctest{pid_b58}").as_str());
            let _folder = MeshFolder::of(&mesh);
            let nickname = Nickname::from("test-nick");

            let (tx, rx): (
                mpsc::Sender<IpcMessage<TestCommand>>,
                mpsc::Receiver<IpcMessage<TestCommand>>,
            ) = mpsc::channel(8);

            // Bind synchronously (no sleep needed — the socket is accepting the
            // instant `bind` returns), then spawn the accept loop.
            let listener = listener::bind(&test_base(), &mesh, &nickname).expect("bind IPC socket");
            let listener_handle = tokio::spawn(listener::serve(
                listener,
                tx,
                ReplyGate::default(),
                // trait object: the setup takes the silent sink as a shared handle
                sync::Arc::new(event::SilentSink),
            ));

            // Spawn a handler that responds to messages
            let handler = tokio::spawn(respond_once(rx));

            // Send a command
            let command = TestCommand::Msg {
                mesh: mesh.clone(),
                body: "test message".to_owned(),
            };
            let response = client::send(&test_base(), &command, &nickname)
                .await
                .expect("the client reaches the local ipc listener");
            let parsed: serde_json::Value =
                serde_json::from_str(&response).expect("the ipc reply is json");
            assert_eq!(
                parsed["ok"], true,
                "a message sent over ipc gets an ok reply"
            );
            assert_eq!(
                parsed["id"], "got: test message",
                "the ipc reply carries the echoed message"
            );

            handler.await.expect("the ipc handler task finishes");
            listener_handle.abort();
        });
    }

    #[test]
    fn accept_backoff_doubles_to_cap() {
        use crate::util::tuning::{IPC_ACCEPT_BACKOFF_MAX, IPC_ACCEPT_BACKOFF_MIN};

        let _guard = ::habilis_network_test_tracing::init();
        let cap = IPC_ACCEPT_BACKOFF_MAX;
        let mut backoff = IPC_ACCEPT_BACKOFF_MIN;
        let mut previous = backoff;
        for _ in 0..16 {
            backoff = listener::next_accept_backoff(backoff);
            assert!(backoff >= previous, "backoff never shrinks");
            assert!(backoff <= cap, "backoff never exceeds the cap");
            previous = backoff;
        }
        assert_eq!(backoff, cap, "sustained failure settles at the cap");
    }

    /// Answer every inbound command with `"healthy"` until the channel
    /// closes. Split out of `idle_connection_is_closed_at_the_read_deadline`
    /// so the loop body isn't nested inside the spawned future's `while let`.
    async fn respond_healthy_forever(mut rx: mpsc::Receiver<IpcMessage<TestCommand>>) {
        while let Some((_cmd, resp_tx)) = rx.recv().await {
            let _ = resp_tx.send(json_reply::json_ok("healthy"));
        }
    }

    // An idle client (connects, never sends) must be disconnected at the
    // I/O deadline instead of pinning a handler task + fd for the
    // daemon's lifetime, and the listener must keep serving others
    // throughout. Real-time: waits out `IPC_IO_TIMEOUT` (10s).
    #[test]
    fn idle_connection_is_closed_at_the_read_deadline() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use interprocess::local_socket::tokio::Stream;
            use interprocess::local_socket::traits::tokio::Stream as _;
            use tokio::io::AsyncReadExt;

            let pid_b58 = bs58::encode(process::id().to_le_bytes()).into_string();
            let mesh = MeshId::from(format!("ipcquiet{pid_b58}").as_str());
            let _folder = MeshFolder::of(&mesh);
            let nickname = Nickname::from("idle-nick");
            let (tx, rx): (
                mpsc::Sender<IpcMessage<TestCommand>>,
                mpsc::Receiver<IpcMessage<TestCommand>>,
            ) = mpsc::channel(8);
            let listener = listener::bind(&test_base(), &mesh, &nickname).expect("bind IPC socket");
            let listener_handle = tokio::spawn(listener::serve(
                listener,
                tx,
                ReplyGate::default(),
                // trait object: the setup takes the silent sink as a shared handle
                sync::Arc::new(event::SilentSink),
            ));
            // Echo handler so a healthy command still round-trips while the
            // idle connection is parked.
            let handler = tokio::spawn(respond_healthy_forever(rx));

            // Park a silent connection.
            let path = listener::socket_path(&test_base(), &mesh, &nickname);
            let name = listener::to_name(&path).expect("the socket path is a valid file name");
            let mut idle = Stream::connect(name)
                .await
                .expect("the idle connection reaches the listener");

            // A healthy command still round-trips while the idle one is parked.
            let command = TestCommand::Ping { mesh: mesh.clone() };
            let response = client::send(&test_base(), &command, &nickname)
                .await
                .expect("the healthy command reaches the listener");
            assert!(response.contains("healthy"), "listener stalled: {response}");

            // The parked connection is closed (EOF) at the deadline, with margin.
            let mut sink = Vec::new();
            let read = time::timeout(
                tuning::IPC_IO_TIMEOUT + Duration::from_secs(5),
                idle.read_to_end(&mut sink),
            )
            .await;
            assert!(
                matches!(read, Ok(Ok(0))),
                "idle connection was not closed at the read deadline: {read:?}"
            );

            handler.abort();
            listener_handle.abort();
        });
    }
}

#[cfg(test)]
mod chain_tests {

    use super::IpcError;

    use std::io;
    use std::io::ErrorKind;
    #[test]
    fn an_internal_cause_keeps_its_chain() {
        let _guard = ::habilis_network_test_tracing::init();
        let io = io::Error::new(ErrorKind::AddrInUse, "Address already in use");
        let cause = anyhow::Error::new(io).context("bind the endpoint");
        let error = anyhow::Error::new(IpcError::internal(cause));
        let text = format!("{error:#}");
        assert!(
            text.contains("Address already in use"),
            "the io cause of IpcError is lost: {text}"
        );
    }
}
