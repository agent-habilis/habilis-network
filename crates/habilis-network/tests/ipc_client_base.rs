//! An IPC client must not talk to a socket under a runtime base that another user could have
//! made. A listening socket is planted at `<base>/<mesh folder>/<nick>.ipc.sock`, where the base is
//! a link, or a folder that every user can write to: `send` must not reach it, and
//! `active_socket_paths` must not list it. A private base, and a base that others can only read,
//! stay as they are, and an absent base is still "no daemon".

#![cfg(all(unix, feature = "host"))]

use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{self as unix_fs, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use std::{fs, process};

use habilis_network::protocol::{MeshId, Nickname};
use habilis_network::runtime::ipc::{
    Addressed, IpcError, UnsafeRuntimeBase, active_socket_paths, send,
};
use habilis_network::util;
use rustix::process as process_ids;
use serde::Serialize;

/// How often the planted socket looks for a client. A client that connected is accepted within
/// one poll, so a test waits several polls before it concludes that nobody connected.
const SERVER_POLL: Duration = Duration::from_millis(5);
const SETTLE: Duration = Duration::from_millis(100);
const MESH: &str = "ipcbasemesh";
const NICKNAME: &str = "planted";
/// The warn of every refusal: a test of a refused base expects it, the suite fails on any other.
const LIFECYCLE: &str = "habilis_network::lifecycle";
const REFUSAL: &str = "unsafe runtime base";
const PLANTED_REPLY: &str = "reply-of-the-planted-socket";

#[derive(Serialize)]
struct Ping {
    mesh: MeshId,
}

impl Addressed for Ping {
    fn mesh_id(&self) -> Option<&MeshId> {
        Some(&self.mesh)
    }
}

/// The mesh folder under `base`, named as the client names it: by the id that the label stands for.
fn mesh_folder(base: &Path) -> PathBuf {
    let mesh = MeshId::from(MESH);
    util::mesh_runtime_dir(base, &util::FileStem::of_mesh(mesh.as_str()))
}

/// A folder under `/tmp` (a short path: a socket path has a small limit) that goes away with the
/// value, with the listening socket planted in it and the base the client is given.
struct Fixture {
    /// Where the client looks for the runtime base: the folder, or a link to it.
    base: PathBuf,
    /// The folder that holds the planted socket.
    folder: PathBuf,
    /// The link, when the base is one, so that it is removed first.
    link: Option<PathBuf>,
    // Shared with the server thread, which polls it to know when to end.
    stop: Arc<AtomicBool>,
    // Shared with the server thread, which sets it when a client connects.
    connected: Arc<AtomicBool>,
    server: Option<JoinHandle<()>>,
}

impl Fixture {
    /// A folder with the given mode, and the socket planted in its mesh folder. `through_link`
    /// gives the client a link to the folder as its base.
    fn plant(tag: &str, mode: u32, through_link: bool) -> Self {
        let folder = PathBuf::from("/tmp").join(format!("hn40-{}-{tag}", process::id()));
        let _ = fs::remove_dir_all(&folder);
        fs::create_dir(&folder).expect("the test folder is new");
        fs::set_permissions(&folder, fs::Permissions::from_mode(mode))
            .expect("the owner may set the mode of its own folder");
        let mesh_dir = mesh_folder(&folder);
        fs::create_dir(&mesh_dir).expect("the mesh folder is new");
        let socket = mesh_dir.join(format!("{NICKNAME}.ipc.sock"));
        let listener = UnixListener::bind(&socket).expect("the socket path is free and short");
        listener
            .set_nonblocking(true)
            .expect("a unix listener can be non-blocking");
        let stop = Arc::new(AtomicBool::new(false)); // shared with the server thread
        let connected = Arc::new(AtomicBool::new(false)); // shared with the server thread
        let server = thread::spawn({
            let stop = Arc::clone(&stop); // the thread takes its own handle
            let connected = Arc::clone(&connected); // the thread takes its own handle
            move || serve_until_stopped(&listener, &stop, &connected)
        });
        let (base, link) = if through_link {
            let link = PathBuf::from("/tmp").join(format!("hn40-{}-{tag}-link", process::id()));
            let _ = fs::remove_file(&link);
            unix_fs::symlink(&folder, &link).expect("a link to the test folder");
            (link.clone(), Some(link))
        } else {
            (folder.clone(), None)
        };
        Self {
            base,
            folder,
            link,
            stop,
            connected,
            server: Some(server),
        }
    }

    fn socket(&self) -> PathBuf {
        mesh_folder(&self.base).join(format!("{NICKNAME}.ipc.sock"))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(server) = self.server.take() {
            let _ = server.join();
        }
        if let Some(link) = &self.link {
            let _ = fs::remove_file(link);
        }
        let _ = fs::remove_dir_all(&self.folder);
    }
}

/// Answer each connection with one line, until told to stop; note that someone connected.
fn serve_until_stopped(listener: &UnixListener, stop: &AtomicBool, connected: &AtomicBool) {
    while !stop.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((mut stream, _)) => {
                connected.store(true, Ordering::SeqCst);
                stream
                    .set_nonblocking(false)
                    .expect("an accepted stream can be blocking");
                let mut request = String::new();
                let _ = BufReader::new(&stream).read_line(&mut request);
                let _ = writeln!(stream, "{PLANTED_REPLY}");
            }
            Err(_) => thread::sleep(SERVER_POLL),
        }
    }
}

async fn send_ping(base: &Path) -> Result<String, IpcError> {
    let command = Ping {
        mesh: MeshId::from(MESH),
    };
    send(base, &command, &Nickname::from(NICKNAME)).await
}

/// `send` must refuse the base with the typed error, and must not even connect.
async fn assert_send_does_not_reach(fixture: &Fixture) {
    let answer = send_ping(&fixture.base).await;
    let Err(IpcError::UnsafeRuntimeBase(refused)) = answer else {
        panic!("send under an unsafe base is not UnsafeRuntimeBase: {answer:?}");
    };
    assert_eq!(
        refused.base, fixture.base,
        "the error names the base that the caller passed"
    );
    assert!(
        !refused.reason.is_empty(),
        "the error says why the base was refused"
    );
    thread::sleep(SETTLE);
    assert!(
        !fixture.connected.load(Ordering::SeqCst),
        "send connected to a socket planted under an unsafe base"
    );
}

#[test]
fn send_does_not_reach_a_socket_planted_under_a_linked_base() {
    let guard = ::habilis_network_test_tracing::init();
    guard.expect_warn(LIFECYCLE, REFUSAL);
    let fixture = Fixture::plant("link-send", 0o700, true);
    ::habilis_network_test_tracing::run(guard, async {
        assert_send_does_not_reach(&fixture).await;
    });
}

#[test]
fn active_socket_paths_lists_nothing_under_a_linked_base() {
    let guard = ::habilis_network_test_tracing::init();
    guard.expect_warn(LIFECYCLE, REFUSAL);
    let fixture = Fixture::plant("link-list", 0o700, true);
    let listed: Vec<PathBuf> = active_socket_paths(&fixture.base).collect();
    assert!(
        listed.is_empty(),
        "a socket under a linked base was listed: {listed:?}"
    );
}

#[test]
fn send_does_not_reach_a_socket_planted_under_a_world_writable_base() {
    let guard = ::habilis_network_test_tracing::init();
    guard.expect_warn(LIFECYCLE, REFUSAL);
    let fixture = Fixture::plant("open-send", 0o777, false);
    ::habilis_network_test_tracing::run(guard, async {
        assert_send_does_not_reach(&fixture).await;
    });
}

#[test]
fn active_socket_paths_lists_nothing_under_a_world_writable_base() {
    let guard = ::habilis_network_test_tracing::init();
    guard.expect_warn(LIFECYCLE, REFUSAL);
    let fixture = Fixture::plant("open-list", 0o777, false);
    let listed: Vec<PathBuf> = active_socket_paths(&fixture.base).collect();
    assert!(
        listed.is_empty(),
        "a socket under a world-writable base was listed: {listed:?}"
    );
}

/// Guards: a base that is private, or that others can only read, goes on as before.
#[test]
fn send_and_listing_still_reach_a_socket_under_an_own_base_that_others_cannot_write() {
    for (tag, mode) in [("own-0700", 0o700), ("own-0755", 0o755)] {
        let guard = ::habilis_network_test_tracing::init();
        let fixture = Fixture::plant(tag, mode, false);
        let listed: Vec<PathBuf> = active_socket_paths(&fixture.base).collect();
        assert_eq!(
            listed,
            vec![fixture.socket()],
            "the socket under an own {mode:o} base is listed"
        );
        ::habilis_network_test_tracing::run(guard, async {
            let answer = send_ping(&fixture.base)
                .await
                .expect("send reaches the socket under an own base");
            assert_eq!(
                answer, PLANTED_REPLY,
                "send returns the reply of the socket under an own {mode:o} base"
            );
        });
    }
}

#[test]
fn an_absent_base_is_no_daemon_and_lists_nothing() {
    let guard = ::habilis_network_test_tracing::init();
    let base = PathBuf::from("/tmp").join(format!("hn40-{}-absent", process::id()));
    let _ = fs::remove_dir_all(&base);
    assert_eq!(
        active_socket_paths(&base).count(),
        0,
        "an absent base lists no socket"
    );
    ::habilis_network_test_tracing::run(guard, async {
        let answer = send_ping(&base).await;
        assert!(
            matches!(answer, Err(IpcError::NoDaemon(_))),
            "send on an absent base is NoDaemon, got {answer:?}"
        );
    });
}

/// Root is not stopped by an owner or a mode, so the tests that need a refusal skip as root.
fn running_as_root() -> bool {
    process_ids::geteuid().is_root()
}

/// `send` under `base` is refused with the typed error; returns it, so a test can read the reason.
async fn assert_send_refuses(base: &Path) -> UnsafeRuntimeBase {
    let answer = send_ping(base).await;
    let Err(IpcError::UnsafeRuntimeBase(refused)) = answer else {
        panic!(
            "send under {} is UnsafeRuntimeBase, got {answer:?}",
            base.display()
        );
    };
    refused
}

fn assert_lists_nothing(base: &Path) {
    let listed: Vec<PathBuf> = active_socket_paths(base).collect();
    assert!(
        listed.is_empty(),
        "a base that is refused listed {listed:?}"
    );
}

/// A base of another user, with nothing planted: `/usr` is owned by root. As root it is an own folder
/// that others cannot write to, so the check has nothing to refuse.
#[test]
fn send_refuses_a_base_of_another_user() {
    let guard = ::habilis_network_test_tracing::init();
    if running_as_root() {
        return;
    }
    guard.expect_warn(LIFECYCLE, REFUSAL);
    ::habilis_network_test_tracing::run(guard, async {
        assert_send_refuses(Path::new("/usr")).await;
    });
}

#[test]
fn active_socket_paths_lists_nothing_under_a_base_of_another_user() {
    let guard = ::habilis_network_test_tracing::init();
    if running_as_root() {
        return;
    }
    guard.expect_warn(LIFECYCLE, REFUSAL);
    assert_lists_nothing(Path::new("/usr"));
}

/// A regular file where the base should be.
struct FileAsBase(PathBuf);

impl FileAsBase {
    fn new(tag: &str) -> Self {
        let path = PathBuf::from("/tmp").join(format!("hn40-{}-{tag}", process::id()));
        let _ = fs::remove_file(&path);
        fs::write(&path, "not a folder").expect("a file under /tmp");
        Self(path)
    }
}

impl Drop for FileAsBase {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[test]
fn send_refuses_a_base_that_is_a_file() {
    let guard = ::habilis_network_test_tracing::init();
    guard.expect_warn(LIFECYCLE, REFUSAL);
    let base = FileAsBase::new("file-send");
    ::habilis_network_test_tracing::run(guard, async {
        assert_send_refuses(&base.0).await;
    });
}

#[test]
fn active_socket_paths_lists_nothing_when_the_base_is_a_file() {
    let guard = ::habilis_network_test_tracing::init();
    guard.expect_warn(LIFECYCLE, REFUSAL);
    let base = FileAsBase::new("file-list");
    assert_lists_nothing(&base.0);
}

/// An own folder with mode 0o000, so that a path under it cannot be read: `lstat` fails with
/// `EACCES` (root is not stopped by the mode, so the tests skip as root). The mode is restored
/// before the folder is removed.
struct ClosedFolder(PathBuf);

impl ClosedFolder {
    fn new(tag: &str) -> Self {
        let path = PathBuf::from("/tmp").join(format!("hn40-{}-{tag}", process::id()));
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o700));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir(&path).expect("the closed folder is new");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o000))
            .expect("the owner may close its own folder");
        Self(path)
    }
}

impl Drop for ClosedFolder {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The check itself fails (the base cannot be read): the client fails closed.
#[test]
fn send_refuses_a_base_that_cannot_be_read() {
    let guard = ::habilis_network_test_tracing::init();
    if running_as_root() {
        return;
    }
    guard.expect_warn(LIFECYCLE, REFUSAL);
    let closed = ClosedFolder::new("closed-send");
    let base = closed.0.join("base");
    ::habilis_network_test_tracing::run(guard, async {
        let refused = assert_send_refuses(&base).await;
        let text = refused.to_string();
        let base_text = base.to_string_lossy();
        let reason = &refused.reason;
        assert!(
            reason.contains("the check of runtime dir")
                && reason.contains("failed")
                && reason.contains(&*base_text),
            "the error of the check itself is a refusal that names the base, got: {reason}"
        );
        assert_eq!(
            text.matches(&*base_text).count(),
            1,
            "the text names the base once: {text}"
        );
    });
}
