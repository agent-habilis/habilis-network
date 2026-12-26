//! Session state file — the daemon writes its
//! view of the mesh into this file so external tools (e.g. a shell
//! statusline) and the `/gossip-*` skills can render the current mesh,
//! nickname, and peer count with a plain local file read. No
//! IPC, no gossip, no subprocess.
//!
//! The daemon is the **sole writer**: the `/gossip-*` skills are
//! read-only and never touch this file. The daemon owns every key —
//! `gossip`, `name`, `nickname`, `topic` (topic gossips only), `pid`,
//! `owner_pid` (daemons with an owner only), `ready`, `peer_count`,
//! `last_updated` — and writes a fresh,
//! complete document on each update (no read-merge: there are no foreign
//! keys to preserve).
//!
//! `topic` is the raw string a topic gossip was derived from. The derived
//! `name` is lossy (URL scheme and query stripped, truncated), so the
//! string is persisted whole — it is what a consumer's `leave` and its
//! skills echo for a topic gossip.
//!
//! `ready` is `false` at the early identity write and flips to `true`
//! once the event loop is serving IPC, so a reader (e.g. a readiness gate)
//! can gate on it rather than on the file's mere existence.
//! `peer_count` is the total number of agents in the mesh,
//! including self. `last_updated` is a unix timestamp the daemon
//! refreshes on a fixed heartbeat (see `tuning::STATE_REFRESH`)
//! even when membership is unchanged, so a reader can treat a fresh
//! value as a liveness signal. `pubkey` is the author key of the daemon
//! (64 lowercase hex digits), which is the identity of the member on the wire; the
//! nickname is a label. `pid` is the daemon's own process id —
//! what lets a consumer's `leave`/`session` map a state file back to a
//! running daemon (and, via its ancestry, to the agent session that
//! spawned it).
//!
//! File shape (keys are serialized in sorted order — `serde_json::Map` is a
//! `BTreeMap` here, no `preserve_order` feature):
//! ```json
//! {"last_updated":1776720604,"name":"cool-team","nickname":"treat-empire","peer_count":3,"pid":34299,"pubkey":"ab…ab","ready":true,"gossip":"..."}
//! ```
//!
//! Writes are atomic (tempfile + rename on the same filesystem), so a
//! reader that opens the file mid-update always sees a consistent JSON
//! document, and each write fully replaces any existing file.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Result;

use crate::daemon::key_lock::KeyLock;
use crate::protocol::meshes::MeshName;
use crate::protocol::{AuthorKey, MeshId, Nickname};
use crate::util::js_number::JsUint;
use crate::util::unix_secs;

use crate::util;
use std::io::ErrorKind;
use std::sync::atomic;
use std::{error, ffi, fmt, fs, io, process, sync};
/// Owns a session state file for the lifetime of a daemon process.
/// Drop removes the file (best effort), but because the daemon exits
/// via `std::process::exit`, callers must also call `remove()`
/// explicitly before exiting on SIGINT/SIGTERM.
///
/// # Examples
///
/// A state file holds the discovery fields that a daemon publishes for its peers. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::runtime::state_file::StateFile;
///
/// # fn demo(file: &StateFile) {
/// file.set_discovery(serde_json::Map::new());
/// # }
/// ```
#[derive(Debug)]
#[must_use]
pub struct StateFile {
    path: PathBuf,
    /// The consumer's runtime base, for the fail-closed squat check before each
    /// write. `None` when the consumer configured none — there is then no
    /// protected directory to validate, only a parent to create.
    base: Option<PathBuf>,
    mesh: String,
    name: String,
    nickname: String,
    /// The author key of the daemon, as 64 lowercase hex digits.
    pubkey: String,
    topic: Option<String>,
    owner_pid: Option<u32>,
    /// The newer run of this member that replaced this run, see [`Self::mark_superseded`].
    superseded_by: Option<u64>,
    /// Extra fields the application publishes for its local clients to discover
    /// (see [`Self::set_discovery`]). Opaque to the engine, and the reason every
    /// write is 0o600: an app may put a bearer token in here.
    discovery: sync::Mutex<serde_json::Map<String, serde_json::Value>>,
    write_failing: atomic::AtomicBool,
    /// The lock on the member key of this start. The cleanup of this file deletes the member key
    /// and the run counter that live beside it, so the lock belongs to the value that does the
    /// cleanup: a replacement that waits for the lock gets it after the files are gone, and its own
    /// key and run counter cannot be deleted under it. Held, never read.
    // shared with the loop state, which holds the same lock for as long as this node runs
    key_lock: Option<sync::Arc<KeyLock>>,
    /// Whether the member key and the run counter stay when this file is cleaned up. A run that keeps
    /// its identity is the same member when it starts again on the same state path.
    keeps_identity: bool,
}

/// The keys of the state file that the daemon owns. A discovery field of the application never
/// replaces one of them.
const ENGINE_KEYS: [&str; 11] = [
    "gossip",
    "name",
    "nickname",
    "pubkey",
    "topic",
    "pid",
    "owner_pid",
    "ready",
    "peer_count",
    "superseded_by",
    "last_updated",
];

impl StateFile {
    /// Attach the pid of the process the daemon lives for, so every write
    /// publishes it as `owner_pid`. A no-op `None`, as for [`Self::topic`].
    /// Hold the lock on the member key until this file is cleaned up (see the field of the same
    /// name).
    pub(crate) fn key_lock(mut self, key_lock: Option<sync::Arc<KeyLock>>) -> Self {
        self.key_lock = key_lock;
        self
    }

    /// Keep the member key and the run counter when this file is cleaned up (see the field of the same
    /// name).
    pub(crate) fn keeps_identity(mut self, keeps_identity: bool) -> Self {
        self.keeps_identity = keeps_identity;
        self
    }

    pub(crate) fn new(
        path: PathBuf,
        mesh: &MeshId,
        nickname: &Nickname,
        name: &MeshName,
        pubkey: &AuthorKey,
    ) -> Self {
        let mesh = mesh.as_str().to_string();
        let name = name.as_str().to_string();
        let nickname = nickname.as_str().to_string();
        Self {
            path,
            base: None,
            mesh,
            name,
            nickname,
            pubkey: pubkey.to_string(),
            topic: None,
            owner_pid: None,
            superseded_by: None,
            key_lock: None,
            keeps_identity: false,
            discovery: sync::Mutex::new(serde_json::Map::new()),
            write_failing: atomic::AtomicBool::new(false),
        }
    }

    /// Attach the consumer's runtime base, so every write can run the
    /// fail-closed squat check against it. Left `None` by [`Self::new`] — a
    /// target outside any base (a `--state-file` override, a test temp dir) has
    /// no base to validate.
    pub(crate) fn base(mut self, base: Option<PathBuf>) -> Self {
        self.base = base;
        self
    }

    /// Attach the raw topic string a topic gossip was derived from, so every
    /// write publishes it as `topic`. A no-op `None` keeps the one
    /// construction site unconditional.
    pub(crate) fn topic(mut self, topic: Option<&str>) -> Self {
        self.topic = topic.map(str::to_owned);
        self
    }

    pub(crate) fn owner_pid(mut self, owner_pid: Option<u32>) -> Self {
        self.owner_pid = owner_pid;
        self
    }

    /// Say in every later write that the run `newer` of this member replaced this run: the run is no member of
    /// the mesh now, and its peer count is 0. The app of the run still finds it by this file.
    pub(crate) fn mark_superseded(&mut self, newer: u64) {
        self.superseded_by = Some(newer);
    }

    /// Merge application-owned fields into the document every subsequent write
    /// publishes — how an app advertises a locally-reachable binding to its own
    /// clients.
    ///
    /// The engine never interprets these. It does not know that a consumer
    /// writes its own port/token keys here, only that whatever an app puts in
    /// may be secret, which is why the file is born 0o600. Keys are merged, not
    /// replaced, so repeated calls accumulate. The keys of the daemon itself (`gossip`, `name`,
    /// `nickname`, `pubkey`, `topic`, `pid`, `owner_pid`, `ready`, `peer_count`, `superseded_by`,
    /// `last_updated`)
    /// cannot be replaced: the daemon writes its own value after the fields of the application,
    /// and drops a field of the application under a key that it does not write.
    ///
    /// # Panics
    /// Panics if an internal invariant is violated.
    pub fn set_discovery(&self, fields: serde_json::Map<String, serde_json::Value>) {
        let mut held = self
            .discovery
            .lock()
            .expect("state-file discovery mutex not poisoned");
        for (key, value) in fields {
            held.insert(key, value);
        }
    }

    /// Write a fresh, complete state document — `gossip`, `name`,
    /// `nickname`, `ready`, `peer_count`, and a fresh
    /// `last_updated` — atomically, fully replacing any existing file.
    /// `ready` is `false` at the early identity write and `true` once the
    /// daemon's event loop is serving IPC, so a reader can gate on it. The
    /// daemon is the sole writer (skills are read-only), so there is
    /// nothing to merge. Creates parent directories as needed. Errors are
    /// logged but not propagated — the statusline going stale must not
    /// crash the daemon.
    pub(crate) fn write(&self, peer_count: usize, ready: bool) {
        use std::sync::atomic::Ordering;

        match self.try_write(peer_count, ready, &TEMP_COUNT) {
            Ok(()) => self.write_failing.store(false, Ordering::Relaxed),
            Err(error) => {
                // Warn once per failing streak: the heartbeat retries every
                // few seconds, and a full disk fails every one of them.
                if !self.write_failing.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        target: "habilis_network::lifecycle",
                        path = %self.path.display(),
                        %error,
                        "state file write failed"
                    );
                }
            }
        }
    }

    /// The bytes of the state file: the document with its closing newline, for a daemon with process id `pid`, at `now`. The pid and the
    /// clock come in, so the bytes are a function of the file and its arguments, and a vector can pin them.
    fn document(
        &self,
        peer_count: usize,
        ready: bool,
        pid: u32,
        now: unix_secs::UnixSecs,
    ) -> io::Result<Vec<u8>> {
        // The fields of the application go in first, and the fields of the daemon replace them:
        // a discovery key can shadow no key of the daemon, and a key that the daemon does not
        // write (no topic, no owner) is not the application's to write either.
        let mut obj = self
            .discovery
            .lock()
            .expect("state-file discovery mutex not poisoned")
            .clone();
        for key in ENGINE_KEYS {
            obj.remove(key);
        }
        obj.insert("gossip".into(), self.mesh.clone().into());
        obj.insert("name".into(), self.name.clone().into());
        obj.insert("nickname".into(), self.nickname.clone().into());
        obj.insert("pubkey".into(), self.pubkey.clone().into());
        if let Some(topic) = &self.topic {
            obj.insert("topic".into(), topic.clone().into());
        }
        obj.insert("pid".into(), pid.into());
        if let Some(owner_pid) = self.owner_pid {
            obj.insert("owner_pid".into(), owner_pid.into());
        }
        obj.insert("ready".into(), ready.into());
        // A replaced run is no member, whatever its roster still holds.
        let peer_count = self.superseded_by.map_or(peer_count, |_| 0);
        if let Some(newer) = self.superseded_by {
            obj.insert("superseded_by".into(), newer.into());
        }
        // A count that a status line reads as a JSON number: above the largest exact integer it reads as that integer.
        obj.insert(
            "peer_count".into(),
            serde_json::json!(JsUint::saturating_usize(peer_count)),
        );
        // A clock past the bound (a date 285 000 years out) reads as the bound: a reader in JavaScript holds the integer exactly.
        let updated = JsUint::saturating(u64::try_from(now.as_secs()).unwrap_or(0));
        obj.insert("last_updated".into(), serde_json::json!(updated));
        let mut json = serde_json::to_vec(&obj).map_err(io::Error::other)?;
        json.push(b'\n');
        Ok(json)
    }

    fn try_write(
        &self,
        peer_count: usize,
        ready: bool,
        temp_count: &atomic::AtomicU32,
    ) -> io::Result<()> {
        // The state file carries the full mesh id, and whatever the application
        // published as discovery fields (possibly a bearer token).
        // It is born 0o600 below, but the enclosing directory must
        // also be private. `ensure_parent_private` validates the base and fails
        // closed when the target is under it (the default path, and the plugin's
        // `--state-file <base>/sessions/...`), and just creates
        // the parent for an override that points elsewhere.
        util::ensure_parent_private(self.base.as_deref(), &self.path)?;
        let json = self.document(peer_count, ready, process::id(), unix_secs::UnixSecs::now())?;

        // No fsync: statusline is best-effort; kernel buffer-writeback
        // is plenty. Atomic rename still gives readers a consistent view.
        let (mut file, temp) = new_temp(&self.path, temp_count)?;
        file.write_all(&json)
            .and_then(|()| fs::rename(&temp, &self.path))
            .inspect_err(|_| {
                let _ = fs::remove_file(&temp);
            })
    }

    /// Delete the state file, and the member key and the run counter that live beside it, unless this
    /// run keeps its identity ([`Self::keeps_identity`]): then the next start on the same path is the
    /// same member, and only the state file and the temp file of the counter go. A run that does not
    /// keep it takes its identity with it, so the next process with the same pid, which names the same
    /// state file, starts as a new member. Safe to call on a path that does not exist.
    ///
    /// A run that a newer run of its member replaced removes nothing: the member lives on in that run. The state
    /// file says so to the app, and the next start on the path takes the member back.
    pub(crate) fn remove(&self) {
        if self.superseded_by.is_some() {
            return;
        }
        let _ = fs::remove_file(&self.path);
        let _ = fs::remove_file(self.path.with_extension("run.tmp"));
        if self.keeps_identity {
            return;
        }
        for extension in ["key", "run"] {
            let _ = fs::remove_file(self.path.with_extension(extension));
        }
    }
}

impl Drop for StateFile {
    fn drop(&mut self) {
        self.remove();
    }
}

/// What a readiness gate needs out of a state file on every poll: whether
/// the daemon is serving (`ready`) and how fresh that claim is (`last_updated`,
/// unix seconds — the daemon rewrites it on a fixed heartbeat, so a stale
/// `ready: true` left by a prior daemon killed with SIGKILL is rejected). The
/// session identity is read separately ([`read_identity`]) only on the success
/// path, so the poll loop allocates nothing beyond these two fields.
///
/// # Examples
///
/// A snapshot is read from a state file, and a missing file has none.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::state_file::read_snapshot;
///
/// assert!(read_snapshot(Path::new("/nonexistent/ready.json")).expect("a missing file is not an error").is_none());
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReadySnapshot {
    /// Whether the daemon is ready.
    pub ready: bool,
    /// When the file was last written, in seconds since the epoch.
    pub last_updated: u64,
}

/// Best-effort session identity for a consumer's readiness report. Each field is
/// `None` when the state file is unreadable, not JSON, or predates that field
/// — so the JSON the gate prints carries only the keys actually present.
///
/// # Examples
///
/// An identity read from a missing session file names no mesh.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::state_file::read_identity;
///
/// let identity = read_identity(Path::new("/nonexistent/session.json"));
/// assert!(identity.mesh.is_none());
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SessionIdentity {
    /// The mesh id, as text.
    pub mesh: Option<String>,
    /// The name of the mesh.
    pub name: Option<String>,
    /// The nickname of the member.
    pub nickname: Option<String>,
    /// The author key of the member, as 64 lowercase hex digits.
    pub pubkey: Option<String>,
    /// The raw topic string; present only for a topic gossip.
    pub topic: Option<String>,
}

/// Read the session identity from the state file. Best-effort: a read/parse
/// failure yields all-`None` rather than an error, since identity is a
/// convenience on top of the gate, not part of what it blocks on. Called once,
/// on success — never in the poll loop (see [`ReadySnapshot`]).
///
/// The caller checks the runtime base first with `check_runtime_base` when `path` is under it; a `--state-file`
/// override outside the base is the caller's own file.
///
/// # Examples
///
/// It reads the mesh identity of a session, and a missing file names no mesh.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::state_file::read_identity;
///
/// let identity = read_identity(Path::new("/nonexistent/session.json"));
/// assert!(identity.mesh.is_none());
/// ```
#[must_use]
pub fn read_identity(path: &Path) -> SessionIdentity {
    let parsed: Option<serde_json::Value> = fs::read_to_string(path)
        .ok()
        .and_then(|contents| serde_json::from_str(&contents).ok());
    let field = |key: &str| {
        let value = parsed.as_ref().and_then(|doc| doc.get(key));
        value.and_then(serde_json::Value::as_str).map(str::to_owned)
    };
    SessionIdentity {
        mesh: field("gossip"),
        name: field("name"),
        nickname: field("nickname"),
        pubkey: field("pubkey"),
        topic: field("topic"),
    }
}

/// One running daemon as seen through its state file — what a consumer's
/// `leave` / `session` need to map the file back to a live process and decide
/// whether the calling session owns it. Every field is `Option`: a file can lack a key,
/// and discovery must still be able to *report* such an entry rather than
/// error on it.
///
/// # Examples
///
/// A session entry is read from a session file, and a missing file has none.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::state_file::read_session_entry;
///
/// assert!(read_session_entry(Path::new("/nonexistent/session.json")).is_none());
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SessionEntry {
    /// The mesh id, as text.
    pub mesh: Option<String>,
    /// The name of the mesh.
    pub name: Option<String>,
    /// The nickname of the member.
    pub nickname: Option<String>,
    /// The raw topic string; present only for a topic gossip.
    pub topic: Option<String>,
    /// The process id of the daemon.
    pub pid: Option<u32>,
    /// The process the daemon lives for; present only for a daemon started
    /// with an owner (see `EventLoopConfig::owner_pid`).
    pub owner_pid: Option<u32>,
}

/// Read a state file as a [`SessionEntry`]. Best-effort: `None` only when
/// the file is unreadable or not a JSON object — a *degenerate* object still
/// yields an entry (all-`None` fields) so callers can decide per-field.
///
/// The caller checks the runtime base first with `check_runtime_base` when `path` is under it; a `--state-file`
/// override outside the base is the caller's own file.
///
/// # Examples
///
/// It reads a session entry, and a missing file has none.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::state_file::read_session_entry;
///
/// assert!(read_session_entry(Path::new("/nonexistent/session.json")).is_none());
/// ```
#[must_use]
pub fn read_session_entry(path: &Path) -> Option<SessionEntry> {
    let parsed: serde_json::Value = fs::read_to_string(path)
        .ok()
        .and_then(|contents| serde_json::from_str(&contents).ok())?;
    parsed.as_object()?;
    let text = |key: &str| {
        parsed
            .get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    };
    let pid_field = |key: &str| {
        let value = parsed.get(key).and_then(serde_json::Value::as_u64);
        value.and_then(|pid| u32::try_from(pid).ok())
    };
    Some(SessionEntry {
        mesh: text("gossip"),
        name: text("name"),
        nickname: text("nickname"),
        topic: text("topic"),
        pid: pid_field("pid"),
        owner_pid: pid_field("owner_pid"),
    })
}

/// Read the readiness fields from the state file at `path`. `Ok(None)` when
/// the file does not exist yet (the daemon has not written it — a caller
/// polling for readiness should retry). `Ok(Some)` once it carries a valid
/// `ready` + `last_updated`.
///
/// The caller checks the runtime base first with `check_runtime_base` when `path` is under it; a `--state-file`
/// override outside the base is the caller's own file.
///
/// # Errors
/// The file exists but is not valid JSON, or is missing the `ready` /
/// `last_updated` fields, or its `last_updated` is above 2^53 - 1 (a count that a script cannot hold exactly).
///
/// # Examples
///
/// It reads the ready snapshot of a daemon, and a missing file is not an error.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::state_file::read_snapshot;
///
/// assert!(read_snapshot(Path::new("/nonexistent/ready.json")).expect("a missing file is not an error").is_none());
/// ```
pub fn read_snapshot(path: &Path) -> Result<Option<ReadySnapshot>, StateFileError> {
    let contents = match fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(StateFileError::Unreadable {
                path: path.to_path_buf(),
                source: Box::new(source),
            });
        }
    };
    let value: serde_json::Value =
        serde_json::from_str(&contents).map_err(|source| StateFileError::Unparsable {
            path: path.to_path_buf(),
            source: Box::new(source),
        })?;
    snapshot_of(path, &value).map(Some)
}

/// Whether `contents` are a state file: an object with the 2 fields that [`read_snapshot`] asks for. The other
/// fields are skipped, so a large file costs no memory.
pub(crate) fn is_snapshot(contents: impl io::Read) -> bool {
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Required {
        #[serde(rename = "ready")]
        _ready: bool,
        #[serde(rename = "last_updated")]
        _last_updated: JsUint,
    }
    let required: serde_json::Result<Required> = serde_json::from_reader(contents);
    required.is_ok()
}

fn snapshot_of(path: &Path, value: &serde_json::Value) -> Result<ReadySnapshot, StateFileError> {
    let ready = value["ready"]
        .as_bool()
        .ok_or_else(|| StateFileError::MissingField {
            path: path.to_path_buf(),
            what: "bool field `ready`",
        })?;
    let seconds: Option<JsUint> = value["last_updated"].as_u64().and_then(JsUint::new);
    let last_updated = seconds
        .map(JsUint::get)
        .ok_or_else(|| StateFileError::MissingField {
            path: path.to_path_buf(),
            what: "integer field `last_updated` of at most 2^53 - 1",
        })?;
    Ok(ReadySnapshot {
        ready,
        last_updated,
    })
}

/// How many names a write tries for its temp file.
const TEMP_TRIES: u32 = 16;

/// The count in the temp names of this process. It only grows.
static TEMP_COUNT: atomic::AtomicU32 = atomic::AtomicU32::new(0);

/// A new file beside `path` for 1 write. A name that is taken can be the file of another owner, a link too: it is not
/// removed, and `count` goes past it for good, so it blocks no later write.
fn new_temp(path: &Path, count: &atomic::AtomicU32) -> io::Result<(fs::File, PathBuf)> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    // 0o600 at create, not chmod-after: an app's discovery fields may carry a bearer token, and a create-then-chmod
    // sequence leaves a window where the token is written at the umask-default mode (often world-readable).
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    for _ in 0..TEMP_TRIES {
        let temp = tmp_sibling(path, count.fetch_add(1, atomic::Ordering::Relaxed));
        match options.open(&temp) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            opened => return opened.map(|file| (file, temp)),
        }
    }
    Err(io::Error::new(
        ErrorKind::AlreadyExists,
        format!(
            "each name tried for a temp file beside {} is taken",
            path.display()
        ),
    ))
}

fn tmp_sibling(path: &Path, count: u32) -> PathBuf {
    let mut file_name = path
        .file_name()
        .map(ffi::OsStr::to_os_string)
        .unwrap_or_default();
    file_name.push(format!(".tmp.{}.{count}", process::id()));
    path.with_file_name(file_name)
}

#[cfg(test)]
mod wire_vectors;

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::StateFileError;
    use crate::daemon::key_lock::KeyLock;

    use crate::testing;
    use std::error::Error;
    #[cfg(unix)]
    use std::os::unix::fs::symlink;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU32;
    use std::{env, fs, io, process};
    /// The variants of a public error hold a boxed source, so no third-party type is named in
    /// the public API. This builds them that way.
    #[test]
    fn the_state_file_variants_hold_boxed_sources() {
        let _guard = ::habilis_network_test_tracing::init();
        let decoded: serde_json::Result<u8> = serde_json::from_str("x");
        let parse = decoded.expect_err("not a number");
        let unparsable = StateFileError::Unparsable {
            path: PathBuf::from("state.json"),
            source: Box::new(parse),
        };
        let io = io::Error::other("unreadable");
        let unreadable = StateFileError::Unreadable {
            path: PathBuf::from("state.json"),
            source: Box::new(io),
        };
        assert!(
            Error::source(&unparsable).is_some(),
            "an unparsable state file keeps its parse source"
        );
        assert!(
            Error::source(&unreadable).is_some(),
            "an unreadable state file keeps its io source"
        );
    }

    use super::{MeshId, MeshName, Nickname, StateFile};
    use crate::protocol::AuthorKey;
    use crate::util::js_number::MAX_SAFE_INTEGER;
    use crate::util::unix_secs::UnixSecs;

    fn author() -> AuthorKey {
        AuthorKey::from([0xab; 32])
    }
    use crate::util::clock;

    fn name(value: &str) -> MeshName {
        MeshName::try_new(value).expect("valid mesh name")
    }

    fn unique_path(tag: &str) -> PathBuf {
        env::temp_dir().join(format!(
            "habilis-network-state-test-{}-{}-{}.json",
            tag,
            process::id(),
            clock::unix_nanos(),
        ))
    }

    #[cfg(unix)]
    #[test]
    fn a_write_goes_into_no_file_that_was_at_its_temp_name() {
        let _guard = ::habilis_network_test_tracing::init();
        let folder = unique_path("temp-name");
        fs::create_dir_all(&folder).expect("the test folder");
        let mut wrong = Vec::new();
        for case in ["link", "file"] {
            let path = folder.join(format!("{case}.json"));
            let notes = folder.join(format!("{case}.notes"));
            let temp = folder.join(format!("{case}.json.tmp.{}.0", process::id()));
            fs::write(&notes, "keep me").expect("a file that no write made");
            if case == "link" {
                symlink(&notes, &temp).expect("a link at the temp name");
            } else {
                fs::write(&temp, "keep me").expect("a file at the temp name");
            }
            let state_file = StateFile::new(
                path.clone(),
                &MeshId::from("abcd"),
                &Nickname::from("treat-empire"),
                &name("cool-team"),
                &author(),
            );
            if let Err(error) = state_file.try_write(1, true, &AtomicU32::new(0)) {
                wrong.push(format!("{case}: the write failed: {error}"));
            }
            let other = if case == "link" { &notes } else { &temp };
            if fs::read_to_string(other).ok().as_deref() != Some("keep me") {
                wrong.push(format!("{case}: the bytes of the other file"));
            }
            if !fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_file()) {
                wrong.push(format!("{case}: no state file that is a regular file"));
            }
        }
        fs::remove_dir_all(&folder).expect("the test folder goes");
        assert!(wrong.is_empty(), "{wrong:?}");
    }

    #[test]
    fn a_write_with_each_temp_name_taken_fails_and_removes_no_file() {
        let _guard = ::habilis_network_test_tracing::init();
        let folder = unique_path("temp-names-taken");
        fs::create_dir_all(&folder).expect("the test folder");
        let path = folder.join("s.json");
        let names: Vec<PathBuf> = (0..super::TEMP_TRIES)
            .map(|count| super::tmp_sibling(&path, count))
            .collect();
        for taken in &names {
            fs::write(taken, "keep me").expect("a file that no write made");
        }
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("abcd"),
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        let refused = state_file.try_write(1, true, &AtomicU32::new(0));
        let keeps = |taken: &&PathBuf| fs::read_to_string(taken).ok().as_deref() == Some("keep me");
        let kept: usize = names.iter().filter(keeps).count();
        let written = path.exists();
        fs::remove_dir_all(&folder).expect("the test folder goes");
        let error = refused.expect_err("each name that the write tries is taken");
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists, "{error}");
        let text = error.to_string();
        assert!(
            text.contains("each name tried for a temp file beside")
                && text.contains(&path.display().to_string()),
            "the error tells where the taken names are: {text}"
        );
        assert_eq!(
            kept,
            names.len(),
            "a write removes no file that it did not make"
        );
        assert!(!written, "no name was free, so no state file");
    }

    #[test]
    fn a_write_after_each_tried_temp_name_was_taken_lands() {
        let _guard = ::habilis_network_test_tracing::init();
        let folder = unique_path("temp-names-passed");
        fs::create_dir_all(&folder).expect("the test folder");
        let path = folder.join("s.json");
        let names: Vec<PathBuf> = (0..super::TEMP_TRIES)
            .map(|count| super::tmp_sibling(&path, count))
            .collect();
        for taken in &names {
            fs::write(taken, "keep me").expect("a file that no write made");
        }
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("abcd"),
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        let own = AtomicU32::new(0);
        let refused = state_file.try_write(1, true, &own);
        let next = state_file.try_write(1, true, &own);
        let landed = path.exists();
        let _ = fs::remove_file(&path);
        // The writer of the daemon, with the count of the process: its first write fails only when that count is still
        // among the taken names.
        ::habilis_network_test_tracing::allow_warn(
            "habilis_network::lifecycle",
            "state file write failed",
        );
        state_file.write(1, true);
        state_file.write(1, true);
        let keeps = |taken: &&PathBuf| fs::read_to_string(taken).ok().as_deref() == Some("keep me");
        let kept: usize = names.iter().filter(keeps).count();
        let written = path.exists();
        fs::remove_dir_all(&folder).expect("the test folder goes");
        let refused = refused.expect_err("each name that the first write tries is taken");
        assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists, "{refused}");
        assert!(
            next.is_ok() && landed,
            "the count went past the taken names, so the next write lands: {next:?}"
        );
        assert!(written, "a taken name blocks no later write of the daemon");
        assert_eq!(
            kept,
            names.len(),
            "a write removes no file that it did not make"
        );
    }

    #[test]
    fn failed_write_removes_temp_file() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("failed");
        // A non-empty directory at the target makes the final rename fail
        // after the temp file is fully written.
        fs::create_dir_all(path.join("occupied")).expect("the test directory can be created");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("abcd"),
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        let (logs, guard) = testing::LogCapture::start(tracing::Level::INFO);
        state_file.write(1, true);
        state_file.write(1, true);
        drop(guard);
        let mut prefix = path.file_name().expect("a file name").to_os_string();
        prefix.push(".tmp.");
        let prefix = prefix.to_string_lossy().into_owned();
        let entries = fs::read_dir(env::temp_dir()).expect("the temp directory can be read");
        let temp_of_this_path = |entry: io::Result<fs::DirEntry>| {
            let found = entry.ok()?.path();
            let named = found.file_name()?.to_string_lossy().starts_with(&prefix);
            named.then_some(found)
        };
        let leftover: Vec<PathBuf> = entries.filter_map(temp_of_this_path).collect();
        for temp in &leftover {
            let _ = fs::remove_file(temp);
        }
        fs::remove_dir_all(&path).expect("the test directory can be removed");
        assert!(
            leftover.is_empty(),
            "a failed write must not leave {leftover:?}"
        );
        let logged = logs.text();
        assert_eq!(
            logged.matches("state file write failed").count(),
            1,
            "two failed writes must warn once, got: {logged}"
        );
    }

    #[test]
    fn owner_pid_round_trips_through_the_session_entry() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("owner");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("abcd"),
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(1, true);
        let unowned = super::read_session_entry(&path).expect("entry");
        assert_eq!(unowned.owner_pid, None, "an unowned entry has no owner pid");
        let state_file = state_file.owner_pid(Some(4242));
        state_file.write(1, true);
        let owned = super::read_session_entry(&path).expect("entry");
        assert_eq!(
            owned.owner_pid,
            Some(4242),
            "an owned entry keeps its owner pid"
        );
        assert_eq!(
            owned.pid,
            Some(process::id()),
            "the entry records this process's pid"
        );
    }

    #[test]
    fn the_state_file_carries_the_author_key_of_the_daemon() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("pubkey");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("abcd"),
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(1, true);
        let hex = "ab".repeat(32);
        let parsed: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("the state file can be read"))
                .expect("the state file the test wrote is json");
        assert_eq!(
            parsed["pubkey"], hex,
            "the file names the author key as 64 lowercase hex digits"
        );
        assert_eq!(
            super::read_identity(&path).pubkey.as_deref(),
            Some(hex.as_str()),
            "the identity reads the author key back"
        );
        state_file.remove();
    }

    #[test]
    fn the_fields_of_the_daemon_win_over_the_discovery_fields() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("shadow");
        let mesh = MeshId::from("abcd");
        let state_file = StateFile::new(
            path.clone(),
            &mesh,
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        let mut fields = serde_json::Map::new();
        for key in [
            "gossip",
            "name",
            "nickname",
            "pubkey",
            "topic",
            "pid",
            "owner_pid",
            "ready",
            "peer_count",
            "last_updated",
        ] {
            fields.insert(key.into(), serde_json::json!("from the app"));
        }
        fields.insert("extra".into(), serde_json::json!(7));
        state_file.set_discovery(fields);
        state_file.write(3, true);
        let parsed: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("the state file can be read"))
                .expect("the state file the test wrote is json");
        assert_eq!(
            parsed["gossip"],
            mesh.as_str(),
            "a discovery field replaced the gossip"
        );
        assert_eq!(
            parsed["name"], "cool-team",
            "a discovery field replaced the name"
        );
        assert_eq!(
            parsed["nickname"], "treat-empire",
            "a discovery field replaced the nickname"
        );
        assert_eq!(
            parsed["pubkey"],
            "ab".repeat(32),
            "a discovery field replaced the author key"
        );
        assert_eq!(
            parsed["pid"],
            process::id(),
            "a discovery field replaced the pid"
        );
        assert_eq!(
            parsed["ready"], true,
            "a discovery field replaced the ready flag"
        );
        assert_eq!(
            parsed["peer_count"], 3,
            "a discovery field replaced the peer count"
        );
        assert!(
            parsed["last_updated"].is_number(),
            "a discovery field replaced the update time"
        );
        assert!(
            parsed.get("topic").is_none() && parsed.get("owner_pid").is_none(),
            "a discovery field stood in for a key that the daemon does not write"
        );
        assert_eq!(parsed["extra"], 7, "a field of the application was lost");
        state_file.remove();
    }

    #[test]
    fn writes_expected_shape() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("shape");
        let mesh = MeshId::from("abcd");
        let state_file = StateFile::new(
            path.clone(),
            &mesh,
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(3, true);
        let contents = fs::read_to_string(&path).expect("the written state file can be read");
        let parsed: serde_json::Value =
            serde_json::from_str(&contents).expect("the state file the test wrote is json");
        assert_eq!(
            parsed["gossip"],
            mesh.as_str(),
            "the written file names the gossip"
        );
        assert_eq!(
            parsed["name"], "cool-team",
            "the written file names the team"
        );
        assert_eq!(
            parsed["nickname"], "treat-empire",
            "the written file names the nickname"
        );
        assert_eq!(parsed["ready"], true, "the written file is marked ready");
        assert_eq!(
            parsed["peer_count"], 3,
            "the written file counts three peers"
        );
        assert_eq!(
            parsed["pid"],
            process::id(),
            "the written file records this process's pid"
        );
        assert!(
            parsed["last_updated"].is_number(),
            "the written file stamps the last update time"
        );
        assert!(
            parsed.get("topic").is_none(),
            "non-topic gossips carry no topic key"
        );
        state_file.remove();
    }

    #[test]
    fn topic_string_round_trips_whole() {
        // The derived name is lossy (`www.youtube.com/watch`); the raw string
        // must survive verbatim, query string and all, so leave can echo it.
        let _guard = ::habilis_network_test_tracing::init();
        let raw = "https://www.youtube.com/watch?v=jSqCL7Npln0";
        let path = unique_path("topic");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("topic"),
            &Nickname::from("treat-empire"),
            &name("www.youtube.com/watch"),
            &author(),
        )
        .topic(Some(raw));
        state_file.write(1, true);
        let parsed: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("the state file can be read"))
                .expect("the state file the test wrote is json");
        assert_eq!(
            parsed["topic"], raw,
            "the topic is written whole to the file"
        );
        assert_eq!(
            super::read_identity(&path).topic.as_deref(),
            Some(raw),
            "the topic is read back whole from the identity"
        );
        let entry = super::read_session_entry(&path).expect("present");
        assert_eq!(
            entry.topic.as_deref(),
            Some(raw),
            "the topic is read back whole from the entry"
        );
        state_file.remove();
    }

    #[test]
    fn overwrites_on_subsequent_writes() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("overwrite");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("xyzw"),
            &Nickname::from("swift-cedar"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(0, false);
        state_file.write(1, true);
        state_file.write(7, true);
        let parsed: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("the state file can be read"))
                .expect("the state file the test wrote is json");
        assert_eq!(
            parsed["peer_count"], 7,
            "a second write updates the peer count to seven"
        );
        assert_eq!(parsed["ready"], true, "a second write keeps the file ready");
        state_file.remove();
    }

    /// The file holds the lock on the member key, so the key and the run counter are gone before a
    /// replacement can take the lock: a replacement that took it first would have its own key
    /// deleted by this cleanup. The order follows from the lock being a field of this value, which
    /// Rust drops after the body of `Drop`.
    #[cfg(unix)]
    #[test]
    fn the_lock_of_the_member_key_is_held_while_the_key_and_the_run_counter_go() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("key-lock");
        let lock_path = path.with_extension("key.lock");
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(false);
        let held: fs::File = options.open(&lock_path).expect("the lock file opens");
        held.try_lock().expect("the lock is free");
        fs::write(path.with_extension("key"), b"key").expect("a member key file");
        fs::write(path.with_extension("run"), b"7").expect("a run counter file");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("test"),
            &Nickname::from("n"),
            &name("cool-team"),
            &author(),
        )
        // shared with the loop state in production; here the file is the only holder
        .key_lock(Some(Arc::new(KeyLock::new(held))));
        let mut rival_options = fs::OpenOptions::new();
        rival_options.write(true);
        let rival: fs::File = rival_options
            .open(&lock_path)
            .expect("a second handle on the lock file");
        assert!(
            rival.try_lock().is_err(),
            "the premise: the state file holds the lock of the member key"
        );

        drop(state_file);

        assert!(
            !path.with_extension("key").exists(),
            "the cleanup deletes the member key"
        );
        assert!(
            !path.with_extension("run").exists(),
            "and the run counter beside it"
        );
        assert!(
            rival.try_lock().is_ok(),
            "the lock is free once the files are gone, so a replacement starts with its own key"
        );
        let _ = fs::remove_file(&lock_path);
    }

    #[test]
    fn remove_clears_file() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("remove");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("test"),
            &Nickname::from("n"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(0, false);
        assert!(path.exists(), "the file exists before remove is called");
        state_file.remove();
        assert!(!path.exists(), "remove deletes the file");
    }

    /// The member key and the run counter live beside the state file, named for it. A process that
    /// leaves must not leave them for the next process with the same pid: that process would take the
    /// member identity and the run count of the one that left.
    #[test]
    fn remove_clears_the_member_key_and_the_run_counter() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("remove-keys");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("test"),
            &Nickname::from("n"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(0, false);
        let beside: Vec<PathBuf> = ["key", "run", "run.tmp"]
            .map(|extension| path.with_extension(extension))
            .into();
        for file in &beside {
            fs::write(file, b"x").expect("a file beside the state file");
        }

        state_file.remove();

        for file in &beside {
            assert!(!file.exists(), "remove deletes {}", file.display());
        }
    }

    /// A run that keeps its identity leaves the member key and the run counter beside the state file: the
    /// next start on the same path is the same member. The state file and the temp file of the counter go.
    #[test]
    fn remove_keeps_the_member_key_and_the_run_counter_of_a_run_that_keeps_its_identity() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("keeps-identity");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("test"),
            &Nickname::from("n"),
            &name("cool-team"),
            &author(),
        )
        .keeps_identity(true);
        state_file.write(0, false);
        fs::write(path.with_extension("key"), b"key").expect("a member key file");
        fs::write(path.with_extension("run"), b"7").expect("a run counter file");
        fs::write(path.with_extension("run.tmp"), b"8").expect("a temp file of the counter");

        state_file.remove();

        assert!(!path.exists(), "the state file goes");
        assert!(
            !path.with_extension("run.tmp").exists(),
            "the temp file of the counter goes"
        );
        for kept in ["key", "run"] {
            assert!(
                path.with_extension(kept).exists(),
                "remove keeps the {kept} file of a run that keeps its identity"
            );
        }
        for kept in ["key", "run"] {
            let _ = fs::remove_file(path.with_extension(kept));
        }
    }

    /// The twin of the test of the lock for a run that keeps its identity: the files stay, and the lock
    /// is free once the file is gone.
    #[cfg(unix)]
    #[test]
    fn the_lock_of_the_member_key_is_freed_and_the_key_stays_for_a_run_that_keeps_its_identity() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("key-lock-kept");
        let lock_path = path.with_extension("key.lock");
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(false);
        let held: fs::File = options.open(&lock_path).expect("the lock file opens");
        held.try_lock().expect("the lock is free");
        fs::write(path.with_extension("key"), b"key").expect("a member key file");
        fs::write(path.with_extension("run"), b"7").expect("a run counter file");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("test"),
            &Nickname::from("n"),
            &name("cool-team"),
            &author(),
        )
        // shared with the loop state in production; here the file is the only holder
        .key_lock(Some(Arc::new(KeyLock::new(held))))
        .keeps_identity(true);
        let mut rival_options = fs::OpenOptions::new();
        rival_options.write(true);
        let rival: fs::File = rival_options
            .open(&lock_path)
            .expect("a second handle on the lock file");

        drop(state_file);

        assert!(path.with_extension("key").exists(), "the member key stays");
        assert!(
            path.with_extension("run").exists(),
            "and the run counter beside it"
        );
        assert!(
            rival.try_lock().is_ok(),
            "the lock is free once the state file is gone, so the next start can take it"
        );
        for kept in ["key", "run", "key.lock"] {
            let _ = fs::remove_file(path.with_extension(kept));
        }
    }

    #[test]
    fn a_superseded_run_removes_no_file_of_its_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("superseded-keeps");
        fs::write(path.with_extension("key"), b"key").expect("a member key file");
        fs::write(path.with_extension("run"), b"7").expect("a run counter file");
        let mut state_file = StateFile::new(
            path.clone(),
            &MeshId::from("test"),
            &Nickname::from("n"),
            &name("cool-team"),
            &author(),
        )
        .keeps_identity(false);
        state_file.write(0, true);
        state_file.mark_superseded(8);

        drop(state_file);

        assert!(
            path.exists(),
            "the state file stays: it says that the run was replaced"
        );
        for kept in ["key", "run"] {
            assert!(
                path.with_extension(kept).exists(),
                "the {kept} file stays: the member lives on in the newer run"
            );
            let _ = fs::remove_file(path.with_extension(kept));
        }
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn drop_removes_file() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("drop");
        {
            let state_file = StateFile::new(
                path.clone(),
                &MeshId::from("test"),
                &Nickname::from("n"),
                &name("cool-team"),
                &author(),
            );
            state_file.write(0, false);
            assert!(path.exists(), "the file exists before drop");
        }
        assert!(!path.exists(), "drop deletes the file");
    }

    #[test]
    fn creates_parent_dir() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut path = env::temp_dir();
        path.push(format!(
            "habilis-network-state-test-parent-{}",
            process::id()
        ));
        path.push("sessions");
        path.push("x.json");
        let _ = fs::remove_dir_all(path.parent().expect("the test path has a parent"));
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("test"),
            &Nickname::from("n"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(2, true);
        assert!(
            path.exists(),
            "the file is written inside the new directory"
        );
        state_file.remove();
        let _ = fs::remove_dir_all(path.parent().expect("the test path has a parent"));
    }

    #[test]
    fn replaces_existing_file() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("replace");
        fs::create_dir_all(path.parent().expect("the test path has a parent"))
            .expect("the test directory can be created");
        // A pre-existing file with stale/foreign keys is fully replaced —
        // the daemon is the sole writer, so nothing is merged or preserved.
        fs::write(&path, br#"{"name":"stale","auto_reply":false,"junk":1}"#)
            .expect("the stale state file can be written");
        let mesh = MeshId::from("fresh");
        let state_file = StateFile::new(
            path.clone(),
            &mesh,
            &Nickname::from("swift-cedar"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(3, true);
        let parsed: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("the state file can be read"))
                .expect("the state file the test wrote is json");
        assert_eq!(
            parsed["gossip"],
            mesh.as_str(),
            "the replacing write names the gossip"
        );
        assert_eq!(
            parsed["name"], "cool-team",
            "the replacing write names the team"
        );
        assert_eq!(
            parsed["nickname"], "swift-cedar",
            "the replacing write sets the nickname"
        );
        assert_eq!(
            parsed["peer_count"], 3,
            "the replacing write counts three peers"
        );
        assert!(
            parsed["last_updated"].is_number(),
            "the replacing write stamps the last update time"
        );
        assert!(
            parsed.get("auto_reply").is_none(),
            "the replacing write drops the auto-reply key"
        );
        assert!(
            parsed.get("junk").is_none(),
            "the replacing write drops the junk key"
        );
        state_file.remove();
    }

    #[test]
    fn read_snapshot_round_trips_write() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("snapshot");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("round"),
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        // Missing file → None (the caller polls and retries).
        assert!(
            super::read_snapshot(&path)
                .expect("the snapshot file reads")
                .is_none(),
            "a missing file reads as no snapshot"
        );

        state_file.write(1, false);
        let snap = super::read_snapshot(&path)
            .expect("the snapshot file reads")
            .expect("present");
        assert!(!snap.ready, "wrote ready:false");
        assert!(snap.last_updated > 0, "last_updated populated");

        state_file.write(1, true);
        assert!(
            super::read_snapshot(&path)
                .expect("the snapshot file reads")
                .expect("present")
                .ready,
            "wrote ready:true"
        );
        state_file.remove();
    }

    #[test]
    fn read_identity_carries_session_fields() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("identity");
        let mesh = MeshId::from("round");
        let state_file = StateFile::new(
            path.clone(),
            &mesh,
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(2, true);
        let identity = super::read_identity(&path);
        assert_eq!(
            identity.mesh.as_deref(),
            Some(mesh.as_str()),
            "the identity carries the mesh"
        );
        assert_eq!(
            identity.name.as_deref(),
            Some("cool-team"),
            "the identity carries the team name"
        );
        assert_eq!(
            identity.nickname.as_deref(),
            Some("treat-empire"),
            "the identity carries the nickname"
        );
        state_file.remove();
    }

    #[test]
    fn read_session_entry_round_trips_write() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("session-entry");
        let mesh = MeshId::from("round");
        let state_file = StateFile::new(
            path.clone(),
            &mesh,
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        state_file.write(2, true);
        let entry = super::read_session_entry(&path).expect("present");
        assert_eq!(
            entry.mesh.as_deref(),
            Some(mesh.as_str()),
            "the entry carries the mesh"
        );
        assert_eq!(
            entry.name.as_deref(),
            Some("cool-team"),
            "the entry carries the team name"
        );
        assert_eq!(
            entry.nickname.as_deref(),
            Some("treat-empire"),
            "the entry carries the nickname"
        );
        assert_eq!(
            entry.pid,
            Some(process::id()),
            "the entry carries this process's pid"
        );
        state_file.remove();
    }

    #[test]
    fn read_session_entry_tolerates_a_pre_pid_file() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("session-entry-old");
        fs::create_dir_all(path.parent().expect("the test path has a parent"))
            .expect("the test directory can be created");
        fs::write(
            &path,
            r#"{"last_updated":1,"name":"old","nickname":"n-n","peer_count":1,"ready":true,"gossip":"old"}"#,
        )
        .expect("the test state file can be written");
        let entry = super::read_session_entry(&path).expect("present");
        assert_eq!(
            entry.mesh.as_deref(),
            Some("old"),
            "an old entry without a pid still reads its mesh"
        );
        assert_eq!(entry.pid, None, "an old entry without a pid has no pid");
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn read_session_entry_is_none_on_missing_or_malformed() {
        let _guard = ::habilis_network_test_tracing::init();
        let missing = unique_path("session-entry-missing");
        assert!(
            super::read_session_entry(&missing).is_none(),
            "a missing session file reads as no entry"
        );
        let malformed = unique_path("session-entry-malformed");
        fs::create_dir_all(malformed.parent().expect("the test path has a parent"))
            .expect("the test directory can be created");
        fs::write(&malformed, b"not json").expect("the malformed state file can be written");
        assert!(
            super::read_session_entry(&malformed).is_none(),
            "a malformed session file reads as no entry"
        );
        let _ = fs::remove_file(&malformed);
    }

    #[test]
    fn read_identity_is_all_none_on_a_missing_file() {
        // Best-effort: a missing/identity-less file yields all-None, so the
        // gate's JSON omits the keys rather than printing nulls.
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("identity-missing");
        let identity = super::read_identity(&path);
        assert!(
            identity.mesh.is_none(),
            "a missing file gives an identity with no mesh"
        );
        assert!(
            identity.name.is_none(),
            "a missing file gives an identity with no name"
        );
        assert!(
            identity.nickname.is_none(),
            "a missing file gives an identity with no nickname"
        );
    }

    /// `last_updated` is a JSON integer that a script holds exactly: the writer stops at 2^53 - 1 for a clock past it, and the reader refuses a
    /// file whose value is above it, as the daemon record does.
    #[test]
    fn last_updated_stops_at_the_bound_when_written_and_is_refused_above_it_when_read() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("bound");
        fs::create_dir_all(path.parent().expect("the test path has a parent"))
            .expect("the test directory can be created");
        let state_file = StateFile::new(
            path.clone(),
            &MeshId::from("bound"),
            &Nickname::from("treat-empire"),
            &name("cool-team"),
            &author(),
        );
        let bound = i64::try_from(MAX_SAFE_INTEGER).expect("the bound is an i64");

        for (secs, written) in [
            (1_776_720_604, 1_776_720_604),
            (bound, bound),
            (bound + 1, bound),
            (i64::MAX, bound),
        ] {
            let document = state_file
                .document(1, true, 7, UnixSecs::from(secs))
                .expect("the document is built");
            let value: serde_json::Value =
                serde_json::from_slice(&document).expect("the document is JSON");
            assert_eq!(
                value["last_updated"].as_i64(),
                Some(written),
                "a clock of {secs} is written as {written}"
            );
        }

        for (text, accepted) in [
            (r#"{"ready":true,"last_updated":9007199254740991}"#, true),
            (r#"{"ready":true,"last_updated":9007199254740992}"#, false),
        ] {
            fs::write(&path, text).expect("the state file can be written");
            assert_eq!(
                super::read_snapshot(&path).is_ok(),
                accepted,
                "{text}: read or refused"
            );
        }
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn read_snapshot_errors_on_malformed() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = unique_path("malformed");
        fs::create_dir_all(path.parent().expect("the test path has a parent"))
            .expect("the test directory can be created");
        // Not JSON.
        fs::write(&path, b"not json").expect("the malformed state file can be written");
        assert!(
            super::read_snapshot(&path).is_err(),
            "a malformed snapshot reads as an error"
        );
        // JSON object missing the `ready` / `last_updated` fields the gate needs.
        fs::write(&path, r#"{"gossip":"x","name":"n"}"#)
            .expect("the test state file can be written");
        assert!(
            super::read_snapshot(&path).is_err(),
            "a malformed snapshot reads as an error"
        );
        // Has `ready` but still missing `last_updated`.
        fs::write(&path, r#"{"ready":true,"gossip":"round"}"#)
            .expect("the test state file can be written");
        assert!(
            super::read_snapshot(&path).is_err(),
            "a malformed snapshot reads as an error"
        );
        let _ = fs::remove_file(&path);
    }
}

/// Why a state file cannot be read as a snapshot.
///
/// # Examples
///
/// A state file that exists but cannot be read is an error, not a missing file.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::state_file::read_snapshot;
///
/// assert!(read_snapshot(Path::new("/")).is_err());
/// ```
#[derive(Debug)]
#[non_exhaustive]
#[must_use]
pub enum StateFileError {
    /// The file exists but cannot be read.
    Unreadable {
        /// The file.
        path: PathBuf,
        /// The read error.
        source: Box<dyn error::Error + Send + Sync>,
    },
    /// The file is not valid JSON.
    Unparsable {
        /// The file.
        path: PathBuf,
        /// The parse error.
        source: Box<dyn error::Error + Send + Sync>,
    },
    /// The file lacks a field the snapshot needs.
    MissingField {
        /// The file.
        path: PathBuf,
        /// The field and its type, for example: bool field `ready`.
        what: &'static str,
    },
}

impl fmt::Display for StateFileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable { path, .. } => write!(formatter, "reading {}", path.display()),
            Self::Unparsable { path, .. } => write!(formatter, "parsing {}", path.display()),
            Self::MissingField { path, what } => {
                write!(formatter, "state file {} missing {what}", path.display())
            }
        }
    }
}

impl error::Error for StateFileError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Unreadable { source, .. } | Self::Unparsable { source, .. } => {
                Some(source.as_ref())
            }
            Self::MissingField { .. } => None,
        }
    }
}
