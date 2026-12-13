//! Deferred log sink. The subscriber is built before argv is parsed,
//! so logs are buffered in memory until `attach` learns the mesh id +
//! nickname, then the per-member file (socket-parity name) is opened
//! truncating, the buffer flushed, and writes pass through. A run that
//! never attaches (transient `msg`/`poll`/`mcp`, or startup failing
//! before identity) flushes to stderr instead — diagnostics are never
//! lost, memory never grows unbounded.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use habilis_network_util::{log_config, private_temp};
use tracing_subscriber::fmt::MakeWriter;

use habilis_network_protocol::{MeshId, Nickname};
use std::fmt;
use std::fmt::Debug;

/// Pending-buffer ceiling. `create`/`join` attach within sub-second (a
/// few KB); a long non-attaching process (`mcp`) hits this and flips
/// to stderr write-through — bounded memory, no file.
const LOG_BUF_CAP: usize = 1 << 20;

enum State {
    Pending(Vec<u8>),
    /// Writing to the per-member file. `written`/`max` bound its size:
    /// at the cap the file rotates to `<path>.1` (see [`rotate`]). `max
    /// == 0` disables rotation.
    Attached {
        file: fs::File,
        path: PathBuf,
        written: u64,
        max: u64,
    },
    Stderr,
}

/// Rotate `path` → `<path>.1` (overwriting any prior backup) and reopen
/// `path` truncating. Bounds disk to `2 × max` per member while keeping
/// the most recent ≥`max` bytes of history.
fn rotate(path: &Path, reopen: impl FnOnce(&Path) -> io::Result<fs::File>) -> io::Result<fs::File> {
    let mut backup = path.as_os_str().to_owned();
    backup.push(".1");
    let backup = PathBuf::from(backup);
    let renamed = fs::rename(path, &backup).is_ok();
    reopen(path).inspect_err(|_| {
        // The caller keeps writing through its old handle, which now points
        // at the backup. Move it back so that handle stays on `path`. Only
        // when it moved: otherwise `backup` is a stale file from an earlier
        // rotation.
        if renamed {
            let _ = fs::rename(&backup, path);
        }
    })
}

/// Owner-only, at a fresh real inode: the log records the mesh's nicknames, peers and (with
/// `--log-raw`) message bodies, so it must not be world-readable, and `path` must never be
/// opened through whatever a local attacker planted there (review round 2, R9) — a predictable
/// name (`<mesh-prefix>/<nick>.tracing.log`) a stranger could pre-plant a symlink at. The
/// create-an-unpredictable-sibling-then-rename-onto-`path` pattern
/// (`habilis_network_util::private_temp::create_private_temp`) sidesteps that: `rename` replaces
/// whatever directory entry sits at `path`, symlink or not, rather than opening through it.
fn open_truncated(path: &Path) -> io::Result<fs::File> {
    let (temp, file) = private_temp::create_private_temp(path, 8)?;
    fs::rename(&temp, path).inspect_err(|_| {
        let _ = fs::remove_file(&temp);
    })?;
    Ok(file)
}

/// Sweep a crash leftover of a past attach of `path`, then open it: a crash between a past
/// `create_private_temp` open and its own `rename` leaves a stray sibling with a random name
/// behind forever; attaching is the only time it can be swept (security assessment R9).
fn sweep_stale_siblings_then_open(path: &Path) -> io::Result<fs::File> {
    if let (Some(parent), Some(final_name)) = (path.parent(), path.file_name()) {
        private_temp::remove_stale_temp_files_in(parent, private_temp::exact_name(final_name));
    }
    open_truncated(path)
}

/// Rotate the attached file once `written` reaches `max` (`max == 0`
/// disables rotation). Best-effort: on rotate failure keep the current file
/// (temporarily over cap) and retry a little later — never drop the sink.
fn maybe_rotate(file: &mut fs::File, path: &Path, written: &mut u64, max: u64) {
    maybe_rotate_with(file, path, written, max, open_truncated);
}

fn maybe_rotate_with(
    file: &mut fs::File,
    path: &Path,
    written: &mut u64,
    max: u64,
    reopen: impl FnOnce(&Path) -> io::Result<fs::File>,
) {
    if max == 0 || *written < max {
        return;
    }
    match rotate(path, reopen) {
        Ok(rotated) => {
            *file = rotated;
            *written = 0;
        }
        // Retry after another max / 8 bytes, not on every line: a full disk
        // fails each attempt, and each costs two renames and an open.
        Err(_) => *written = max - max / 8,
    }
}

/// A handle to the log file. Clones write to the same file.
#[derive(Clone)]
// the clones of the sink write to one state, and the global sink holds one
pub struct LogSink(Arc<Mutex<State>>);

impl Debug for LogSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("LogSink").finish_non_exhaustive()
    }
}

static SINK: OnceLock<LogSink> = OnceLock::new();

/// Build the sink and register it process-globally. Called once by
/// `main` before subscriber init.
pub fn install() -> LogSink {
    // the global sink and the caller share one state
    let sink = LogSink(Arc::new(Mutex::new(State::Pending(Vec::new()))));
    let _ = SINK.set(sink.clone());
    sink
}

/// Identity resolved: open `<mesh-prefix>/<nick>.tracing.log` (truncate),
/// flush the buffer, pass through after. First-attach-wins — already
/// `Attached`/`Stderr` is a no-op.
pub fn attach(mesh: &MeshId, nickname: &Nickname) {
    let Some(sink) = SINK.get() else { return };
    sink.open(log_config::log_file_path(mesh.as_str(), nickname.as_str()));
}

impl LogSink {
    fn open(&self, path: PathBuf) {
        let mut state = self.0.lock().expect("log sink poisoned");
        if !matches!(*state, State::Pending(_)) {
            return;
        }
        // Validate the private base and create the log dir, failing closed: if a
        // squatted/symlinked base is detected, `ensure_parent_private` errors and
        // we fall through to the stderr path below rather than following the
        // symlink. A `--log-dir` override outside the base is not gated.
        // `open_truncated` (review round 2, R9) guards the file itself the same way: a planted
        // symlink or stranger's file at the log path is replaced, never opened through.
        let base = log_config::configured_base();
        let opened = habilis_network_util::ensure_parent_private(base.as_deref(), &path)
            .and_then(|()| sweep_stale_siblings_then_open(&path));
        match opened {
            Ok(mut file) => {
                let mut written = 0u64;
                if let State::Pending(buffer) = &*state {
                    let _ = file.write_all(buffer);
                    let _ = file.flush();
                    written = buffer.len() as u64;
                }
                *state = State::Attached {
                    file,
                    path,
                    written,
                    max: log_config::log_max_bytes(),
                };
            }
            Err(error) => {
                // Not `eprintln!`: it panics when stderr itself is on a full disk.
                let _ = writeln!(
                    io::stderr(),
                    "warning: cannot open log file {}: {error}; logging to stderr",
                    path.display()
                );
                drain_to_stderr(&mut state);
            }
        }
    }
}

/// Process ending without ever attaching — a transient command
/// (`msg`/`poll`/`mcp`) or startup failing before identity. Flush
/// buffered diagnostics to stderr so they aren't lost.
///
/// # Panics
/// If the log-sink mutex is poisoned by a panic in another thread.
pub fn flush_pending_to_stderr() {
    if let Some(sink) = SINK.get() {
        let mut state = sink.0.lock().expect("log sink poisoned");
        if matches!(*state, State::Pending(_)) {
            drain_to_stderr(&mut state);
        }
    }
}

fn drain_to_stderr(state: &mut State) {
    if let State::Pending(buffer) = state {
        let _ = io::stderr().write_all(buffer);
        let _ = io::stderr().flush();
    }
    *state = State::Stderr;
}

impl Write for LogSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut state = self.0.lock().expect("log sink poisoned");
        match &mut *state {
            State::Pending(buffer) => {
                if buffer.len() + bytes.len() > LOG_BUF_CAP {
                    let mut err = io::stderr();
                    let _ = err.write_all(buffer);
                    let _ = err.write_all(bytes);
                    let _ = err.flush();
                    *state = State::Stderr;
                } else {
                    buffer.extend_from_slice(bytes);
                }
            }
            State::Attached {
                file,
                path,
                written,
                max,
            } => {
                file.write_all(bytes)?;
                *written += bytes.len() as u64;
                maybe_rotate(file, path, written, *max);
            }
            State::Stderr => io::stderr().write_all(bytes)?,
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut state = self.0.lock().expect("log sink poisoned");
        match &mut *state {
            State::Attached { file, .. } => file.flush(),
            State::Stderr => io::stderr().flush(),
            State::Pending(_) => Ok(()),
        }
    }
}

// `make_writer` returns a cheap `Arc`-clone (no per-event heap alloc /
// dyn dispatch); interior mutability is the `Mutex<State>`.
impl<'writer> MakeWriter<'writer> for LogSink {
    type Writer = Self;
    fn make_writer(&'writer self) -> Self::Writer {
        self.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use super::{LogSink, State};

    use std::{env, io, path, process};
    fn failing_reopen(_: &path::Path) -> io::Result<fs::File> {
        Err(io::Error::other("no space left on device"))
    }

    fn backup_of(path: &path::Path) -> PathBuf {
        let mut backup = path.as_os_str().to_owned();
        backup.push(".1");
        PathBuf::from(backup)
    }

    fn unique_dir(tag: &str) -> PathBuf {
        env::temp_dir().join(format!("habilis-network-logging-{tag}-{}", process::id()))
    }

    /// Review round 2, R9: `open_truncated` used a plain create+truncate open with no
    /// `O_NOFOLLOW`, so a symlink planted at the log path (predictable: `<mesh-prefix>/<nick>
    /// .tracing.log`) was followed and its target truncated — an attacker with write access to
    /// the log directory could point the log at, say, another member's own files and have them
    /// clobbered the instant that member's daemon attached its sink.
    #[test]
    fn a_symlink_at_the_log_path_is_never_followed_or_truncated_through() {
        use std::os::unix::fs as unix_fs;

        let _guard = ::habilis_network_test_tracing::init();
        let dir = unique_dir("symlink");
        fs::create_dir_all(&dir).expect("test dir");
        let path = dir.join("member.tracing.log");
        let victim = dir.join("victim");
        fs::write(&victim, b"untouched").expect("victim file written");
        unix_fs::symlink(&victim, &path).expect("symlink planted at the log path");

        let result = super::open_truncated(&path);

        let victim_contents = fs::read(&victim).unwrap_or_default();
        let _ = fs::remove_dir_all(&dir);

        assert!(
            result.is_ok(),
            "the open must still succeed, onto a fresh real file, not fail outright"
        );
        assert_eq!(
            victim_contents, b"untouched",
            "a symlink at the log path must never be followed or truncated through"
        );
    }

    #[test]
    fn failed_reopen_keeps_the_handle_on_the_active_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-reopen-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("rot.log");
        let mut file = fs::File::create(&path).expect("open test log");
        let mut written = 100u64;
        super::maybe_rotate_with(&mut file, &path, &mut written, 100, failing_reopen);
        file.write_all(b"after the failed rotation")
            .expect("write through the kept handle");
        let active = fs::read(&path);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            active.expect("read the active path"),
            b"after the failed rotation",
            "a failed reopen keeps the active handle on the active path"
        );
    }

    #[test]
    fn failed_reopen_leaves_a_stale_backup_when_the_first_rename_failed() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-stale-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        // No file at `path`, so the first rename fails; `.1` is from an
        // earlier rotation.
        let path = dir.join("rot.log");
        fs::write(backup_of(&path), b"old backup").expect("write stale backup");
        let _ = super::rotate(&path, failing_reopen);
        let active_exists = path.exists();
        let backup = fs::read(backup_of(&path));
        let _ = fs::remove_dir_all(&dir);
        assert!(
            !active_exists,
            "the stale backup must not move onto the active path"
        );
        assert_eq!(
            backup.expect("stale backup kept"),
            b"old backup",
            "a failed reopen leaves a stale backup when the first rename failed"
        );
    }

    #[test]
    fn failed_reopen_defers_the_next_rotation() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-defer-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("rot.log");
        let mut file = fs::File::create(&path).expect("open test log");
        let max = 800u64;
        let mut written = max;
        super::maybe_rotate_with(&mut file, &path, &mut written, max, failing_reopen);
        let _ = fs::remove_dir_all(&dir);
        assert!(
            written < max,
            "a failed rotation must not retry on the next line, written = {written}"
        );
    }

    #[test]
    fn attached_file_rotates_at_cap() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("rot.log");
        let mut options = fs::OpenOptions::new();
        options.create(true).write(true).truncate(true);
        let file: fs::File = options.open(&path).expect("open test log");
        let max = 100u64;
        // the sink clones share its state, as in production
        let mut sink = LogSink(Arc::new(Mutex::new(State::Attached {
            file,
            path: path.clone(),
            written: 0,
            max,
        })));

        // Write well past the cap so at least one rotation fires.
        for _ in 0..10 {
            sink.write_all(&[b'x'; 30]).expect("write");
        }
        sink.flush().expect("flush");

        let active = fs::metadata(&path).expect("stat active").len();
        assert!(
            active < max,
            "active file must stay under the cap, got {active}"
        );
        let mut backup = path.as_os_str().to_owned();
        backup.push(".1");
        assert!(
            PathBuf::from(backup).exists(),
            "rotation backup `<path>.1` must exist"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
