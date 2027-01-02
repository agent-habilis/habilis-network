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
use std::time::{Duration, Instant};

use crate::rotation::{self, PendingStep};
use habilis_network_util::{FileStem, log_config};
use tracing_subscriber::fmt::MakeWriter;

use habilis_network_protocol::{MeshId, Nickname};
use std::fmt;
use std::fmt::Debug;

/// Pending-buffer ceiling. `create`/`join` attach within sub-second (a
/// few KB); a long non-attaching process (`mcp`) hits this and flips
/// to stderr write-through — bounded memory, no file.
const LOG_BUF_CAP: usize = 1 << 20;

/// The least time between two checks that the path still names the open file. A cleaner of the temp folder deletes a
/// log whose times are all old, and the sink then writes to a file that no path names. The check costs two `stat`
/// calls, so it runs once a second at most and not on each line.
const PATH_CHECK_EVERY: Duration = Duration::from_secs(1);

enum State {
    Pending(Vec<u8>),
    /// Writing to the per-member file. `written`/`max` bound its size:
    /// at the cap the file rotates to `<path>.1` (see [`rotate`]). `max
    /// == 0` disables rotation. `checked` is the time of the last check that `path` names `file`.
    Attached {
        file: fs::File,
        path: PathBuf,
        written: u64,
        max: u64,
        checked: Instant,
    },
    Stderr,
}

/// Rotate `path` → `<path>.1` (overwriting any prior backup) and make
/// a new log at `path`. Bounds disk to `2 × max` per member while keeping
/// the most recent ≥`max` bytes of history.
fn rotate(path: &Path, reopen: impl FnOnce(&Path) -> io::Result<fs::File>) -> io::Result<fs::File> {
    let mut backup = path.as_os_str().to_owned();
    backup.push(".1");
    let backup = PathBuf::from(backup);
    // A rename that fails (a folder at `<path>.1`) moves nothing, and the caller keeps its handle.
    fs::rename(path, &backup)?;
    reopen(path).inspect_err(|_| {
        // The caller keeps writing through its old handle, which now points
        // at the backup. Move it back so that handle stays on `path`.
        let _ = fs::rename(&backup, path);
    })
}

/// Open the log at `path` in its private folder, cut to empty, and make the folder if it is gone. If a squatted or
/// symlinked base is found, `ensure_parent_private` fails, and the caller does not follow the symlink. A `--log-dir`
/// override outside the base is not checked. The log is 0600, and no open of the log follows a link at its path.
fn open_private(path: &Path) -> io::Result<fs::File> {
    ensure_folder(path)?;
    open_truncated(path)
}

fn ensure_folder(path: &Path) -> io::Result<()> {
    let base = log_config::configured_base();
    habilis_network_util::ensure_parent_private(base.as_deref(), path)
}

/// If `path` names no file (a cleaner deleted the log), make the log again at `path`, so that the next lines are on
/// disk. Only a path that names no file gets a new log: a file, a FIFO or a link that another put at the path is not
/// the log of this member, so the sink keeps its old handle, writes nothing into that file, and checks again later.
fn reopen_if_moved(file: &mut fs::File, path: &Path, written: &mut u64) {
    if fs::symlink_metadata(path).is_ok() {
        return;
    }
    let Ok(made) = ensure_folder(path).and_then(|()| open_new(path)) else {
        return;
    };
    *file = made;
    *written = 0;
}

/// The cut comes after the open, so only a regular file at the path is cut.
fn open_truncated(path: &Path) -> io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.create(true).write(true);
    let file = open_log(path, &mut options)?;
    file.set_len(0)?;
    Ok(file)
}

fn open_new(path: &Path) -> io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    open_log(path, &mut options)
}

fn open_log(path: &Path, options: &mut fs::OpenOptions) -> io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;

    // Owner-only: the log records the mesh's nicknames, peers and (with
    // `--log-raw`) message bodies, so it must not be world-readable.
    habilis_network_util::open_regular_file(options.mode(0o600), path)
}

/// Rotate the attached file once `written` reaches `max` (`max == 0`
/// disables rotation). Best-effort: on rotate failure keep the current file
/// (temporarily over cap) and retry a little later — never drop the sink.
fn maybe_rotate(file: &mut fs::File, path: &Path, written: &mut u64, max: u64) {
    maybe_rotate_with(file, path, written, max, open_new);
}

fn maybe_rotate_with(
    file: &mut fs::File,
    path: &Path,
    written: &mut u64,
    max: u64,
    reopen: impl FnOnce(&Path) -> io::Result<fs::File>,
) {
    if !rotation::is_due(*written, max) {
        return;
    }
    match rotate(path, reopen) {
        Ok(rotated) => {
            *file = rotated;
            *written = 0;
        }
        // Retry after another eighth of the cap, not on every line: see `rotation`.
        Err(_) => *written = rotation::written_after_failure(max),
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

/// Identity resolved: open `<mesh stem>/<nickname stem>.tracing.log` (truncate),
/// flush the buffer, pass through after. First-attach-wins — already
/// `Attached`/`Stderr` is a no-op.
pub fn attach(mesh: &MeshId, nickname: &Nickname) {
    let Some(sink) = SINK.get() else { return };
    sink.open(log_config::log_file_path(
        &FileStem::of_mesh(mesh.as_str()),
        &FileStem::of_nickname(nickname.as_str()),
    ));
}

impl LogSink {
    fn open(&self, path: PathBuf) {
        let mut state = self.0.lock().expect("log sink poisoned");
        if !matches!(*state, State::Pending(_)) {
            return;
        }
        // A failed open falls through to the stderr path below.
        match open_private(&path) {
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
                    checked: Instant::now(),
                };
            }
            Err(error) => {
                warn_on_stderr(&format!(
                    "warning: cannot open log file {}: {error}; logging to stderr",
                    path.display()
                ));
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

/// Writes `line` to stderr. Not `eprintln!`: it panics when stderr itself is on a full disk.
#[cfg(not(test))]
fn warn_on_stderr(line: &str) {
    let _ = writeln!(io::stderr(), "{line}");
}

/// Writes `line` to the output of the test. The test harness captures `eprintln!` only.
#[cfg(test)]
fn warn_on_stderr(line: &str) {
    eprintln!("{line}");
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
                match PendingStep::of(buffer.len(), bytes.len(), LOG_BUF_CAP) {
                    PendingStep::Spill => {
                        let mut err = io::stderr();
                        let _ = err.write_all(buffer);
                        let _ = err.write_all(bytes);
                        let _ = err.flush();
                        *state = State::Stderr;
                    }
                    PendingStep::Keep => buffer.extend_from_slice(bytes),
                }
            }
            State::Attached {
                file,
                path,
                written,
                max,
                checked,
            } => {
                if checked.elapsed() >= PATH_CHECK_EVERY {
                    *checked = Instant::now();
                    reopen_if_moved(file, path, written);
                }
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
    use std::io::Write;
    use std::os::unix::fs as unix_fs;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};
    use std::{fs, thread};

    use super::{LogSink, PATH_CHECK_EVERY, State};

    use std::{env, io, path, process};
    fn failing_reopen(_: &path::Path) -> io::Result<fs::File> {
        Err(io::Error::other("no space left on device"))
    }

    fn backup_of(path: &path::Path) -> PathBuf {
        let mut backup = path.as_os_str().to_owned();
        backup.push(".1");
        PathBuf::from(backup)
    }

    /// A sink that is not pending is not attached again: its state stays and no file is made.
    #[test]
    fn a_sink_that_writes_to_stderr_is_not_attached() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-open-{}", process::id()));
        let path = dir.join("never.log");
        // the clones of a sink share its state, as in production
        let sink = LogSink(Arc::new(Mutex::new(State::Stderr)));

        sink.open(path.clone());

        assert!(
            matches!(*sink.0.lock().expect("lock"), State::Stderr),
            "an attach after the first one changes nothing"
        );
        assert!(
            !path.exists(),
            "an attach after the first one makes no file"
        );
    }

    /// A few bytes written before the file is known wait in the buffer: the buffer cap is far above them.
    #[test]
    fn a_few_bytes_before_the_file_wait_in_the_buffer() {
        let _guard = ::habilis_network_test_tracing::init();
        // the clones of a sink share its state, as in production
        let mut sink = LogSink(Arc::new(Mutex::new(State::Pending(Vec::new()))));

        sink.write_all(b"before the file").expect("write");

        assert!(
            matches!(&*sink.0.lock().expect("lock"), State::Pending(buffer) if buffer == b"before the file"),
            "the bytes must wait in the pending buffer"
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

    /// A cap under 8 bytes has no eighth to wait for: the wait after a failed rotation must still be some bytes, or the
    /// next line retries at once.
    #[test]
    fn a_failed_rotation_of_a_tiny_cap_still_defers_the_next_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-tiny-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("rot.log");
        let mut file = fs::File::create(&path).expect("open test log");
        for max in 1..8u64 {
            let mut written = max;
            super::maybe_rotate_with(&mut file, &path, &mut written, max, failing_reopen);
            assert!(
                written < max,
                "a failed rotation must not retry on the next line, max = {max}, written = {written}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// The macOS cleaner of the temp folder deletes a log whose times are all old. The next check must open the log at its
    /// path again, or every later line goes to a file that no path names.
    #[test]
    fn a_line_after_a_cleaner_deleted_the_log_is_written_to_the_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir =
            env::temp_dir().join(format!("habilis-network-logsink-deleted-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("deleted.log");
        let file = fs::File::create(&path).expect("open test log");
        let long_ago = Instant::now()
            .checked_sub(PATH_CHECK_EVERY)
            .expect("an instant one check ago");
        // the sink clones share its state, as in production
        let state = Arc::new(Mutex::new(State::Attached {
            file,
            path: path.clone(),
            written: 0,
            max: 0,
            checked: long_ago,
        }));
        let mut sink = LogSink(Arc::clone(&state));
        sink.write_all(b"before the cleaner\n").expect("write");
        fs::remove_file(&path).expect("delete the log as the cleaner does");
        if let State::Attached { checked, .. } = &mut *state.lock().expect("lock the sink state") {
            *checked = long_ago;
        }

        sink.write_all(b"after the cleaner\n").expect("write");
        sink.flush().expect("flush");

        let on_disk = fs::read(&path);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            on_disk.expect("the log is at its path again"),
            b"after the cleaner\n",
            "the line after the delete is on disk at the path of the log"
        );
    }

    /// A sink attached to a log at `path`, whose next line checks the path.
    fn sink_due_for_a_check(path: &path::Path) -> (LogSink, Arc<Mutex<State>>) {
        let file = fs::File::create(path).expect("open test log");
        let long_ago = Instant::now()
            .checked_sub(PATH_CHECK_EVERY)
            .expect("an instant one check ago");
        // the sink clones share its state, as in production
        let state = Arc::new(Mutex::new(State::Attached {
            file,
            path: path.to_path_buf(),
            written: 0,
            max: 0,
            checked: long_ago,
        }));
        (LogSink(Arc::clone(&state)), state)
    }

    // Another file took the path of the log, readable by all: the sink writes no line into it, and keeps its bytes.
    #[test]
    fn a_file_that_took_the_path_of_the_log_gets_no_line() {
        use std::os::unix::fs::PermissionsExt as _;

        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-taken-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("taken.log");
        let (mut sink, _state) = sink_due_for_a_check(&path);
        fs::remove_file(&path).expect("delete the log");
        fs::write(&path, b"another file\n").expect("another file takes the path");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("readable by all");

        sink.write_all(b"a line\n").expect("write");
        sink.flush().expect("flush");

        let on_disk = fs::read(&path);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            on_disk.expect("the file is at the path"),
            b"another file\n",
            "the sink wrote a line into a file that another put at the path of the log"
        );
    }

    // A FIFO with no reader took the path of the log: a write does not wait for a reader.
    #[test]
    fn a_fifo_at_the_path_of_the_log_does_not_stop_a_write() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-fifo-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("fifo.log");
        let (sink, _state) = sink_due_for_a_check(&path);
        fs::remove_file(&path).expect("delete the log");
        let made = process::Command::new("mkfifo").arg(&path).status();
        assert!(
            made.is_ok_and(|status| status.success()),
            "mkfifo made no FIFO at {}",
            path.display()
        );

        let (done_tx, done_rx) = mpsc::channel();
        let name: String = thread::current().name().unwrap_or_default().to_owned();
        let writer = thread::Builder::new().name(name).spawn(move || {
            let mut sink = sink;
            let written: io::Result<()> = sink.write_all(b"a line\n").and_then(|()| sink.flush());
            let _ = done_tx.send(written.is_ok());
        });
        let done = done_rx.recv_timeout(Duration::from_secs(2));
        // A write that still waits on the FIFO goes on once a reader opens it, so the thread ends. The open is to
        // read and write, so it does not wait for a writer when no write waits.
        let reader: Option<io::Result<fs::File>> = done.is_err().then(|| open_fifo_end(&path));
        drop(writer.map(thread::JoinHandle::join));
        drop(reader);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            done,
            Ok(true),
            "the write waited for a reader of the FIFO at the path of the log"
        );
    }

    // A link took the path of the log: the sink does not open the file that it points to.
    #[test]
    fn a_link_at_the_path_of_the_log_is_not_followed() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("habilis-network-logsink-link-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("linked.log");
        let target = dir.join("target");
        fs::write(&target, b"not a log\n").expect("a file of another owner");
        let (mut sink, _state) = sink_due_for_a_check(&path);
        fs::remove_file(&path).expect("delete the log");
        unix_fs::symlink(&target, &path).expect("a link takes the path");

        sink.write_all(b"a line\n").expect("write");
        sink.flush().expect("flush");

        let target_bytes = fs::read(&target);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            target_bytes.expect("the target is there"),
            b"not a log\n",
            "the reopen followed the link at the path of the log"
        );
    }

    /// A FIFO with no reader at the path of the log when the sink attaches: the attach does not wait for a reader,
    /// and the sink writes to stderr.
    #[test]
    fn an_attach_to_a_fifo_with_no_reader_does_not_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!(
            "habilis-network-logsink-fifo-start-{}",
            process::id()
        ));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("fifo-start.log");
        make_fifo(&path);
        // the clones of a sink share its state, as in production
        let sink = LogSink(Arc::new(Mutex::new(State::Pending(Vec::new()))));

        let (done_tx, done_rx) = mpsc::channel();
        let name: String = thread::current().name().unwrap_or_default().to_owned();
        let attach_sink = sink.clone();
        let attach_path = path.clone();
        let attach = thread::Builder::new().name(name).spawn(move || {
            attach_sink.open(attach_path);
            let _ = done_tx.send(());
        });
        let done = done_rx.recv_timeout(Duration::from_secs(2));
        // An open that still waits on the FIFO goes on once a reader opens it, so the thread ends.
        let reader: Option<io::Result<fs::File>> = done.is_err().then(|| open_fifo_end(&path));
        drop(attach.map(thread::JoinHandle::join));
        drop(reader);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            done,
            Ok(()),
            "the attach waited for a reader of the FIFO at the path of the log"
        );
        assert!(
            matches!(*sink.0.lock().expect("lock"), State::Stderr),
            "a sink that cannot open its log writes to stderr"
        );
    }

    /// A FIFO that a reader holds open at the path of the log when the sink attaches: the sink does not take a file
    /// that is not a regular file, and it writes to stderr.
    #[test]
    fn an_attach_to_a_file_that_is_not_regular_writes_to_stderr() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!(
            "habilis-network-logsink-irregular-{}",
            process::id()
        ));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("irregular.log");
        make_fifo(&path);
        // An open to read and write does not wait for the other end of a FIFO.
        let reader: fs::File = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("a reader holds the FIFO open");
        // the clones of a sink share its state, as in production
        let sink = LogSink(Arc::new(Mutex::new(State::Pending(Vec::new()))));

        sink.open(path);

        drop(reader);
        let _ = fs::remove_dir_all(&dir);
        assert!(
            matches!(*sink.0.lock().expect("lock"), State::Stderr),
            "the sink took a file at the path of the log that is not a regular file"
        );
    }

    /// The backup path `<log>.1` is a folder, so the rename of a rotation fails, and a file readable by all took the
    /// path of the log. The rotation keeps its handle, and it does not cut that file.
    #[test]
    fn a_rotation_that_cannot_rename_keeps_the_file_at_the_path() {
        use std::os::unix::fs::PermissionsExt as _;

        let _guard = ::habilis_network_test_tracing::init();
        let dir =
            env::temp_dir().join(format!("habilis-network-logsink-rot-dir-{}", process::id()));
        let _ = fs::create_dir_all(&dir);
        let path = dir.join("rot.log");
        fs::create_dir_all(backup_of(&path).join("inside")).expect("a folder at the backup path");
        let file = fs::File::create(&path).expect("open test log");
        let max = 100u64;
        // the sink clones share its state, as in production
        let mut sink = LogSink(Arc::new(Mutex::new(State::Attached {
            file,
            path: path.clone(),
            written: 0,
            max,
            checked: Instant::now(),
        })));
        fs::remove_file(&path).expect("delete the log");
        fs::write(&path, b"another file\n").expect("another file takes the path");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("readable by all");

        sink.write_all(&[b'x'; 120]).expect("write past the cap");
        sink.flush().expect("flush");

        let on_disk = fs::read(&path);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            on_disk.expect("the file is at the path"),
            b"another file\n",
            "the rotation cut a file that another put at the path of the log"
        );
    }

    /// An open of the FIFO at `path` to read and write, which does not wait for the other end.
    fn open_fifo_end(path: &path::Path) -> io::Result<fs::File> {
        fs::OpenOptions::new().read(true).write(true).open(path)
    }

    fn make_fifo(path: &path::Path) {
        let made = process::Command::new("mkfifo").arg(path).status();
        assert!(
            made.is_ok_and(|status| status.success()),
            "mkfifo made no FIFO at {}",
            path.display()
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
            checked: Instant::now(),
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
