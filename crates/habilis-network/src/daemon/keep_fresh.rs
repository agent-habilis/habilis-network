//! The files of a live run that a cleaner of old temp files must not delete, and the restore of each one that it
//! deleted.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, UTIME_NOW, UTIME_OMIT, futimens, utimensat};
use rustix::io::Errno;
use zeroize::Zeroizing;

use super::daemon_lock::DaemonLock;
use super::key_lock::KeyLock;
use super::setup::{self, LockTry};
use crate::util::clock::Instant;

/// How often a refresh walks the folders whose files a peer fetches. A walk touches each file of the folders, up to
/// some 16 thousand, and the cleaner takes a file only after 3 days, so once an hour is enough.
const FOLDER_WALK_EVERY: Duration = Duration::from_hours(1);

/// The files that a live run keeps fresh on each state refresh, and makes again when they are gone. A cleaner of the
/// temp folder deletes a file whose times are all old: the macOS `tmp_cleaner` takes a regular file whose access,
/// change and modification times are all 3 days old, and a read does not move the access time of a file that was
/// read once after its last write. This is not [`OwnedFiles`](super::shutdown::OwnedFiles): those are the files that
/// a clean end removes.
///
/// The lock of the counter, `<state>.run.lock`, is kept fresh and is not made again: a start opens it, or makes it,
/// for the one step that allocates a run, and a live run does not use it after that step.
#[derive(Debug, Default)]
pub(crate) struct KeepFresh {
    /// The lock of the one live daemon, with its record: the registry finds this daemon by it, and a twin start
    /// meets it.
    daemon_lock: Option<DaemonLock>,
    /// Whether another daemon holds the lock file that the restore made for this daemon.
    standing: Standing,
    /// The lock of the member key: a second start of the state file meets it.
    key_lock: Option<KeptKeyLock>,
    /// The member key, the run counter and the lock of the counter: a restart reads them to keep its identity.
    state_paths: Vec<PathBuf>,
    /// An open copy of the member key and of the run counter, from which the restore writes a file that is gone.
    held_copies: Vec<HeldCopy>,
    /// The folders whose files a peer fetches: the chunk folder (the chunks of a held value) and the blob spool
    /// (the files that a ticket names). A folder in them that is empty can go, because a write makes its folder again.
    fetched_folders: Vec<PathBuf>,
    /// When a refresh walked the fetched folders last. `None` before the first walk.
    last_walk: Option<Instant>,
}

/// Whether this daemon is the only holder of its lock files.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// This daemon holds the lock at the path of the lock file.
    #[default]
    Alone,
    /// The lock file of this daemon was deleted, and another process holds the file that is at its path now.
    BesideTwin,
}

/// The lock of the member key, and the path of its file.
#[derive(Debug)]
struct KeptKeyLock {
    // shared with the keys of the run, which hold the same lock until the restore makes a new one
    lock: Arc<KeyLock>,
    path: PathBuf,
}

/// A file of the member key, and the file that this run opened at its path. The open file keeps the bytes of a file
/// that a cleaner deleted.
#[derive(Debug)]
struct HeldCopy {
    path: PathBuf,
    file: Option<File>,
}

impl KeepFresh {
    /// The files of a run: its locks, the files of the member key under `state` (the path that the keys live
    /// under), and the folders whose files a peer fetches.
    pub(crate) fn new(
        daemon_lock: Option<DaemonLock>,
        // shared with the keys of the run, which hold the same lock
        key_lock: Option<Arc<KeyLock>>,
        state: Option<&Path>,
        fetched_folders: Vec<PathBuf>,
    ) -> Self {
        let state_paths: Vec<PathBuf> = state.map_or_else(Vec::new, |state| {
            ["key", "run", "run.lock"]
                .into_iter()
                .map(|extension| state.with_extension(extension))
                .collect()
        });
        // The member key and the run counter: the lock of the counter is the third path, and it is not copied.
        let copied = state_paths.iter().take(2);
        let held_copies: Vec<HeldCopy> = copied.map(|path| HeldCopy::open(path.clone())).collect();
        let key_lock: Option<KeptKeyLock> = key_lock.zip(state).map(|(lock, state)| KeptKeyLock {
            lock,
            path: state.with_extension("key.lock"),
        });
        Self {
            daemon_lock,
            standing: Standing::Alone,
            key_lock,
            state_paths,
            held_copies,
            fetched_folders,
            last_walk: None,
        }
    }

    /// Makes each lock file and each file of the member key again when it is gone, then sets the access time of each
    /// file to now, and of each file in the fetched folders when the last walk is [`FOLDER_WALK_EVERY`] old.
    pub(crate) fn refresh(&mut self, now: Instant) {
        self.restore();
        let daemon_lock: Option<&File> = self.daemon_lock.as_ref().map(DaemonLock::file);
        let key_lock: Option<&File> = self.key_lock.as_ref().map(|kept| kept.lock.file());
        let held_locks = [daemon_lock, key_lock].into_iter().flatten();
        for file in held_locks {
            note_failure(None, futimens(file, &ACCESS_NOW));
        }
        for path in &self.state_paths {
            touch_access(path);
        }
        let walk_due = self
            .last_walk
            .is_none_or(|last| now.saturating_duration_since(last) >= FOLDER_WALK_EVERY);
        if walk_due {
            for folder in &self.fetched_folders {
                touch_files_under(folder);
            }
            self.last_walk = Some(now);
        }
    }

    /// Whether another daemon holds the lock file at the path of the lock of this daemon. That daemon bound the
    /// control socket at the same path, and uses the same chunk folder, so the end of this daemon must leave them.
    pub(crate) fn beside_twin(&mut self) -> bool {
        self.restore_daemon_lock();
        self.standing == Standing::BesideTwin
    }

    fn restore(&mut self) {
        self.restore_daemon_lock();
        // A file of the member key that another process locked is the key of that process: it is not written here.
        if self.restore_key_lock() == Standing::Alone {
            for copy in &mut self.held_copies {
                copy.restore();
            }
        }
    }

    /// Takes the daemon lock again on a new file when the file of the lock is gone or replaced, as a start takes it.
    /// A lock file that another process holds is left: the next refresh tries again.
    fn restore_daemon_lock(&mut self) {
        let Some(lock) = self.daemon_lock.as_mut() else {
            return;
        };
        let standing: Standing = if moved_away(lock.file(), &lock.claim().lock_path) {
            match setup::take_daemon_lock(lock.claim()) {
                Ok(LockTry::Taken(file)) => {
                    lock.replace_file(file);
                    tracing::info!(target: "habilis_network::lifecycle", path = %lock.claim().lock_path.display(), "the daemon lock file was gone, and the daemon made it again");
                    Standing::Alone
                }
                Ok(LockTry::Held(_)) => Standing::BesideTwin,
                Err(error) => {
                    tracing::debug!(target: "habilis_network::lifecycle", %error, "the daemon lock file could not be made again");
                    self.standing
                }
            }
        } else {
            Standing::Alone
        };
        if standing == Standing::BesideTwin && self.standing == Standing::Alone {
            tracing::warn!(target: "habilis_network::lifecycle", path = %lock.claim().lock_path.display(), "the daemon lock file was gone, and another daemon of this nickname holds a new one: this daemon leaves the control socket and the chunk folder at its end");
        }
        self.standing = standing;
    }

    /// Takes the lock of the member key again on a new file when its file is gone or replaced.
    fn restore_key_lock(&mut self) -> Standing {
        let Some(kept) = self.key_lock.as_mut() else {
            return Standing::Alone;
        };
        if !moved_away(kept.lock.file(), &kept.path) {
            return Standing::Alone;
        }
        match setup::take_key_lock(&kept.path) {
            Ok(LockTry::Taken(file)) => {
                // shared as the run shares the lock that it replaces
                kept.lock = Arc::new(KeyLock::new(file));
                Standing::Alone
            }
            Ok(LockTry::Held(_)) => Standing::BesideTwin,
            Err(error) => {
                tracing::debug!(target: "habilis_network::lifecycle", %error, "the lock file of the member key could not be made again");
                Standing::Alone
            }
        }
    }
}

impl HeldCopy {
    fn open(path: PathBuf) -> Self {
        let file = open_kept(&path);
        Self { path, file }
    }

    /// Writes the file again from the open copy when it is gone. A file that another write put at the path is the
    /// newer one: the copy follows it, and it is not written over.
    fn restore(&mut self) {
        match fs::symlink_metadata(&self.path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some(copy) = self.file.as_ref() else {
                    return;
                };
                match write_again(&self.path, copy) {
                    Ok(file) => {
                        tracing::info!(target: "habilis_network::lifecycle", path = %self.path.display(), "a file of the member key was gone, and the daemon made it again");
                        self.file = Some(file);
                    }
                    Err(write_error) => {
                        tracing::debug!(target: "habilis_network::lifecycle", path = %self.path.display(), error = %write_error, "a file of the member key could not be made again");
                    }
                }
            }
            Err(error) => {
                tracing::debug!(target: "habilis_network::lifecycle", path = %self.path.display(), %error, "a file of the member key could not be read");
            }
            Ok(_) => {
                let moved = self
                    .file
                    .as_ref()
                    .is_none_or(|file| moved_away(file, &self.path));
                if moved {
                    self.file = open_kept(&self.path);
                }
            }
        }
    }
}

/// The file at `path`, opened as a start opens the member key: no link followed, a regular file of this user that
/// nobody else can access. `None` when there is no such file.
fn open_kept(path: &Path) -> Option<File> {
    let mut reading = OpenOptions::new();
    reading.read(true);
    setup::open_trusted_key_file(path, &mut reading).ok()
}

/// Makes the file at `path` with the bytes of `copy`, private to this user, and gives it open. The path must be
/// free: a file that another write put there in the meantime stays.
fn write_again(path: &Path, copy: &File) -> io::Result<File> {
    let mut bytes: Zeroizing<Vec<u8>> = Zeroizing::new(Vec::new());
    let mut reader = copy;
    reader.seek(SeekFrom::Start(0))?;
    reader.read_to_end(&mut bytes)?;
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true).mode(0o600);
    let mut file = options.custom_flags(setup::no_link_flags()).open(path)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok(file)
}

/// The device and the inode of a file: two paths with one id name one file.
fn file_id(meta: &fs::Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

/// Whether `path` no longer names `file`: no file is there, or another file is. A path that cannot be read for
/// another reason is taken as unchanged, and the next refresh looks again.
fn moved_away(file: &File, path: &Path) -> bool {
    let Ok(held) = file.metadata() else {
        return false;
    };
    match fs::symlink_metadata(path) {
        Ok(named) => file_id(&named) != file_id(&held),
        Err(error) => error.kind() == io::ErrorKind::NotFound,
    }
}

/// The access time now, and the modification time as it is: the wait for the run lock reads the modification
/// time of the run counter as the sign that another start made progress, so a refresh must not move it. A change
/// of the access time moves the change time too, so the cleaner sees one new time of the three.
const ACCESS_NOW: Timestamps = Timestamps {
    last_access: Timespec {
        tv_sec: 0,
        tv_nsec: UTIME_NOW,
    },
    last_modification: Timespec {
        tv_sec: 0,
        tv_nsec: UTIME_OMIT,
    },
};

/// Sets the access time of the file at `path`, or of a link there, never of what the link points to.
fn touch_access(path: &Path) {
    note_failure(
        Some(path),
        utimensat(CWD, path, &ACCESS_NOW, AtFlags::SYMLINK_NOFOLLOW),
    );
}

/// Sets the access time of each regular file under `folder`, and goes into no link.
fn touch_files_under(folder: &Path) {
    let Ok(entries) = fs::read_dir(folder) else {
        return;
    };
    let readable = entries.flatten();
    for entry in readable {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_dir() {
            touch_files_under(&entry.path());
        } else if kind.is_file() {
            touch_access(&entry.path());
        }
    }
}

/// A file that is gone is no fault: the next start, or the restore of the run, makes it again. Another failure
/// goes to the log, and the next refresh tries again.
fn note_failure(path: Option<&Path>, result: Result<(), Errno>) {
    if let Err(error) = result
        && error != Errno::NOENT
    {
        tracing::debug!(target: "habilis_network::lifecycle", path = ?path, %error, "a kept file was not refreshed");
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File, Metadata};
    use std::os::unix::fs as unix_fs;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};
    use std::{env, io, process};

    use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, utimensat};

    use super::{KeepFresh, Standing};
    use crate::daemon::daemon_lock::DaemonLock;
    use crate::daemon::key_lock::KeyLock;
    use crate::daemon::{registry, setup};
    use crate::protocol::{MeshId, Nickname};
    use crate::util::clock::Instant;

    /// Older than the 3 days after which the cleaner deletes a file.
    const OLD: Duration = Duration::from_hours(96);

    /// A folder that goes away when the test ends, also when an assert fails.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir = env::temp_dir().join(format!("keep-fresh-{name}-{}", process::id()));
            drop(fs::remove_dir_all(&dir));
            fs::create_dir_all(&dir).expect("a temp dir");
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    fn old_time() -> Timespec {
        let since_epoch: Duration = (SystemTime::now() - OLD)
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("after the epoch");
        let secs = since_epoch.as_secs();
        Timespec {
            tv_sec: i64::try_from(secs).expect("a time that fits"),
            tv_nsec: 0,
        }
    }

    /// Sets the access and the modification time of `path` (not of what a link points to) to [`OLD`] ago.
    fn backdate(path: &Path) {
        let times = Timestamps {
            last_access: old_time(),
            last_modification: old_time(),
        };
        utimensat(CWD, path, &times, AtFlags::SYMLINK_NOFOLLOW).expect("a backdate");
    }

    fn modified_of(path: &Path) -> SystemTime {
        times_of(path).modified().expect("a modification time")
    }

    fn times_of(path: &Path) -> Metadata {
        fs::symlink_metadata(path).expect("the file is there")
    }

    fn age(time: SystemTime) -> Duration {
        SystemTime::now()
            .duration_since(time)
            .unwrap_or(Duration::ZERO)
    }

    /// The daemon lock of a run in the runtime base `base`, taken as a start takes it, and the path of its file.
    fn daemon_lock_of(base: &Path, state: &Path) -> (DaemonLock, PathBuf) {
        let mesh = MeshId::from("abcdefghijkmnpqr");
        let author = Nickname::from("nick");
        let lock = setup::hold_daemon_lock(Some(base), &mesh, &author, Some(state))
            .expect("the daemon lock is taken")
            .expect("a base gives a lock");
        (lock, registry::daemon_lock_path(base, &mesh, &author))
    }

    /// Whether another open of `path` finds its lock held.
    fn lock_is_held(path: &Path) -> bool {
        let other = File::open(path).expect("the lock file is there");
        other.try_lock().is_err()
    }

    fn pid_in_record(path: &Path) -> Option<u32> {
        let record = registry::read_record(path).expect("the lock file reads");
        record.map(|record| record.pid)
    }

    fn private_file(path: &Path, bytes: &[u8]) {
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true).mode(0o600);
        let mut file = options.open(path).expect("a private file");
        io::Write::write_all(&mut file, bytes).expect("the bytes are written");
    }

    fn locked_file(path: &Path) -> File {
        let file = File::create(path).expect("a lock file");
        file.try_lock().expect("the lock is free");
        file
    }

    #[test]
    fn a_refresh_makes_the_access_time_of_each_kept_file_new_and_keeps_its_modification_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("all");
        let state = dir.path().join("nick.state.json");
        let (held_daemon_lock, daemon_lock) = daemon_lock_of(dir.path(), &state);
        let key_lock = dir.path().join("nick.state.key.lock");
        let chunks = dir.path().join("nick.chunks");
        let chunk = chunks.join("chunks").join("ab").join("abcd");
        let map = chunks.join("maps").join("root");
        let binds = chunks.join("binds.tsv");
        fs::create_dir_all(chunk.parent().expect("a shard")).expect("a shard folder");
        fs::create_dir_all(map.parent().expect("maps")).expect("a maps folder");
        let state_files: Vec<PathBuf> = ["key", "run", "run.lock"]
            .into_iter()
            .map(|extension| state.with_extension(extension))
            .collect();
        let mut kept: Vec<PathBuf> = vec![daemon_lock, key_lock.clone()];
        kept.extend(state_files);
        kept.extend([chunk, map, binds]);
        for path in &kept[2..] {
            fs::write(path, b"x").expect("a kept file");
        }
        let mut fresh = KeepFresh::new(
            Some(held_daemon_lock),
            // shared as the run shares it with its keys
            Some(Arc::new(KeyLock::new(locked_file(&key_lock)))),
            Some(&state),
            vec![chunks],
        );
        for path in &kept {
            backdate(path);
        }
        let modified: Vec<SystemTime> = kept.iter().map(|path| modified_of(path)).collect();

        fresh.refresh(Instant::now());

        let with_times = kept.iter().zip(modified);
        for (path, before) in with_times {
            let after = times_of(path);
            let accessed = after.accessed().expect("an access time");
            assert!(
                age(accessed) < Duration::from_mins(1),
                "the access time of {} is {:?} old: the cleaner deletes the file",
                path.display(),
                age(accessed)
            );
            assert_eq!(
                after.modified().expect("a modification time"),
                before,
                "{} keeps its modification time: the wait for the run lock reads it as the sign of a start",
                path.display()
            );
        }
    }

    #[test]
    fn a_refresh_makes_no_file_that_is_gone() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("gone");
        let state = dir.path().join("nick.state.json");
        let chunks = dir.path().join("nick.chunks");
        let mut fresh = KeepFresh::new(None, None, Some(&state), vec![chunks]);

        fresh.refresh(Instant::now());

        let entries = fs::read_dir(dir.path()).expect("the folder");
        let left: Vec<PathBuf> = entries
            .map(|entry| entry.expect("an entry").path())
            .collect();
        assert!(left.is_empty(), "a refresh made {left:?}");
    }

    #[test]
    fn a_refresh_follows_no_link() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("link");
        let outside = dir.path().join("outside");
        fs::create_dir_all(&outside).expect("a folder outside");
        let target = outside.join("target");
        fs::write(&target, b"x").expect("a target");
        let state = dir.path().join("nick.state.json");
        let chunks = dir.path().join("nick.chunks");
        fs::create_dir_all(&chunks).expect("a chunk folder");
        unix_fs::symlink(&target, state.with_extension("key")).expect("a link at the key");
        unix_fs::symlink(&outside, chunks.join("chunks")).expect("a link in the chunk folder");
        backdate(&target);
        let mut fresh = KeepFresh::new(None, None, Some(&state), vec![chunks]);

        fresh.refresh(Instant::now());

        let accessed = times_of(&target).accessed().expect("an access time");
        assert!(
            age(accessed) > Duration::from_hours(72),
            "a refresh went through a link and moved the access time of {}",
            target.display()
        );
    }

    #[test]
    fn a_refresh_walks_the_fetched_folders_once_an_hour_and_the_member_key_at_each_tick() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("hour");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        let blobs = dir.path().join("nick.blobs");
        let spooled = blobs.join("0");
        fs::create_dir_all(&blobs).expect("a blob spool");
        fs::write(&key, b"x").expect("a member key");
        fs::write(&spooled, b"x").expect("a spooled blob");
        let mut fresh = KeepFresh::new(None, None, Some(&state), vec![blobs]);
        let start = Instant::now();
        fresh.refresh(start);
        backdate(&key);
        backdate(&spooled);

        fresh.refresh(start + Duration::from_mins(59));

        let key_age = age(times_of(&key).accessed().expect("an access time"));
        let blob_age = age(times_of(&spooled).accessed().expect("an access time"));
        assert!(
            key_age < Duration::from_mins(1),
            "each tick refreshes the member key, which is {key_age:?} old"
        );
        assert!(
            blob_age > Duration::from_hours(72),
            "a walk 59 min after the last one touched the spool: up to 16k files each 10 s"
        );

        fresh.refresh(start + Duration::from_hours(1));

        let walked_age = age(times_of(&spooled).accessed().expect("an access time"));
        assert!(
            walked_age < Duration::from_mins(1),
            "the walk an hour after the last one left the spooled blob {walked_age:?} old"
        );
    }

    #[test]
    fn a_refresh_makes_a_deleted_daemon_lock_file_again_and_holds_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("lock-gone");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, Vec::new());
        fs::remove_file(&path).expect("the cleaner deletes the lock file");

        fresh.refresh(Instant::now());

        assert_eq!(
            pid_in_record(&path),
            Some(process::id()),
            "the lock file was not made again with the record of this daemon: the registry does not find it"
        );
        assert!(
            lock_is_held(&path),
            "the lock file that was made again is not held: a twin start takes it"
        );
    }

    #[test]
    fn a_refresh_takes_a_lock_file_that_a_refused_start_left_at_the_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("lock-left");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, Vec::new());
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        fs::write(&path, b"a line of a start that was refused\n")
            .expect("a file that nobody holds");

        fresh.refresh(Instant::now());

        assert_eq!(
            pid_in_record(&path),
            Some(process::id()),
            "the lock file at the path does not hold the record of this daemon"
        );
        assert!(lock_is_held(&path), "the lock file at the path is not held");
        assert_eq!(
            fresh.standing,
            Standing::Alone,
            "a file that nobody held is no twin"
        );
    }

    #[test]
    fn a_refresh_sees_a_twin_that_holds_a_new_lock_file_and_leaves_it() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn(
            "habilis_network::lifecycle",
            "another daemon of this nickname holds a new one",
        );
        let dir = TempDir::new("lock-twin");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, Vec::new());
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        let twin = locked_file(&path);
        fs::write(&path, b"the record of the twin\n").expect("the twin writes its record");

        fresh.refresh(Instant::now());

        assert_eq!(
            fresh.standing,
            Standing::BesideTwin,
            "the refresh did not see that another daemon holds the lock file"
        );
        assert_eq!(
            fs::read(&path).expect("the lock file of the twin"),
            b"the record of the twin\n",
            "the refresh wrote into the lock file of the twin"
        );

        drop(twin);
        fresh.refresh(Instant::now());

        assert_eq!(
            pid_in_record(&path),
            Some(process::id()),
            "the lock that the twin let go was not taken by the next refresh"
        );
        assert_eq!(fresh.standing, Standing::Alone, "the twin is gone");
    }

    #[test]
    fn a_refresh_makes_the_deleted_files_of_the_member_key_again_from_the_open_copies() {
        use std::os::unix::fs::PermissionsExt as _;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("key-gone");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        let run = state.with_extension("run");
        let key_lock = state.with_extension("key.lock");
        let seed: Vec<u8> = (0u8..56).collect();
        private_file(&key, &seed);
        private_file(&run, &7u64.to_le_bytes());
        let mut fresh = KeepFresh::new(
            None,
            // shared as the run shares it with its keys
            Some(Arc::new(KeyLock::new(locked_file(&key_lock)))),
            Some(&state),
            Vec::new(),
        );
        for path in [&key, &run, &key_lock] {
            fs::remove_file(path).expect("the cleaner deletes the file");
        }

        fresh.refresh(Instant::now());

        assert_eq!(
            fs::read(&key).ok(),
            Some(seed),
            "the member key was not made again"
        );
        assert_eq!(
            fs::read(&run).ok(),
            Some(7u64.to_le_bytes().to_vec()),
            "the run counter was not made again"
        );
        let key_meta: Metadata = fs::metadata(&key).expect("the key");
        let mode: u32 = key_meta.permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "the member key that was made again is not private"
        );
        assert!(
            key_lock.exists() && lock_is_held(&key_lock),
            "the lock of the member key was not taken again"
        );
    }

    #[test]
    fn a_refresh_keeps_a_member_key_file_that_another_write_made_and_follows_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("key-new");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        private_file(&key, b"the first key");
        let mut fresh = KeepFresh::new(None, None, Some(&state), Vec::new());
        fs::remove_file(&key).expect("the key file goes");
        private_file(&key, b"the key that the owner wrote");

        fresh.refresh(Instant::now());
        fs::remove_file(&key).expect("the cleaner deletes the key file");
        fresh.refresh(Instant::now());

        assert_eq!(
            fs::read(&key).ok(),
            Some(b"the key that the owner wrote".to_vec()),
            "the restore wrote an old member key"
        );
    }
}
