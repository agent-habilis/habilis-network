//! The files of a live run that a cleaner of old temp files must not delete.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, UTIME_NOW, UTIME_OMIT, futimens, utimensat};
use rustix::io::Errno;

use super::daemon_lock::DaemonLock;
use super::key_lock::KeyLock;
use crate::util::clock::Instant;

/// How often a refresh walks the folders whose files a peer fetches. A walk touches each file of the folders, up to
/// some 16 thousand, and the cleaner takes a file only after 3 days, so once an hour is enough.
const FOLDER_WALK_EVERY: Duration = Duration::from_hours(1);

/// The files that a live run keeps fresh on each state refresh. A cleaner of the temp folder deletes a file whose
/// times are all old: the macOS `tmp_cleaner` takes a regular file whose access, change and modification times are
/// all 3 days old, and a read does not move the access time of a file that was read once after its last write. This
/// is not [`OwnedFiles`](super::shutdown::OwnedFiles): those are the files that a clean end removes.
#[derive(Debug, Default)]
pub(crate) struct KeepFresh {
    /// The lock of the one live daemon, with its record: the registry finds this daemon by it, and a twin start
    /// meets it.
    daemon_lock: Option<DaemonLock>,
    /// The lock of the member key: a second start of the state file meets it.
    // shared with the keys of the run, which hold the same lock
    key_lock: Option<Arc<KeyLock>>,
    /// The member key, the run counter and the lock of the counter: a restart reads them to keep its identity.
    state_paths: Vec<PathBuf>,
    /// The folders whose files a peer fetches: the chunk folder (the chunks of a held value) and the blob spool
    /// (the files that a ticket names). A folder in them that is empty can go, because a write makes its folder again.
    fetched_folders: Vec<PathBuf>,
    /// When a refresh walked the fetched folders last. `None` before the first walk.
    last_walk: Option<Instant>,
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
        Self {
            daemon_lock,
            key_lock,
            state_paths,
            fetched_folders,
            last_walk: None,
        }
    }

    /// Sets the access time of each file to now, and of each file in the fetched folders when the last walk is
    /// [`FOLDER_WALK_EVERY`] old. A file that is gone stays gone: it is not made here.
    pub(crate) fn refresh(&mut self, now: Instant) {
        let daemon_lock: Option<&File> = self.daemon_lock.as_ref().map(DaemonLock::file);
        let key_lock: Option<&File> = self.key_lock.as_deref().map(KeyLock::file);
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
    use std::{env, process};

    use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, utimensat};

    use super::KeepFresh;
    use crate::daemon::daemon_lock::DaemonLock;
    use crate::daemon::key_lock::KeyLock;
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

    fn locked_file(path: &Path) -> File {
        let file = File::create(path).expect("a lock file");
        file.try_lock().expect("the lock is free");
        file
    }

    #[test]
    fn a_refresh_makes_the_access_time_of_each_kept_file_new_and_keeps_its_modification_time() {
        let dir = TempDir::new("all");
        let state = dir.path().join("nick.state.json");
        let daemon_lock = dir.path().join("mesh-nick.lock");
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
        let mut kept: Vec<PathBuf> = vec![daemon_lock.clone(), key_lock.clone()];
        kept.extend(state_files);
        kept.extend([chunk, map, binds]);
        for path in &kept[2..] {
            fs::write(path, b"x").expect("a kept file");
        }
        let mut fresh = KeepFresh::new(
            Some(DaemonLock::new(locked_file(&daemon_lock))),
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
}
