//! The walks that keep the files of a live run fresh, and when a walk is due.

use std::fs::{self, File};
use std::path::Path;
use std::time::{Duration, SystemTime};

use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, UTIME_NOW, UTIME_OMIT, futimens, utimensat};
use rustix::io::Errno;

/// How often a run walks the folders whose files a peer fetches. A walk touches each file, up to some 16 thousand,
/// and the macOS `tmp_cleaner` takes a file only when its times are all 3 days old, so once an hour is enough.
pub const FOLDER_WALK_EVERY: Duration = Duration::from_hours(1);

/// When a walk of a folder is due, by the wall clock. The monotonic clock of a timer stops while the machine
/// sleeps, and the cleaner counts the age of a file by the wall clock, so a timer only asks, and this decides.
///
/// ```
/// use std::time::{Duration, SystemTime};
///
/// use habilis_network_util::folder_walk::{FOLDER_WALK_EVERY, FolderWalk};
///
/// let mut walk = FolderWalk::default();
/// let start = SystemTime::UNIX_EPOCH + Duration::from_hours(1000);
/// assert!(walk.due(start), "the first ask starts a walk");
/// assert!(!walk.due(start + Duration::from_mins(59)), "a walk an hour later only");
/// assert!(walk.due(start + FOLDER_WALK_EVERY), "an hour after the last walk");
/// ```
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FolderWalk {
    /// The wall time of the last walk. `None` before the first walk.
    last: Option<SystemTime>,
}

impl FolderWalk {
    /// Whether a walk is due at `now`, and if so, notes `now` as the time of the walk. A walk is due at the first
    /// ask, [`FOLDER_WALK_EVERY`] after the last walk, and when the wall clock went back past the last walk.
    pub fn due(&mut self, now: SystemTime) -> bool {
        let due = self.last.is_none_or(|last| {
            now.duration_since(last)
                .map_or(true, |since| since >= FOLDER_WALK_EVERY)
        });
        if due {
            self.last = Some(now);
        }
        due
    }
}

/// The access time now, and the modification time as it is: a reader of a file can take a new modification time
/// as a sign of a write, so a touch must not move it. A change of the access time moves the change time too, so
/// the cleaner sees one new time of the three.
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

/// Sets the access time of the file at `path` to now, or of a link there, never of what the link points to.
///
/// # Errors
/// The file cannot be touched: for example, it is gone.
pub fn touch_path(path: &Path) -> Result<(), Errno> {
    utimensat(CWD, path, &ACCESS_NOW, AtFlags::SYMLINK_NOFOLLOW)
}

/// Sets the access time of the open `file` to now.
///
/// # Errors
/// The file cannot be touched.
pub fn touch_file(file: &File) -> Result<(), Errno> {
    futimens(file, &ACCESS_NOW)
}

/// Sets the access time of each regular file under `folder` to now, and goes into no link. A file that cannot be
/// touched is left: the next walk tries again.
pub fn touch_files_under(folder: &Path) {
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
            // A file that cannot be touched is left for the next walk.
            let _left: Result<(), Errno> = touch_path(&entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use super::{FOLDER_WALK_EVERY, FolderWalk};

    // The monotonic clock stops while the machine sleeps: a sleep of 2 hours that the wall clock counts makes a walk
    // due at once.
    #[test]
    fn a_walk_is_due_when_the_wall_clock_passed_an_hour_in_a_sleep() {
        let mut walk = FolderWalk::default();
        let start = SystemTime::UNIX_EPOCH + Duration::from_hours(1000);
        assert!(walk.due(start), "the first ask starts a walk");
        assert!(
            walk.due(start + Duration::from_hours(2)),
            "a sleep of 2 hours did not make a walk due"
        );
    }

    #[test]
    fn a_walk_is_not_due_before_an_hour_and_is_due_after_the_wall_clock_went_back() {
        let mut walk = FolderWalk::default();
        let start = SystemTime::UNIX_EPOCH + Duration::from_hours(1000);
        assert!(walk.due(start), "the first ask starts a walk");
        assert!(
            !walk.due(start + FOLDER_WALK_EVERY - Duration::from_secs(1)),
            "a walk came before its hour"
        );
        assert!(
            walk.due(start - Duration::from_secs(1)),
            "a wall clock that went back stopped the walks"
        );
    }
}
