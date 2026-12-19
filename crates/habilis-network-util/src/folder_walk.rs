//! The walks that keep the files of a live run fresh, and when a walk is due.

use std::ffi::CStr;
use std::fs::File;
use std::os::fd::{AsFd, OwnedFd};
use std::path::Path;
use std::time::{Duration, SystemTime};

use rustix::fs::{
    AtFlags, CWD, Dir, FileType, Mode, OFlags, Timespec, Timestamps, UTIME_NOW, UTIME_OMIT,
    futimens, openat, statat, utimensat,
};
use rustix::io::Errno;
use rustix::path::Arg;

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

/// Sets the access time of each regular file under `folder` to now, and goes into no link: not at `folder`, and not
/// below it. Each folder is opened by its name in the open folder above it, with no link followed, so a link that
/// takes a path during the walk is not followed either. A file that cannot be touched is left: the next walk tries
/// again.
pub fn touch_files_under(folder: &Path) {
    if let Ok(opened) = open_folder(CWD, folder) {
        touch_files_in(&opened);
    }
}

/// Opens the folder `name` in the folder `parent`. A link at `name` is refused, and so is a file that is not a
/// folder.
fn open_folder<Name: Arg>(parent: impl AsFd, name: Name) -> Result<OwnedFd, Errno> {
    openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

/// Sets the access time of each regular file in the open `folder` and in the folders below it to now.
fn touch_files_in(folder: &OwnedFd) {
    let Ok(entries) = Dir::read_from(folder) else {
        return;
    };
    for entry in entries.flatten() {
        let name: &CStr = entry.file_name();
        if name == c"." || name == c".." {
            continue;
        }
        match kind_of(folder, name, entry.file_type()) {
            FileType::Directory => {
                if let Ok(child) = open_folder(folder, name) {
                    touch_files_in(&child);
                }
            }
            FileType::RegularFile => {
                // A file that cannot be touched is left for the next walk.
                let _left: Result<(), Errno> =
                    utimensat(folder, name, &ACCESS_NOW, AtFlags::SYMLINK_NOFOLLOW);
            }
            FileType::Symlink
            | FileType::Fifo
            | FileType::Socket
            | FileType::CharacterDevice
            | FileType::BlockDevice
            | FileType::Unknown => {}
        }
    }
}

/// The type of the entry `name` of `folder`. A file system that gives no type in its entries gets a read of the
/// entry itself, which follows no link.
fn kind_of(folder: &OwnedFd, name: &CStr, listed: FileType) -> FileType {
    if listed != FileType::Unknown {
        return listed;
    }
    statat(folder, name, AtFlags::SYMLINK_NOFOLLOW).map_or(FileType::Unknown, |stat| {
        FileType::from_raw_mode(stat.st_mode)
    })
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs as unix_fs;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime};
    use std::{env, fs, process};

    use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, utimensat};

    use super::{FOLDER_WALK_EVERY, FolderWalk, touch_files_under};

    /// A folder that goes away when the test ends, also when an assert fails.
    struct TempDir(PathBuf);

    impl Drop for TempDir {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    // A link took the path of the walked folder: the walk does not go into the folder that it points to.
    #[test]
    fn a_walk_does_not_go_into_a_link_at_the_path_of_the_folder() {
        let dir = TempDir(env::temp_dir().join(format!("folder-walk-link-{}", process::id())));
        drop(fs::remove_dir_all(&dir.0));
        let target = dir.0.join("target");
        fs::create_dir_all(&target).expect("a target folder");
        let file = target.join("file");
        fs::write(&file, b"x").expect("a file in the target");
        let old = Timespec {
            tv_sec: 1_000_000,
            tv_nsec: 0,
        };
        let times = Timestamps {
            last_access: old,
            last_modification: old,
        };
        utimensat(CWD, &file, &times, AtFlags::empty()).expect("a backdate");
        let link = dir.0.join("chunks");
        unix_fs::symlink(&target, &link).expect("a link at the path of the folder");

        touch_files_under(&link);

        let accessed: SystemTime = fs::metadata(&file)
            .and_then(|meta| meta.accessed())
            .expect("an access time");
        assert_eq!(
            accessed,
            SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000),
            "the walk went into the folder that a link at its path points to"
        );
    }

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
