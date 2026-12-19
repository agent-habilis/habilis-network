use std::fs::{File, TryLockError};
use std::path::Path;
use std::time::{Duration, Instant};
use std::{io, thread};

/// The longest that a start or the end of a run waits for the locks folder.
pub(crate) const LOCKS_FOLDER_CAP: Duration = Duration::from_secs(30);
/// The wait between two tries for the locks folder.
const HOLD_STEP: Duration = Duration::from_millis(20);

/// The lock of the locks folder of a runtime base: a start holds it while it takes a daemon lock, and a run holds it
/// from the check that it holds its lock file to the end of the step that acts on that check (the removal of its
/// files, or a new bind of its socket). A start then cannot take a new lock file between the check and the step,
/// after a cleaner of old temp files deleted the lock file of the run. The cleaner cannot take the folder in that
/// time: the delete of the lock file makes the times of the folder new, and the cleaner takes a folder only when its
/// times are all 3 days old. The drop unlocks explicitly, as the daemon lock does, so a copy of the descriptor in a
/// child does not keep it.
#[derive(Debug)]
#[must_use = "the lock goes when it drops"]
pub(crate) struct LocksFolder {
    // The lock belongs to the open folder, so the folder is held until the drop unlocks it.
    folder: File,
}

impl LocksFolder {
    /// Tries the lock of `folder` once. `None`: another start or run holds it.
    pub(crate) fn try_hold(folder: &Path) -> io::Result<Option<Self>> {
        let opened = File::open(folder)?;
        match opened.try_lock() {
            Ok(()) => Ok(Some(Self { folder: opened })),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }

    /// Takes the lock of `folder`, and tries again in steps while another start or run holds it, up to `cap` in all.
    /// Each holder holds it for a few file steps only. The wait sleeps this thread, so a caller on a runtime runs it on
    /// a blocking worker. `None`: the folder stayed held for the whole cap.
    pub(crate) fn hold_within(folder: &Path, cap: Duration) -> io::Result<Option<Self>> {
        let started = Instant::now();
        loop {
            if let Some(held) = Self::try_hold(folder)? {
                return Ok(Some(held));
            }
            if started.elapsed() >= cap {
                return Ok(None);
            }
            thread::sleep(HOLD_STEP);
        }
    }
}

impl Drop for LocksFolder {
    fn drop(&mut self) {
        // An unlock that fails leaves nothing to undo: the close right after ends the lock.
        drop(self.folder.unlock());
    }
}
