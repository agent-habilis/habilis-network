use std::fs::{File, TryLockError};
use std::io;
use std::path::Path;
use std::time::Duration;

use tokio::time::{self, Instant};

/// The longest that a start waits for the locks folder.
pub(crate) const LOCKS_FOLDER_CAP: Duration = Duration::from_secs(30);
/// The wait between two tries for the locks folder.
const HOLD_STEP: Duration = Duration::from_millis(20);
/// The resolution of a timer of the runtime: a sleep to the cap wakes on the first whole millisecond at or after it,
/// so a try in that millisecond is still a try at the cap.
const TIMER_TICK: Duration = Duration::from_millis(1);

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
    /// Each holder holds it for a few file steps only. The wait sleeps on the runtime, so a caller that drops the wait
    /// takes nothing. `None`: the folder stayed held for the whole cap, or the runtime woke the wait after its cap.
    pub(crate) async fn hold_within(folder: &Path, cap: Duration) -> io::Result<Option<Self>> {
        let deadline = Instant::now() + cap;
        loop {
            let taken: Option<Self> = Self::try_hold(folder)?;
            let now = Instant::now();
            // A take after the cap lets go at once (the drop of `taken`): the cap is a promise to the caller.
            if now > deadline + TIMER_TICK {
                return Ok(None);
            }
            if taken.is_some() || now >= deadline {
                return Ok(taken);
            }
            time::sleep((deadline - now).min(HOLD_STEP)).await;
        }
    }
}

impl Drop for LocksFolder {
    fn drop(&mut self) {
        // An unlock that fails leaves nothing to undo: the close right after ends the lock.
        drop(self.folder.unlock());
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::time::Duration;
    use std::{env, process, thread};

    use tokio::time::{self, Instant};

    use super::LocksFolder;

    // Another holder lets go of the folder just after the cap of a wait. The wait gives up at its cap: a start then
    // fails with its typed error, and an end leaves its files, in the time that the cap gives them.
    #[test]
    fn a_wait_does_not_take_the_folder_after_its_cap() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            time::pause();
            let folder = env::temp_dir().join(format!("locks-folder-cap-{}", process::id()));
            drop(fs::remove_dir_all(&folder));
            fs::create_dir_all(&folder).expect("a locks folder");
            let held = File::open(&folder).expect("the folder opens");
            held.lock().expect("the folder is locked");
            let cap = Duration::from_millis(50);
            let holder = tokio::spawn(async move {
                time::sleep(Duration::from_millis(55)).await;
                drop(held.unlock());
            });

            let started = Instant::now();
            let taken = LocksFolder::hold_within(&folder, cap)
                .await
                .expect("the folder opens");
            let waited = started.elapsed();
            holder.await.expect("the holder ends");
            drop(fs::remove_dir_all(&folder));
            assert!(
                taken.is_none() || waited <= cap,
                "the wait took the folder {waited:?} after it began, past its cap of {cap:?}"
            );
        });
    }

    // Another holder lets go of the folder 5 ms before the cap of a wait, less than a step after the last try. The
    // wait sleeps for the time that remains and takes the folder within its cap.
    #[test]
    fn a_wait_takes_the_folder_that_comes_free_in_the_last_part_of_its_cap() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            time::pause();
            let folder = env::temp_dir().join(format!("locks-folder-last-{}", process::id()));
            drop(fs::remove_dir_all(&folder));
            fs::create_dir_all(&folder).expect("a locks folder");
            let held = File::open(&folder).expect("the folder opens");
            held.lock().expect("the folder is locked");
            let cap = Duration::from_millis(50);
            let holder = tokio::spawn(async move {
                time::sleep(Duration::from_millis(45)).await;
                drop(held.unlock());
            });

            let taken = LocksFolder::hold_within(&folder, cap)
                .await
                .expect("the folder opens");
            holder.await.expect("the holder ends");
            drop(fs::remove_dir_all(&folder));
            assert!(
                taken.is_some(),
                "the wait gave up before its cap of {cap:?}, while the folder was free"
            );
        });
    }

    // The runtime wakes the wait late, past its cap, and the folder is free by then. The wait does not take it.
    #[test]
    fn a_wait_that_wakes_after_its_cap_does_not_take_the_folder() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let folder = env::temp_dir().join(format!("locks-folder-late-{}", process::id()));
            drop(fs::remove_dir_all(&folder));
            fs::create_dir_all(&folder).expect("a locks folder");
            let held = File::open(&folder).expect("the folder opens");
            held.lock().expect("the folder is locked");
            let cap = Duration::from_millis(200);
            let holder = thread::spawn(move || {
                thread::sleep(Duration::from_millis(150));
                drop(held.unlock());
            });
            // A task that blocks the thread of the runtime from 100 ms to 400 ms, so the wait wakes late.
            let blocker = tokio::spawn(async {
                time::sleep(Duration::from_millis(100)).await;
                thread::sleep(Duration::from_millis(300));
            });

            let started = Instant::now();
            let taken = LocksFolder::hold_within(&folder, cap)
                .await
                .expect("the folder opens");
            let waited = started.elapsed();
            blocker.await.expect("the blocker ends");
            holder.join().expect("the holder ends");
            drop(fs::remove_dir_all(&folder));
            assert!(
                taken.is_none(),
                "the wait took the folder {waited:?} after it began, past its cap of {cap:?}"
            );
        });
    }
}
