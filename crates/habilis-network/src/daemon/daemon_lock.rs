use std::fs::File;
use std::mem;
use std::path::PathBuf;

use super::registry::DaemonRecord;

/// The lock of the one live daemon of a nickname on a mesh in a runtime base, held for as long as the daemon runs.
///
/// The drop unlocks explicitly, and does not rely on closing the file: a `flock` belongs to the open file
/// description, and a copy of the descriptor that a child process holds between fork and exec would keep the lock
/// after this file is closed. A restart of the nickname in that moment was refused as "another daemon already
/// runs".
#[derive(Debug)]
#[must_use = "the lock goes when it drops"]
pub(crate) struct DaemonLock {
    // The lock belongs to the open file, so the file is held until the drop unlocks it.
    file: File,
    /// The lock files that a cleaner deleted, which the restore replaced. Their locks stay until the daemon ends: a
    /// leave that opened one of them before the delete waits on its lock for the end of the daemon.
    replaced: Vec<File>,
    claim: DaemonClaim,
}

/// What a run needs to take the daemon lock again when a cleaner of old temp files deleted its file: the runtime
/// base, the path of the lock file, and the record of the run.
#[derive(Debug, Clone)]
pub(crate) struct DaemonClaim {
    /// The runtime base, whose locks folder holds the lock file.
    pub(crate) base: PathBuf,
    /// The lock file.
    pub(crate) lock_path: PathBuf,
    /// The record of this daemon, written into the lock file under the lock.
    pub(crate) record: DaemonRecord,
}

impl DaemonLock {
    /// Wrap the lock file, which holds the lock already, with the claim that took it.
    pub(crate) fn new(file: File, claim: DaemonClaim) -> Self {
        Self {
            file,
            replaced: Vec::new(),
            claim,
        }
    }

    /// The claim that took the lock.
    pub(crate) fn claim(&self) -> &DaemonClaim {
        &self.claim
    }

    /// Hold the lock of `file` as the lock file. The old file keeps its lock until the drop: a leave that opened it
    /// before a cleaner deleted it waits on that lock, and the daemon has not ended. A cleaner deletes a file that is
    /// 3 days old, and the refresh keeps the lock file new, so few files collect here.
    pub(crate) fn replace_file(&mut self, file: File) {
        let old = mem::replace(&mut self.file, file);
        self.replaced.push(old);
    }

    /// The lock file, to write the record of the daemon under the lock, or for a copy of its descriptor in a test.
    pub(crate) fn file(&self) -> &File {
        &self.file
    }
}

impl Drop for DaemonLock {
    fn drop(&mut self) {
        // The unlock releases the lock for every copy of the descriptor, because they share one open file
        // description. That is safe here: the start opened the file itself, so the description is its own and the
        // unlock can never free the lock of another daemon.
        // An unlock that fails leaves nothing to undo: closing the file, right after, still ends the lock unless a
        // copy of the descriptor lives, and nobody can act on the error here.
        drop(self.file.unlock());
        for old in &self.replaced {
            drop(old.unlock());
        }
    }
}
