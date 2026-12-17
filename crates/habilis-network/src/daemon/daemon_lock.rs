use std::fs::File;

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
}

impl DaemonLock {
    /// Wrap the lock file, which holds the lock already.
    pub(crate) fn new(file: File) -> Self {
        Self { file }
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
    }
}
