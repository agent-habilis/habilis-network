use std::fs::File;
use std::io;
use std::path::Path;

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
    /// Takes the lock of `folder`, and waits while another start or run holds it. Each holder holds it for a few file
    /// steps only.
    pub(crate) fn hold(folder: &Path) -> io::Result<Self> {
        let opened = File::open(folder)?;
        opened.lock()?;
        Ok(Self { folder: opened })
    }
}

impl Drop for LocksFolder {
    fn drop(&mut self) {
        // An unlock that fails leaves nothing to undo: the close right after ends the lock.
        drop(self.folder.unlock());
    }
}
