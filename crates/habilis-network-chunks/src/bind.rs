//! What a file key was bound to, and the version gate that reads it.

#[cfg(not(target_arch = "wasm32"))]
use crate::binds_codec;
use crate::{FileId, Root};

/// The root that the bytes of a file hashed to, with the size and the mtime of the file when it was looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Bind {
    size: u64,
    mtime: i64,
    root: Root,
}

impl Bind {
    /// The binding of `file` to `root`.
    pub(crate) fn of(file: &FileId, root: Root) -> Self {
        Self {
            size: file.size,
            mtime: file.mtime,
            root,
        }
    }

    /// The root for `file`, if it is the version that was bound. The version gate: a file at the key with another size or
    /// mtime is different content, and answering for it under this root is the silent corruption that the gate is for.
    pub(crate) fn root_for(&self, file: &FileId) -> Option<Root> {
        (self.size == file.size && self.mtime == file.mtime).then_some(self.root)
    }

    /// The line of the table of binds that holds this binding under `key`, without its newline. The stores that write
    /// the table to a disk are not built for wasm.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn line(&self, key: &str) -> String {
        binds_codec::bind_line(key, self.size, self.mtime, self.root)
    }
}

#[cfg(kani)]
mod proofs;
