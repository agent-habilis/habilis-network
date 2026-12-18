//! What a runtime base is, from what its inode says: the one rule of the daemon that makes it and of the client that reads it.

/// The mode bits that a daemon refuses on its base: any bit of the group or of others, so it tightens the base to `0700`.
pub(crate) const DAEMON_FORBIDDEN_MODE: u32 = 0o077;

/// The mode bits that a client refuses on the base: a write bit of the group or of others, since a client only has to know
/// that nobody else can plant a file in it, so it accepts the `0755` that `create_dir_all` makes.
pub(crate) const CLIENT_FORBIDDEN_MODE: u32 = 0o022;

/// What the inode of a runtime base says of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BaseVerdict {
    /// Not a directory: a file, or a link, which the check does not follow.
    NotADirectory,
    /// A directory of another user: a squat.
    Squatted,
    /// A directory of this user with a mode bit that the caller forbids.
    BadMode,
    /// A directory of this user with no bit that the caller forbids.
    Private,
}

/// What the inode of a runtime base says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Inode {
    /// Whether it is a directory, a link not followed.
    pub(crate) is_dir: bool,
    /// The user that owns it.
    pub(crate) owner: u32,
    /// Its permission bits.
    pub(crate) mode: u32,
}

/// Who asks and what they refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Caller {
    /// The user that the base must belong to.
    pub(crate) uid: u32,
    /// The mode bits that the caller refuses on the base.
    pub(crate) forbidden: u32,
}

/// The verdict on the base that `inode` describes, for `caller`. The order is the one of the refusals: a thing that is not a
/// directory is refused before its owner is asked, and a base of another user is refused before its mode is read.
pub(crate) fn base_verdict(inode: Inode, caller: Caller) -> BaseVerdict {
    if !inode.is_dir {
        BaseVerdict::NotADirectory
    } else if inode.owner != caller.uid {
        BaseVerdict::Squatted
    } else if inode.mode & caller.forbidden != 0 {
        BaseVerdict::BadMode
    } else {
        BaseVerdict::Private
    }
}

#[cfg(kani)]
mod proofs;
