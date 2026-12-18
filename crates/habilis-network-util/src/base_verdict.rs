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

/// The verdict on a base that is `is_dir`, owned by `owner`, with `mode`, for the user `uid` that forbids the bits of
/// `forbidden`. The order is the one of the refusals: a thing that is not a directory is refused before its owner is
/// asked, and a base of another user is refused before its mode is read.
pub(crate) fn base_verdict(
    is_dir: bool,
    owner: u32,
    uid: u32,
    mode: u32,
    forbidden: u32,
) -> BaseVerdict {
    if !is_dir {
        BaseVerdict::NotADirectory
    } else if owner != uid {
        BaseVerdict::Squatted
    } else if mode & forbidden != 0 {
        BaseVerdict::BadMode
    } else {
        BaseVerdict::Private
    }
}

#[cfg(kani)]
mod proofs;
