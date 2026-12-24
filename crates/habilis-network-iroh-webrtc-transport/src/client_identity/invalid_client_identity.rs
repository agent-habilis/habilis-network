use std::error::Error;
use std::fmt;

/// The reason that a [`ClientIdentity`](super::ClientIdentity) was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvalidClientIdentity {
    /// The name does not match `^[a-z][a-z0-9-]{0,31}$`.
    Name,
    /// The version is not `X.Y.Z` of decimal numbers with no leading zero.
    Version,
    /// The name and the version together are too long.
    TooLong,
}

impl fmt::Display for InvalidClientIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Name => "invalid client name: expected ^[a-z][a-z0-9-]{0,31}$",
            Self::Version => "invalid client version: expected X.Y.Z",
            Self::TooLong => "the client identity is longer than 64 bytes",
        })
    }
}

impl Error for InvalidClientIdentity {}
