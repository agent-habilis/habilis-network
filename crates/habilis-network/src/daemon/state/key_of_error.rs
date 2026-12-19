//! Why a nickname names no single key.

use std::error::Error;
use std::fmt;

/// Why [`EventLoopState::key_of`](super::EventLoopState::key_of) names no key.
///
/// # Examples
///
/// The error tells a caller why it cannot send to a nickname: no live key uses it, or two or
/// more do. The doc test compiles the match but does not run it.
///
/// ```no_run
/// use habilis_network::embed::{EventLoopState, KeyOfError};
/// use habilis_network::protocol::Nickname;
///
/// # fn demo(state: &EventLoopState, nickname: &Nickname) {
/// match state.key_of(nickname) {
///     Ok(key) => println!("send to {key}"),
///     Err(KeyOfError::Unknown) => println!("no live key uses {nickname}"),
///     Err(KeyOfError::Ambiguous) => println!("two or more live keys use {nickname}"),
///     Err(_) => println!("another reason"),
/// }
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum KeyOfError {
    /// No live key uses the nickname.
    Unknown,
    /// Two or more live keys use the nickname. A nickname is a label, so the engine never picks
    /// one of them.
    Ambiguous,
}

impl fmt::Display for KeyOfError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown => f.write_str("no live peer uses this nickname"),
            Self::Ambiguous => f.write_str("two or more live peers use this nickname"),
        }
    }
}

impl Error for KeyOfError {}

/// The one key of `keys`, when the answer is certain: no key is [`KeyOfError::Unknown`], and two or more are
/// [`KeyOfError::Ambiguous`], because a nickname is a label and the engine never picks one of them.
pub(crate) fn sole<Key>(mut keys: impl Iterator<Item = Key>) -> Result<Key, KeyOfError> {
    match (keys.next(), keys.next()) {
        (Some(key), None) => Ok(key),
        (Some(_), Some(_)) => Err(KeyOfError::Ambiguous),
        (None, _) => Err(KeyOfError::Unknown),
    }
}

/// The keys that use one nickname: the live ones and the quiet ones. A struct with a name for each, so that a swap of
/// the two cannot compile.
pub(crate) struct KeysNamed<Live, Quiet> {
    /// The live keys.
    pub(crate) live: Live,
    /// The quiet keys.
    pub(crate) quiet: Quiet,
}

/// The one live key, else the one quiet key when no live key is there: a peer that went quiet may return, so
/// it is the addressee when nobody else is. Two live keys are ambiguous whatever the quiet ones are, and two
/// quiet keys with no live key are ambiguous too.
pub(crate) fn sole_live_else_quiet<Key>(
    keys: KeysNamed<impl Iterator<Item = Key>, impl Iterator<Item = Key>>,
) -> Result<Key, KeyOfError> {
    match sole(keys.live) {
        Err(KeyOfError::Unknown) => sole(keys.quiet),
        found => found,
    }
}

#[cfg(kani)]
mod proofs;
