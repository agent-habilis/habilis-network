use super::RelayPath;

/// One rung of the default relay list: the URL of the relay, and how the rung reaches it.
///
/// # Examples
///
/// Rung 0 of the default list is a direct rung.
///
/// ```
/// use habilis_network::{DEFAULT_RELAY_LIST, RelayPath};
///
/// let rung_zero = DEFAULT_RELAY_LIST[0];
/// assert!(matches!(rung_zero.path(), RelayPath::Direct { .. }));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct DefaultRelay {
    pub(super) url: &'static str,
    pub(super) path: RelayPath,
}

impl DefaultRelay {
    /// The URL of the relay.
    #[must_use]
    pub fn url(self) -> &'static str {
        self.url
    }

    /// How the rung reaches its relay.
    #[must_use]
    pub fn path(self) -> RelayPath {
        self.path
    }
}
