use serde::{Deserialize, Serialize};

use super::{DigestError, digest_page};
use habilis_network_util::js_number::JsUint;

use crate::ContentHash;

/// The root of a store's digest: the hash of every entry, and the number of pages, at least one.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
#[serde(try_from = "RootWire")]
pub struct DigestRoot {
    root: ContentHash,
    // js-int: the wire form of a root is `RootWire`, whose total is a JsUint
    total: usize,
}

impl DigestRoot {
    /// Makes the root of `root` over `total` pages.
    ///
    /// # Errors
    ///
    /// [`DigestError::NoPages`] when `total` is zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use habilis_network_protocol::ContentHash;
    /// use habilis_network_protocol::digest::{DigestError, DigestRoot};
    ///
    /// assert!(DigestRoot::new(ContentHash::of(b"root"), 1).is_ok());
    /// assert!(matches!(DigestRoot::new(ContentHash::of(b"root"), 0), Err(DigestError::NoPages)));
    /// ```
    pub fn new(root: ContentHash, total: usize) -> Result<Self, DigestError> {
        if total == 0 {
            return Err(DigestError::NoPages);
        }
        Ok(Self { root, total })
    }

    /// The hash of all entries, sorted by key.
    #[must_use]
    pub fn root(&self) -> ContentHash {
        self.root
    }

    /// The number of pages, at least one.
    #[must_use]
    pub fn total(&self) -> usize {
        self.total
    }
}

/// The wire form of a [`DigestRoot`].
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootWire {
    root: String,
    total: JsUint,
}

impl Serialize for DigestRoot {
    /// A root over more pages than a `JavaScript` number holds does not serialize: the writer refuses it as the reader does.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error as _;

        let total = digest_page::js_count(self.total).map_err(S::Error::custom)?;
        RootWire {
            root: String::from_utf8_lossy(&self.root.hex()).into_owned(),
            total,
        }
        .serialize(serializer)
    }
}

impl TryFrom<RootWire> for DigestRoot {
    type Error = DigestError;

    fn try_from(wire: RootWire) -> Result<Self, Self::Error> {
        let root = ContentHash::decode_hex(&wire.root).ok_or(DigestError::NotHash)?;
        let total = usize::try_from(wire.total.get()).map_err(|_| DigestError::BadTotal)?;
        Self::new(root, total)
    }
}

#[cfg(test)]
mod tests {
    use super::DigestRoot;
    use crate::ContentHash;
    use crate::digest::DigestError;

    #[test]
    fn a_digest_root_round_trips_through_its_wire_form() {
        let root = DigestRoot::new(ContentHash::of(b"root"), 1).expect("a root with one page");
        let text = serde_json::to_string(&root).expect("a root must serialize");
        let back: DigestRoot = serde_json::from_str(&text).expect("a root must parse");
        assert_eq!(back, root, "a root must come back equal from its wire form");
    }

    #[test]
    fn a_digest_root_keeps_its_hash_and_its_number_of_pages() {
        let hash = ContentHash::of(b"root");
        let root = DigestRoot::new(hash, 5).expect("a root with five pages");
        assert_eq!(root.root(), hash, "the hash");
        assert_eq!(root.total(), 5, "the number of pages");
    }

    #[test]
    fn a_digest_root_with_zero_pages_is_refused() {
        let refused = DigestRoot::new(ContentHash::of(b"root"), 0);
        assert!(
            matches!(refused, Err(DigestError::NoPages)),
            "a digest has at least one page"
        );
    }
}
