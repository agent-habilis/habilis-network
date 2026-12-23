//! The error of a stream hash token, which does not decode.

use std::error::Error;
use std::fmt;

/// The source of a failed step. A lower layer's error goes in whole.
type BoxedError = Box<dyn Error + Send + Sync>;
/// Why a stream hash token does not decode.
///
/// # Examples
///
/// A text that is not a stream hash returns this error.
///
/// ```
/// use habilis_network_stream::{HashError, StreamHash};
///
/// let error: HashError = StreamHash::decode("not a hash").unwrap_err();
/// assert!(!format!("{error:?}").is_empty());
/// ```
#[derive(Debug)]
#[non_exhaustive]
#[must_use]
pub enum HashError {
    /// The token is not a stream hash of this kind.
    WrongKind,
    /// The hash has a version this build does not know.
    UnknownVersion(u8),
    /// The hash sets flags this build does not know.
    UnknownFlags(u8),
    /// The flags leave out both `udp` and `webrtc`: the stream has no direct path to open on.
    NoDirectPath,
    /// The payload ends before one of its fields.
    Truncated(&'static str),
    /// A field of the hash does not decode.
    Field {
        /// The step that failed, for example `decode the address`.
        step: &'static str,
        /// The error of the layer that decodes the field.
        source: BoxedError,
    },
}

impl HashError {
    pub(crate) fn field<E: Into<BoxedError>>(step: &'static str) -> impl FnOnce(E) -> Self {
        move |source| Self::Field {
            step,
            source: source.into(),
        }
    }
}

impl fmt::Display for HashError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongKind => formatter.write_str("not a stream hash: wrong ticket kind"),
            Self::UnknownVersion(version) => {
                write!(formatter, "unsupported stream hash version: {version}")
            }
            Self::NoDirectPath => formatter
                .write_str("stream hash names no direct path: it needs `udp`, `webrtc`, or both"),
            Self::UnknownFlags(flags) => write!(
                formatter,
                "unsupported stream hash flags {flags:#04x}: upgrade to a newer build"
            ),
            Self::Truncated(what) => formatter.write_str(what),
            Self::Field { step, .. } => formatter.write_str(step),
        }
    }
}

impl Error for HashError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Field { source, .. } => Some(source.as_ref()),
            Self::WrongKind
            | Self::UnknownVersion(_)
            | Self::UnknownFlags(_)
            | Self::NoDirectPath
            | Self::Truncated(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io;

    use super::HashError;

    #[test]
    fn only_a_field_error_has_a_source_and_it_is_the_error_of_the_lower_layer() {
        let field = HashError::field("decode the address")(io::Error::other("lower layer"));

        let source = field.source().expect("a field error names its source");
        assert_eq!(
            source.to_string(),
            "lower layer",
            "the source is the error that the field raised"
        );
        for plain in [
            HashError::WrongKind,
            HashError::UnknownVersion(9),
            HashError::UnknownFlags(0x80),
            HashError::NoDirectPath,
            HashError::Truncated("short"),
        ] {
            assert!(plain.source().is_none(), "{plain} has no source");
        }
    }
}
