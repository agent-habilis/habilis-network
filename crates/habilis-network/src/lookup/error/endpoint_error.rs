use std::fmt;

use iroh::EndpointId;

use std::error;
use std::sync::Arc;
/// Why an endpoint cannot be built, or a `WebRTC` signal cannot be exchanged.
///
/// [`EndpointError::CapRefused`], [`EndpointError::NotANeighbor`] and [`EndpointError::Crossed`] are the refusals a
/// caller acts on: the peer is at its direct-peer cap, it is not yet a neighbor of
/// the multihop underlay, or it offers a session itself. [`EndpointError::Internal`] holds the other causes, which no
/// caller acts on; it keeps their text and their chain.
///
/// # Examples
///
/// A peer at its direct-peer cap turns the offer away with this error. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::net::EndpointError;
///
/// # fn demo(error: &EndpointError) -> bool {
/// matches!(error, EndpointError::CapRefused { .. })
/// # }
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
#[must_use]
pub enum EndpointError {
    /// The peer is at its direct-peer cap and turned the offer away. `source` is the
    /// exchange error the refusal came from.
    CapRefused {
        /// The peer that refused.
        remote: EndpointId,
        /// The exchange error.
        source: Arc<dyn error::Error + Send + Sync>,
    },
    /// The underlay of the peer turned us away: we are not a neighbor of it yet. `source` is
    /// the exchange error the refusal came from.
    NotANeighbor {
        /// The peer that refused.
        remote: EndpointId,
        /// The exchange error.
        source: Arc<dyn error::Error + Send + Sync>,
    },
    /// The peer offers us a session at the same time, and its offer wins. `source` is the exchange error the refusal
    /// came from.
    Crossed {
        /// The peer that refused.
        remote: EndpointId,
        /// The exchange error.
        source: Arc<dyn error::Error + Send + Sync>,
    },
    /// A cause no caller acts on. It keeps its text and its chain.
    Internal(Arc<dyn error::Error + Send + Sync>),
}

impl EndpointError {
    /// Wraps a cause no caller acts on, keeping its text and its chain.
    pub(crate) fn internal(error: anyhow::Error) -> Self {
        Self::Internal(Self::shared(error))
    }

    /// The cause of an error that more than one caller gets: each one that waited for the same round.
    pub(crate) fn shared(error: anyhow::Error) -> Arc<dyn error::Error + Send + Sync> {
        let cause: Box<dyn error::Error + Send + Sync> = error.into();
        // the callers share the cause
        Arc::from(cause)
    }
}

impl fmt::Display for EndpointError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CapRefused { remote, .. } => {
                write!(formatter, "{remote} is at its direct-peer cap")
            }
            Self::NotANeighbor { remote, .. } => write!(
                formatter,
                "{remote} holds no link vector of ours yet: not a neighbor"
            ),
            Self::Crossed { remote, .. } => {
                write!(formatter, "{remote} offers a session itself")
            }
            Self::Internal(error) => fmt::Display::fmt(error.as_ref(), formatter),
        }
    }
}

impl error::Error for EndpointError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::CapRefused { source, .. }
            | Self::NotANeighbor { source, .. }
            | Self::Crossed { source, .. } => Some(source.as_ref()),
            Self::Internal(error) => error.source(),
        }
    }
}
