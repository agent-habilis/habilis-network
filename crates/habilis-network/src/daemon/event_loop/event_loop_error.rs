use std::{error, fmt};

use crate::daemon::SetupError;
/// Why the event loop of a mesh stopped with an error.
///
/// [`EventLoopError::Internal`] holds the causes that no caller acts on: the loop ended
/// on a failure of one of its tasks or of its endpoint. It keeps their text and chain.
///
/// # Examples
///
/// The event loop stopped on an internal fault. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::runtime::EventLoopError;
///
/// # fn demo(error: &EventLoopError) -> bool {
/// matches!(error, EventLoopError::Internal(_))
/// # }
/// ```
#[derive(Debug)]
#[non_exhaustive]
#[must_use]
pub enum EventLoopError {
    /// The run refused to start, for a reason that a caller acts on. A start that meets a daemon of its nickname
    /// gets [`SetupError::DaemonRuns`] from `setup_mesh`, before the run.
    Setup(SetupError),
    /// A cause no caller acts on. It keeps its text and its chain.
    Internal(Box<dyn error::Error + Send + Sync>),
}

impl EventLoopError {
    /// Wraps a cause no caller acts on, keeping its text and its chain.
    pub(super) fn internal(error: anyhow::Error) -> Self {
        Self::Internal(error.into())
    }

    /// The error of a run: a [`SetupError`] keeps its type, so a caller can match it, and any other cause is
    /// [`EventLoopError::Internal`].
    pub(super) fn of_run(error: anyhow::Error) -> Self {
        let typed: Result<SetupError, anyhow::Error> = error.downcast();
        match typed {
            Ok(setup) => Self::Setup(setup),
            Err(other) => Self::internal(other),
        }
    }
}

impl fmt::Display for EventLoopError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Setup(error) => fmt::Display::fmt(error, formatter),
            Self::Internal(error) => fmt::Display::fmt(error.as_ref(), formatter),
        }
    }
}

impl error::Error for EventLoopError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Setup(error) => error.source(),
            Self::Internal(error) => error.source(),
        }
    }
}
