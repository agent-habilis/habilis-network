//! The error of an IPC call under a runtime base that the client cannot trust.

use std::{error, fmt, path};

/// The runtime base is not a private folder of this user, so the client does not talk to a socket
/// under it: another user could have made the folder and put a socket there. Typed, so that a
/// caller tells it from [`NoDaemon`](super::no_daemon::NoDaemon): there may be a daemon, and the
/// client will not look for it here.
///
/// # Examples
///
/// The base and the reason, carried by the error. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::runtime::ipc::UnsafeRuntimeBase;
///
/// # fn demo(refused: UnsafeRuntimeBase) {
/// eprintln!("refused {}: {}", refused.base.display(), refused.reason);
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UnsafeRuntimeBase {
    /// The runtime base that was refused.
    pub base: path::PathBuf,
    /// Why: a link, a file, a folder of another user, or a folder that others can write to; or
    /// that the check itself failed.
    pub reason: String,
}

impl fmt::Display for UnsafeRuntimeBase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The reasons of the base check already name the base; print it once.
        let base = self.base.display().to_string();
        if self.reason.contains(&base) {
            write!(
                formatter,
                "The runtime base cannot be trusted: {}",
                self.reason
            )
        } else {
            write!(
                formatter,
                "The runtime base {base} cannot be trusted: {}",
                self.reason
            )
        }
    }
}

impl error::Error for UnsafeRuntimeBase {}

#[cfg(test)]
mod tests {
    use super::UnsafeRuntimeBase;
    use std::path::PathBuf;

    #[test]
    fn the_text_names_the_base_and_the_reason() {
        let _guard = ::habilis_network_test_tracing::init();
        let refused = UnsafeRuntimeBase {
            base: PathBuf::from("/tmp/some-base"),
            reason: "the check failed: permission denied".to_owned(),
        };
        assert_eq!(
            refused.to_string(),
            "The runtime base /tmp/some-base cannot be trusted: the check failed: permission denied",
            "a reason that does not name the base gets the base from the text"
        );
    }

    #[test]
    fn the_text_prints_the_base_once_when_the_reason_names_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let refused = UnsafeRuntimeBase {
            base: PathBuf::from("/tmp/some-base"),
            reason: "runtime dir /tmp/some-base is not a directory — remove it".to_owned(),
        };
        assert_eq!(
            refused.to_string(),
            "The runtime base cannot be trusted: runtime dir /tmp/some-base is not a directory — remove it",
            "a reason that names the base is not preceded by the base again"
        );
    }
}
