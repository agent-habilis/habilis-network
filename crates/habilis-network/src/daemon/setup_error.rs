//! The error of a mesh setup: resolving the join target and bringing the mesh up.

use std::error::Error;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use super::{DaemonHolder, ForeignFile};
use crate::invite::InviteError;
use crate::protocol::{MeshId, Nickname, UnlockError};
use crate::resolver::ResolveError;
use crate::util::tuning;
use habilis_network_protocol::ConfigError;

/// Why a mesh cannot be set up.
///
/// The named variants are the causes a caller acts on: the frontends prompt for a
/// password, drop a flag, or print the text that the agent-gossip skills grep for.
/// [`SetupError::Internal`] holds the other causes, which no caller acts on; it
/// keeps their text and their chain. A connect timeout to the creator of a mesh (the
/// "creator unreachable" that the gossip-join skill describes) lands in `Internal`.
///
/// # Examples
///
/// Naming both a mesh and a topic is a setup error.
///
/// ```
/// use habilis_network::runtime::SetupError;
///
/// assert!(matches!(SetupError::MeshAndTopic, SetupError::MeshAndTopic));
/// ```
#[derive(Debug)]
#[non_exhaustive]
#[must_use]
pub enum SetupError {
    /// The id needs a password and none was given. A frontend prompts for it.
    PasswordRequired,
    /// The password does not open the id, or the id has none to open.
    Unlock(UnlockError),
    /// The invite carries no password, and one was given. Drop the flag.
    InviteNoPassword,
    /// The invite does not redeem.
    Invite(InviteError),
    /// The mesh id does not resolve.
    Resolve(ResolveError),
    /// The config refuses the mesh.
    Config(ConfigError),
    /// Both a mesh id and a topic were given.
    MeshAndTopic,
    /// The topic string is empty or whitespace.
    EmptyTopic,
    /// The cap on connections is below the minimum, `0` too. The setup does not raise it.
    MaxConnectionsBelowMinimum {
        /// The cap that the caller gave.
        value: usize,
        /// The lowest cap that the engine accepts.
        minimum: usize,
    },
    /// A daemon of this nickname on the mesh runs in the runtime base, so the start would be its twin: it answers on
    /// its control socket, or it holds the daemon lock. The lock file of the daemon can be gone, because a cleaner of
    /// old temp files deletes it: the socket that answers is then the proof that the daemon lives.
    ///
    /// Limits: a daemon of an in-process driver binds no socket, so only its lock file refuses a twin of it. A
    /// deleted socket is bound again on a state refresh, whose timer stops while the machine sleeps, so a start in the
    /// first seconds after a wake can miss it.
    DaemonRuns {
        /// The mesh of the live daemon.
        mesh: MeshId,
        /// The nickname of the live daemon.
        nickname: Nickname,
        /// What shows that the daemon runs: its socket, its pid, or a held lock file.
        holder: DaemonHolder,
        /// How long the start waited for that daemon to end, when it waited for the whole bound.
        waited: Option<Duration>,
    },
    /// Another daemon holds the member key of the state file of this start.
    KeyHeld {
        /// The key file that the other daemon holds.
        key_file: PathBuf,
        /// The pid of the other daemon, when its record names one.
        holder: Option<u32>,
        /// How long the start waited for that daemon to end, when it waited for the whole bound.
        waited: Option<Duration>,
    },
    /// A run that a newer run of its member replaced holds the path of this start. It is no member now, and the app
    /// that it runs for still reads it: that app leaves, and then a start here takes the member back.
    HolderReplaced {
        /// The pid of the replaced run.
        holder: u32,
    },
    /// Another start or run held the locks folder of the runtime base for the whole wait of the start. Each holder
    /// holds it for a few file steps only, so a holder that keeps it is a stuck process.
    LocksFolderHeld {
        /// The locks folder.
        folder: PathBuf,
        /// How long the start waited.
        waited: Duration,
    },
    /// A file at the state path that no run made. The start wrote nothing.
    ForeignFile(ForeignFile),
    /// A cause no caller acts on. The text and the chain are the cause's own.
    Internal(Box<dyn Error + Send + Sync>),
}

impl SetupError {
    /// Wraps a cause no caller acts on, keeping its text and its chain.
    pub(crate) fn internal(error: anyhow::Error) -> Self {
        Self::Internal(error.into())
    }

    /// Whether this refusal is about a run that holds the path of the start.
    #[cfg(all(unix, feature = "host"))]
    pub(crate) fn names_a_holder(&self) -> bool {
        matches!(self, Self::DaemonRuns { .. } | Self::KeyHeld { .. })
    }

    /// This refusal, from a start that first waited `waited` for an earlier daemon that did not end.
    pub(crate) fn after_wait(mut self, bound: Duration) -> Self {
        if let Self::DaemonRuns { waited, .. } | Self::KeyHeld { waited, .. } = &mut self {
            *waited = Some(bound);
        }
        self
    }

    /// The error of a setup: a [`SetupError`] inside it keeps its type, so a caller can match it, and any other
    /// cause is [`SetupError::Internal`].
    pub(crate) fn of_setup(error: anyhow::Error) -> Self {
        let typed: Result<Self, anyhow::Error> = error.downcast();
        typed.unwrap_or_else(Self::internal)
    }
}

/// The words before a refusal that came after a wait of `waited` for an earlier daemon.
fn stayed(waited: Duration) -> String {
    format!("an earlier daemon did not end in {} s: ", waited.as_secs())
}

impl fmt::Display for SetupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PasswordRequired => {
                formatter.write_str("this mesh is password-protected — pass --password")
            }
            Self::Unlock(error) => fmt::Display::fmt(error, formatter),
            Self::InviteNoPassword => {
                formatter.write_str("this invite has no password — drop --password")
            }
            Self::Invite(error) => fmt::Display::fmt(error, formatter),
            Self::Resolve(error) => fmt::Display::fmt(error, formatter),
            Self::Config(error) => fmt::Display::fmt(error, formatter),
            Self::ForeignFile(file) => fmt::Display::fmt(file, formatter),
            Self::MeshAndTopic => formatter.write_str("pass only one of mesh / topic"),
            Self::EmptyTopic => formatter.write_str("topic string must not be empty"),
            Self::MaxConnectionsBelowMinimum { value, minimum } => write!(
                formatter,
                "max connections is {value}: the lowest value is {minimum} (the default is {})",
                tuning::MAX_CONNECTIONS
            ),
            Self::KeyHeld {
                key_file,
                holder,
                waited,
            } => {
                let after: String = waited.map(stayed).unwrap_or_default();
                let holder: String =
                    holder.map_or_else(|| "unknown".to_owned(), |pid| pid.to_string());
                write!(
                    formatter,
                    "{after}another daemon still runs on this state file and holds the member key {} (pid {holder}): if it stops now, try again. If it stays, leave the mesh there, or use another --state-file",
                    key_file.display()
                )
            }
            Self::HolderReplaced { holder } => write!(
                formatter,
                "a newer session of this member replaced the daemon on this path (pid {holder}), which is no member now"
            ),
            Self::DaemonRuns {
                mesh,
                nickname,
                holder,
                waited,
            } => {
                let after: String = waited.map(stayed).unwrap_or_default();
                formatter.write_str(&after)?;
                match holder {
                    DaemonHolder::Socket => write!(
                        formatter,
                        "another daemon already runs as {nickname} on mesh {mesh} in this runtime folder, and it answers on its control socket: use it, or leave the mesh there. If it stops now, try again"
                    ),
                    DaemonHolder::Process(pid) => write!(
                        formatter,
                        "another daemon already runs as {nickname} on mesh {mesh} in this runtime folder (pid {pid}): use it, or leave the mesh there. If it stops now, try again"
                    ),
                    DaemonHolder::Lock(path) => write!(
                        formatter,
                        "a process holds the daemon lock {} of {nickname} on mesh {mesh}, and the lock file names no live daemon: end that process",
                        path.display()
                    ),
                }
            }
            Self::LocksFolderHeld { folder, waited } => write!(
                formatter,
                "another start or run held the locks folder {} for {} s: end the process that holds it, then start again",
                folder.display(),
                waited.as_secs()
            ),
            Self::Internal(error) => fmt::Display::fmt(error.as_ref(), formatter),
        }
    }
}

impl Error for SetupError {
    /// The forwarding variants print their inner text, so the chain continues at the inner
    /// error's own source. Naming the inner error here would print its text twice.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        let inner: &dyn Error = match self {
            Self::Unlock(error) => error,
            Self::Invite(error) => error,
            Self::Resolve(error) => error,
            Self::Config(error) => error,
            Self::Internal(error) => &**error,
            Self::PasswordRequired
            | Self::InviteNoPassword
            | Self::MeshAndTopic
            | Self::EmptyTopic
            | Self::MaxConnectionsBelowMinimum { .. }
            | Self::DaemonRuns { .. }
            | Self::KeyHeld { .. }
            | Self::HolderReplaced { .. }
            | Self::LocksFolderHeld { .. }
            | Self::ForeignFile(_) => return None,
        };
        inner.source()
    }
}

#[cfg(test)]
mod tests {
    use super::SetupError;
    use crate::protocol::UnlockError;

    /// The texts the agent-gossip skills grep the daemon stderr for. Changing one
    /// breaks them, so each is pinned here.
    #[test]
    fn the_grepped_texts_are_pinned() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            SetupError::PasswordRequired.to_string(),
            "this mesh is password-protected — pass --password",
            "the password-required text is pinned"
        );
        assert_eq!(
            SetupError::Unlock(UnlockError::WrongPassword).to_string(),
            "wrong password",
            "the wrong password text is pinned"
        );
    }
}

#[cfg(test)]
mod chain_tests {

    use super::SetupError;

    use std::io;
    use std::io::ErrorKind;
    use std::time::Duration;
    #[test]
    fn an_internal_cause_keeps_its_chain() {
        let _guard = ::habilis_network_test_tracing::init();
        let io = io::Error::new(ErrorKind::AddrInUse, "Address already in use");
        let cause = anyhow::Error::new(io).context("bind the endpoint");
        let error = anyhow::Error::new(SetupError::internal(cause));
        let text = format!("{error:#}");
        assert!(
            text.contains("Address already in use"),
            "the io cause of SetupError is lost: {text}"
        );
    }

    /// The words of a wait belong to the refusal of the earlier daemon. A start that waited and then failed for
    /// another reason keeps the text and the causes of that failure.
    #[test]
    fn a_failure_of_another_cause_keeps_its_text_after_a_wait() {
        let _guard = ::habilis_network_test_tracing::init();
        let io = io::Error::new(ErrorKind::PermissionDenied, "Permission denied");
        let cause = anyhow::Error::new(io).context("write the state folder");
        let waited = SetupError::internal(cause).after_wait(Duration::from_secs(15));
        let text = format!("{:#}", anyhow::Error::new(waited));
        assert_eq!(
            text, "write the state folder: Permission denied",
            "a failure of another cause took the words of the wait"
        );
    }
}
