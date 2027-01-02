//! Per-member log path resolution and the body-redaction policy. The daemon
//! (which writes the file) and the rest of the binary agree on one source of
//! truth here.

use std::path::PathBuf;
use std::sync::OnceLock;

#[cfg(feature = "host")]
use crate::file_stem::{FileStem, OfMesh, OfNickname};
#[cfg(feature = "host")]
use crate::tuning::LOG_FILE_MAX_BYTES;

use std::env;
/// Log config, installed **once** at startup from the `--log-dir` /
/// `--log-max-bytes` / `--log-raw` flags. The consumer parses the flags and
/// calls [`configure`]; if it never does (a path that doesn't log to files)
/// the defaults apply.
///
/// # Examples
///
/// A log config turns on raw logging for the process.
///
/// ```
/// use habilis_network_util::log_config::{LogConfig, configure, log_raw};
///
/// let mut config = LogConfig::default();
/// config.raw = true;
/// configure(config);
/// assert!(log_raw());
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct LogConfig {
    /// The consumer's runtime base (see
    /// [`runtime_base`](crate::runtime_base)) — the default log root when
    /// `dir` is unset. `None` only on a path that never opens a log file.
    pub base: Option<PathBuf>,
    /// `--log-dir` override; `None` ⇒ the per-mesh folder under `base`.
    pub dir: Option<PathBuf>,
    /// `--log-max-bytes` override; `None` ⇒ [`LOG_FILE_MAX_BYTES`].
    pub max_bytes: Option<u64>,
    /// `--log-raw`: log raw message bodies. Default `false` — bodies are
    /// redacted to length + content-hash so log files are safe to share. Opt
    /// in only for a dev's own local debugging.
    pub raw: bool,
}

static LOG_CONFIG: OnceLock<LogConfig> = OnceLock::new();

/// Install the log-path config, once. A second call is ignored.
///
/// # Examples
///
/// Configure sets the limits that the log files use.
///
/// ```
/// use habilis_network_util::log_config::{LogConfig, configure, log_max_bytes};
///
/// let mut config = LogConfig::default();
/// config.max_bytes = Some(4096);
/// configure(config);
/// assert_eq!(log_max_bytes(), 4096);
/// ```
pub fn configure(config: LogConfig) {
    let _ = LOG_CONFIG.set(config);
}

fn config() -> LogConfig {
    LOG_CONFIG.get().cloned().unwrap_or_default()
}

/// Log base dir. The `--log-dir` flag overrides; default is the configured
/// runtime base (the per-user, `0700` base sockets + state files also use). The
/// per-mesh subfolder is added by [`log_file_path`].
///
/// Falls back to the temp dir only when a consumer configured neither — a path
/// that never opens a log file, so the value is unobservable.
///
/// # Examples
///
/// The log directory is never an empty path.
///
/// ```
/// use habilis_network_util::log_config::log_dir;
///
/// assert!(!log_dir().as_os_str().is_empty());
/// ```
#[must_use]
pub fn log_dir() -> PathBuf {
    let config = config();
    resolve_log_dir(config.dir, config.base)
}

/// The consumer's runtime base, for the fail-closed parent check the log sink
/// runs before it opens a file (see
/// [`ensure_parent_private`](crate::ensure_parent_private)). `None` when
/// no consumer configured one.
///
/// `host`-only, with the rest of the file-sink path: a browser has no log file
/// to open and so no parent to check.
///
/// # Examples
///
/// Without a configured base, the default applies.
///
/// ```
/// use habilis_network_util::log_config::configured_base;
///
/// assert!(configured_base().is_none());
/// ```
#[cfg(feature = "host")]
#[must_use]
pub fn configured_base() -> Option<PathBuf> {
    config().base
}

/// Resolver split out of [`log_dir`] so the policy is testable: the override
/// wins verbatim, else the consumer's runtime base.
fn resolve_log_dir(override_dir: Option<PathBuf>, base: Option<PathBuf>) -> PathBuf {
    override_dir.or(base).unwrap_or_else(env::temp_dir)
}

/// Per-member log file — `<mesh stem>/<nickname stem>.tracing.log`, inside the
/// mesh's runtime folder beside its `<nickname stem>.ipc.sock` / `<nickname stem>.state.json`.
/// The sink's `open()` creates the parent dir, so the nesting needs no
/// pre-creation here.
///
/// # Examples
///
/// A log file is named for its nickname.
///
/// ```
/// use habilis_network_util::FileStem;
/// use habilis_network_util::log_config::log_file_path;
///
/// let path = log_file_path(&FileStem::of_mesh("mesh"), &FileStem::of_nickname("alice"));
/// assert!(path.to_string_lossy().contains("alice"));
/// ```
#[cfg(feature = "host")]
#[must_use]
pub fn log_file_path(mesh: &FileStem<OfMesh>, nickname: &FileStem<OfNickname>) -> PathBuf {
    log_dir()
        .join(mesh.as_str())
        .join(format!("{nickname}.tracing.log"))
}

/// Max bytes a log file grows before rotating to `<file>.1`. The
/// `--log-max-bytes` flag overrides [`LOG_FILE_MAX_BYTES`]; `0` disables
/// rotation.
///
/// # Examples
///
/// The log limit is never zero.
///
/// ```
/// use habilis_network_util::log_config::log_max_bytes;
///
/// assert!(log_max_bytes() > 0);
/// ```
#[cfg(feature = "host")]
#[must_use]
pub fn log_max_bytes() -> u64 {
    config().max_bytes.unwrap_or(LOG_FILE_MAX_BYTES)
}

/// Whether message bodies are logged raw. Default `false`: bodies are
/// redacted to length + a short content-hash prefix so log files stay safe
/// to share with developers. `--log-raw` opts a local debugging run back
/// into raw bodies. See [`LogConfig::raw`].
///
/// # Examples
///
/// Raw logging is off by default.
///
/// ```
/// use habilis_network_util::log_config::log_raw;
///
/// assert!(!log_raw());
/// ```
#[must_use]
pub fn log_raw() -> bool {
    config().raw
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    #[test]
    fn default_is_the_configured_runtime_base() {
        let _guard = ::habilis_network_test_tracing::init();
        let base = crate::runtime_base("demo");
        assert_eq!(
            super::resolve_log_dir(None, Some(base.clone())),
            base,
            "the default log dir is the configured runtime base"
        );
    }

    #[test]
    fn override_wins_verbatim() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = super::resolve_log_dir(
            Some(PathBuf::from("/custom/x")),
            Some(PathBuf::from("/base")),
        );
        assert_eq!(dir, PathBuf::from("/custom/x"), "an override wins verbatim");
    }
}
