//! Host-level helpers a consumer needs alongside the mesh itself: where its
//! runtime files live, the clock, the log sink, process introspection, the
//! build stamp.

#![cfg_attr(target_family = "wasm", deny(clippy::disallowed_methods))]

/// The clock that the processes of one boot share.
#[cfg(all(unix, feature = "host"))]
pub mod awake_clock;
pub mod bounded_fifo_set;
pub mod bounded_queue;
// Gated with its only caller, the engine's IPC listener: line framing over a
// unix socket / named pipe, which a browser has no equivalent of. `async-io` is
// also the crate's only tokio user.
pub mod bijection;
pub mod clock;
pub mod consts;
pub mod cooldown;
/// The signals that ask a program to end, for each program with a graceful end.
#[cfg(all(unix, feature = "host"))]
pub mod end_signals;
/// The walks that keep the files of a live run fresh from a cleaner of old temp files.
#[cfg(all(unix, feature = "host"))]
pub mod folder_walk;
pub mod jitter;
pub mod js_number;
#[cfg(all(feature = "async-io", not(target_arch = "wasm32")))]
pub mod line_read;
pub mod log_config;
pub mod moment;
/// Process helpers for the daemon: the parent-process walk that the orphan watch uses.
#[cfg(feature = "host")]
pub mod process;
/// What the system says about the start of a process: running, gone, or unknown.
#[cfg(feature = "host")]
pub mod process_start;
pub mod unix_secs;
// Portable: the reading itself is `cfg`'d down to `None` off a libc host, so
// the leak gauge compiles everywhere and simply reports 0 in a browser. Keeping
// the module un-gated is what lets `timers` stay free of `cfg` at its call sites.
pub mod process_usage;
pub mod resident_memory;
pub mod table;
pub mod tuning;
pub mod version;

#[cfg(all(unix, feature = "host"))]
mod base_verdict;
// What `check_runtime_base` found at the base, on Unix.
#[cfg(all(unix, feature = "host"))]
mod runtime_base_check;
mod runtime_dir;

#[cfg(all(unix, feature = "host"))]
pub use runtime_base_check::RuntimeBaseCheck;
#[cfg(all(unix, feature = "host"))]
pub use runtime_dir::SOCKET_PATH_CAPACITY;
#[cfg(all(unix, feature = "host"))]
pub use runtime_dir::check_runtime_base;
pub use runtime_dir::mesh_prefix;
#[cfg(feature = "host")]
pub use runtime_dir::{
    ensure_mesh_runtime_dir, ensure_parent_private, ensure_runtime_base, is_under_runtime_base,
    mesh_runtime_dir, runtime_base, runtime_base_env_var,
};
#[cfg(all(unix, feature = "host"))]
pub use runtime_dir::{no_link_flags, open_regular_file};

#[cfg(test)]
mod wire_vectors;

#[cfg(test)]
mod tests {
    use super::{is_under_runtime_base, mesh_prefix, runtime_base_env_var};
    use std::ffi::OsStr;
    use std::path::Path;

    #[test]
    fn runtime_base_is_deterministic_and_uid_scoped() {
        let _guard = ::habilis_network_test_tracing::init();
        // Regression guard: for a given product the base must be a fixed function
        // of the uid, not of the environment — a daemon and a later CLI in a
        // different context (cron/sudo/statusline) have to agree, or the CLI can't
        // find the socket.
        assert_eq!(
            super::runtime_dir::runtime_base_with("demo", None),
            super::runtime_dir::runtime_base_with("demo", None),
            "the runtime base is deterministic for one name"
        );
        let shown = super::runtime_dir::runtime_base_with("demo", None)
            .to_string_lossy()
            .into_owned();
        assert!(shown.starts_with("/tmp/demo-"), "unexpected base: {shown}");
        // …and two embedders never share a base, so their daemons can never
        // collide on a socket or read each other's state files.
        assert_ne!(
            super::runtime_dir::runtime_base_with("demo", None),
            super::runtime_dir::runtime_base_with("other", None),
            "different names give different runtime bases"
        );
    }

    #[test]
    fn runtime_base_env_var_and_override_respect_absolute_paths_only() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            runtime_base_env_var("agent-gossip"),
            "AGENT_GOSSIP_RUNTIME_DIR",
            "product name maps to uppercase snake_case env var"
        );
        let default = super::runtime_dir::runtime_base_with("agent-gossip", None);
        assert_eq!(
            super::runtime_dir::runtime_base_with(
                "agent-gossip",
                Some(OsStr::new("/tmp/custom-base")),
            ),
            Path::new("/tmp/custom-base"),
            "an absolute override replaces the default runtime base"
        );
        assert_eq!(
            super::runtime_dir::runtime_base_with("agent-gossip", Some(OsStr::new(""))),
            default,
            "an empty override falls back to the default runtime base"
        );
        assert_eq!(
            super::runtime_dir::runtime_base_with("agent-gossip", Some(OsStr::new("relative/dir"))),
            default,
            "a relative override falls back to the default so the base stays absolute"
        );
    }

    #[test]
    fn is_under_runtime_base_discriminates() {
        let _guard = ::habilis_network_test_tracing::init();
        let base = Path::new("/tmp/demo-1000");
        assert!(
            is_under_runtime_base(base, &base.join("abcdefghijkmnp/nick.state.json")),
            "a path under the runtime base is discriminated as inside"
        );
        assert!(
            !is_under_runtime_base(base, Path::new("/etc/passwd")),
            "a password path is not under the runtime base"
        );
        // The un-suffixed sibling is a different directory, not a parent.
        assert!(
            !is_under_runtime_base(base, Path::new("/tmp/demo/sessions/x.json")),
            "a path under another directory is not under the runtime base"
        );
    }

    #[test]
    fn truncates_to_16_chars() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            mesh_prefix("abcdefghijkmnpqrs").chars().count(),
            16,
            "a long mesh prefix is truncated to 16 characters"
        );
    }

    #[test]
    fn short_input_unchanged() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(mesh_prefix("abcd"), "abcd", "a short input is unchanged");
    }

    #[test]
    fn result_is_a_prefix_of_input() {
        let _guard = ::habilis_network_test_tracing::init();
        let input = "abcdefghijkmnpqrstuvwx";
        assert!(
            input.starts_with(&mesh_prefix(input)),
            "the mesh prefix is a prefix of its input"
        );
    }

    #[test]
    fn stem_is_path_safe_ascii() {
        let _guard = ::habilis_network_test_tracing::init();
        // The stem goes straight into a path, so it must carry no separator
        // and nothing needing escaping. Fed a *real* id (bare Base58), not the
        // short labels the cases above use.
        let stem = mesh_prefix("2UXAThUkdBAbiJNXvCt4YeMGQ9myFg7gJJZSr3pG3MAG");
        assert!(
            stem.bytes().all(|byte| byte.is_ascii_alphanumeric()),
            "{stem}"
        );
    }
}
