//! The daemon's shared event loop — used by both `create` and `join`.
//!
//! The loop owns three kinds of work:
//!
//! - **External inputs**: stdin (interactive mode), IPC commands
//!   (`msg` / `poll`), and incoming gossip events.
//! - **Time-driven maintenance**: heartbeat keepalives, silence
//!   sweeps, gossip healer.
//! - **Shutdown**: ctrl-c / SIGTERM.
//!
//! `daemon` is orchestration + plumbing: the `select!` loop, IPC
//! command application (`ipc`), shared handler context (`ctx`),
//! in-memory accounting (`state`),
//! `config`, `setup`, housekeeping `timers`. The behavioral
//! subsystems are crate-root siblings, each its own `RUST_LOG`
//! target: `crate::gossip`, `crate::lifecycle`, `crate::beacon`,
//! `crate::lookup`.

// The node runtime is portable. What is *not* is gated inside these modules,
// pocket by pocket — signals, the orphan watch, the control socket, the state
// file, the multihop handle — rather than by gating the modules wholesale. A
// browser runs the same event loop as the CLI; it just has fewer inputs to it.
pub(crate) mod app;
pub(crate) mod config;
/// The lock of the one live daemon of a nickname, which unlocks when it drops.
#[cfg(feature = "host")]
pub(crate) mod daemon_lock;
pub(crate) mod goodbye_handle;
pub(crate) mod handler_ctx;
#[cfg(feature = "host")]
pub(crate) mod keep_fresh;
#[cfg(feature = "host")]
pub(crate) mod kept_socket;
/// The bytes of the member key file: the seed, the owner and the last run.
#[cfg(all(unix, feature = "host"))]
pub(crate) mod key_file;
/// The lock of the member key of a state file, which unlocks when it drops.
pub(crate) mod key_lock;
/// The lock of the locks folder, which keeps a start out of the check and the step of a run.
#[cfg(feature = "host")]
pub(crate) mod locks_folder;
pub(crate) mod node;
pub(crate) mod params;
// A byte-budgeted buffer of its own for partial multipart bodies.
pub(crate) use crate::reassembly;
pub(crate) mod daemon_holder;
/// The files of a state path, and the check that a start overwrites no file that no run made.
pub(crate) mod foreign_file;
pub(crate) mod setup;
pub(crate) mod setup_error;
pub(crate) mod state;

// The session state file the daemon writes for external readers (its
// sole writer). Daemon-session state, not a generic `util` helper.
#[cfg(feature = "host")]
pub(crate) mod state_file;
pub(crate) mod timers;

mod claim_gate;
/// Beacon policy: the co-host decision, split out of `event_loop`.
mod cohost_arm;
/// What the doors make the loop hold.
mod door_links;
pub(crate) mod event_loop;
/// Mesh healing and resubscribe, split out of `event_loop`.
mod heal;
mod join_retry;
mod probe_backoff;
#[cfg(all(unix, feature = "host"))]
pub(crate) mod registry;
/// The graceful-exit path, split out of `event_loop`.
mod shutdown;
mod takeover;
pub use daemon_holder::DaemonHolder;
pub use foreign_file::ForeignFile;
pub use setup_error::SetupError;
#[cfg(feature = "host")]
pub use shutdown::{OwnerPidError, validate_owner_pid};

// Crate-internal shorthands. The public spelling of all of these is
// `crate::runtime`, which is what a consumer imports.
// The model test of the holders reads the predicate of the product.
#[cfg(test)]
pub(crate) use cohost_arm::rival_recheck_applies;
pub(crate) use config::{CoHostPolicy, DriverMode, EventLoopConfig};
pub(crate) use door_links::DoorLinks;
pub(crate) use event_loop::run;
#[cfg(test)]
pub(crate) use heal::apply_rung_change;
