//! The seams a consumer implements or is handed.
//!
//! Implement [`NodeApp`] to handle application payloads and [`NodeDriver`] to
//! own the session/IPC/HTTP request types; implement [`NodeSink`] to receive the
//! engine's surfacings. Everything else here is a value the engine passes *into*
//! those hooks.

// `NodeDriver` is portable — a browser implements the same seam. `IpcRequest`
// is not: it is the control socket's request envelope, and there is no socket
// off a host.
#[cfg(feature = "host")]
pub use crate::daemon::app::IpcRequest;
pub use crate::daemon::app::NodeDriver;
pub use crate::daemon::handler_ctx::HandlerCtx;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
pub use crate::daemon::state::TestDrop;
pub use crate::daemon::state::{
    EventLoopState, KeyOfError, Reach, RosterEntry, RosterSnapshot, Syncing,
};
pub use crate::gossip::NameRefusal;
pub use crate::gossip::app::{AppClass, AppFrameError, InboundApp, NodeApp};
pub use crate::gossip::event::{NodeEvent, NodeSink, SilentSink};
pub use crate::gossip::held_by_earlier_run::HeldByEarlierRun;
pub use crate::gossip::join_stall::JoinStall;
pub use crate::topology::{PathLabel, PeerLink, TopologyGraph, TopologyLink, TopologySnapshot};
pub use crate::transport::Lane;
