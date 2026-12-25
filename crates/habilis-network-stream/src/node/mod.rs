//! A stream node: one endpoint that produces streams, opens them, or both.

mod open_plan;
mod stream_node;
mod stream_opts;

pub use stream_node::StreamNode;
pub use stream_opts::StreamOpts;

use std::time::Duration;

/// How long `create` waits for the endpoint to reach its home relay, so the
/// hash it mints carries it. Best effort: it never blocks past this.
///
/// A hash made with no relay stays unusable for a reader that has only the relay, so this covers
/// a slow start: 2 s for a kept relay that is silent, 1 s or more to measure the list, and about
/// 3 s for a home when UDP is blocked.
pub(super) const ONLINE_WAIT: Duration = Duration::from_secs(8);

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
