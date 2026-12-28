//! A stream node: one endpoint that produces streams, opens them, or both.

mod open_plan;
mod stream_node;
mod stream_opts;

pub use stream_node::StreamNode;
pub use stream_opts::StreamOpts;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
