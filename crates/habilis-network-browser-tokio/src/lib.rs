//! The part of Tokio that works in a browser.
//!
//! A browser has no Tokio runtime, and a call that needs one compiles for wasm32 and panics when it
//! runs. So each crate of this workspace that builds for wasm32 sees this crate under the name `tokio`
//! there, and a path that this crate does not have does not compile. Add a part only if browser code
//! needs it and it works in a browser, and write the reason next to it.
//!
//! A crate that depends on this one only on wasm32 gives it the name `tokio`:
//!
//! ```
//! use habilis_network_browser_tokio as tokio;
//!
//! let (sender, mut receiver) = tokio::sync::oneshot::channel();
//! sender.send("a frame").expect("the receiver is alive");
//! assert_eq!(receiver.try_recv(), Ok("a frame"));
//! ```

// Channels and locks. They wake their tasks with no driver, timer or runtime of Tokio.
pub use tokio::sync;
// Macros that poll futures on the task that runs them.
pub use tokio::{join, pin, select, try_join};
