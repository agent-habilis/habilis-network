//! The browser end of the hidden-tab diagnosis: 1 QUIC connection over a `WebRTC` data channel.
//!
//! The page does the logging; this crate only reports what happens on the connection.

#![cfg(target_family = "wasm")]

mod link;

pub use link::{Link, join};
