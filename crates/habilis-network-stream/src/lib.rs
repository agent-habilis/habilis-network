//! Byte streams between two peers, addressed by a hash.
//!
//! A producer [`create`](StreamNode::create)s a stream and hands its
//! [`StreamHash`] to one consumer, which [`open`](StreamNode::open)s it. The
//! bytes ride one QUIC stream on a direct path by default — hole-punched UDP,
//! or a `WebRTC` data channel when a browser is on either end — on the relay
//! only when the stream's `transport` allows it. QUIC keeps them in order and paces the producer to the consumer.
//!
//! A stream is 1-1: its hash admits exactly one consumer, and a second one is
//! [`Refused::Taken`]. What goes over it is up to the producer.

#![cfg_attr(target_family = "wasm", deny(clippy::disallowed_methods))]

// A browser has no Tokio runtime: on wasm32, `tokio` is only the part of it that works there.
#[cfg(target_arch = "wasm32")]
extern crate habilis_network_browser_tokio as tokio;

mod error;
mod hash;
mod node;
mod produce;
mod read;
#[cfg(test)]
mod row;
#[cfg(test)]
mod wire_vectors;

pub use error::{HashError, StreamError};
pub use hash::{ID_LEN, SECRET_LEN, StreamHash, StreamId, StreamSecret};
pub use node::{StreamNode, StreamOpts};
pub use produce::Producer;
pub use read::{Reader, Refused};

/// The ALPN a stream rides on.
pub const STREAM_ALPN: &[u8] = b"habilis-network/stream/1";

/// Connection close codes. The producer closes with one of these to tell a
/// consumer why it has no stream, and [`Reader::read`] maps them to a
/// [`Refused`].
pub(crate) mod code {
    pub(crate) const DONE: u32 = 0;
    /// The reason that goes with [`DONE`]. A connection that loses its last handle closes with the code 0 too, but with
    /// no reason.
    pub(crate) const DONE_REASON: &[u8] = b"done";
    pub(crate) const UNKNOWN: u32 = 1;
    pub(crate) const TAKEN: u32 = 2;
    pub(crate) const RELAY_REFUSED: u32 = 3;
    pub(crate) const ABANDONED: u32 = 4;
}
