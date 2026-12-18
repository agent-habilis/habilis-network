//! What a session reports to the application.

use habilis_network::protocol::js_number::JsUint;

use crate::frame::Frame;

/// Something the application should know about.
///
/// # Examples
///
/// A peer that goes silent is reported by its address.
///
/// ```
/// use habilis_network_netplay::Event;
///
/// let event = Event::Disconnected { address: "bob" };
/// assert!(matches!(event, Event::Disconnected { address: "bob" }));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Copy)]
#[non_exhaustive]
pub enum Event<Peer> {
    /// A peer finished its handshake.
    Synchronized {
        /// Who.
        address: Peer,
    },
    /// Every peer has synchronized; the match starts now.
    Running,
    /// A peer went silent past the timeout.
    Disconnected {
        /// Who.
        address: Peer,
    },
    /// A peer's checksum disagrees with ours: the two are no longer
    /// simulating the same game. Unrecoverable — see
    /// [`RollbackError::Desync`](crate::RollbackError::Desync).
    Desync {
        /// The frame that disagreed.
        frame: Frame,
        /// Our checksum.
        local: JsUint,
        /// Theirs.
        remote: JsUint,
    },
}
