//! The signal connection of a round, and what its close says.

use std::future;

use iroh::endpoint::{Connection, ConnectionError};

use super::close_code::SIGNAL_ABORTED;

/// The signal connection of a round, on either side. A round that is given up drops it, and the close tells the peer that
/// no session comes of it. A round that ends by itself closes the connection first, and only the first close counts.
#[must_use = "dropping it tells the peer that the round is given up"]
pub(super) struct RoundConnection(pub(super) Connection);

impl Drop for RoundConnection {
    fn drop(&mut self) {
        self.0.close(SIGNAL_ABORTED.into(), b"round given up");
    }
}

/// Ends when the peer gives the round of `connection` up, or fails it. The code 0 does not end it: a side that is done
/// closes the connection too, and that close can come before the session is up here. A lost connection does not end it
/// either, because it says nothing about the session.
pub(super) async fn given_up(connection: &Connection) {
    let closed = connection.closed().await;
    if !matches!(closed, ConnectionError::ApplicationClosed(ref close) if close.error_code.into_inner() != 0)
    {
        let never: future::Pending<()> = future::pending();
        never.await;
    }
}
