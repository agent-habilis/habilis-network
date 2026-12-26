//! The protocol of a door: a joiner knocks, and the answer names the member that holds the door.
//!
//! A door is an endpoint with an identity of its own for each relay of the list. The request is 1
//! byte on 1 stream: whether the joiner needs a `WebRTC` lane. The answer is the endpoint id of
//! the holder. The id of the joiner is the one that the connection proves.

use std::fmt;
use std::sync::Arc;

use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::{EndpointId, RelayUrl};
use n0_future::time;
use tokio::sync::{Semaphore, mpsc};

use crate::util::clock::Instant;
use crate::util::tuning::DOOR_KNOCK;

use super::SharedKnockLimits;

/// ALPN of a knock. Wire-load-bearing: both ends must agree, so it moves only with a
/// deliberate protocol break.
pub(crate) const DOOR_ALPN: &[u8] = b"habilis-mesh/door/1";

/// What a joiner asks for in its knock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    /// The holder can link to the joiner as it is.
    AsItIs,
    /// The joiner needs a `WebRTC` lane: it has no IP path of its own.
    WebRtc,
}

impl Lane {
    /// The request frame.
    #[cfg(test)]
    pub(super) fn frame(self) -> [u8; 1] {
        match self {
            Self::AsItIs => [0],
            Self::WebRtc => [1],
        }
    }

    /// The lane that `frame` asks for. `None` for any other length or value.
    pub(super) fn of_frame(frame: &[u8]) -> Option<Self> {
        match frame {
            [0] => Some(Self::AsItIs),
            [1] => Some(Self::WebRtc),
            _ => None,
        }
    }
}

/// A knock that may lead to a dial, as the event loop gets it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Knock {
    /// The joiner, as its handshake proved it.
    pub(crate) joiner: EndpointId,
    pub(crate) lane: Lane,
    /// The relay of the door that the joiner knocked on.
    pub(crate) relay: RelayUrl,
}

/// The handler of 1 door.
#[derive(Clone)]
pub(super) struct DoorHandler {
    pub(super) holder: EndpointId,
    pub(super) relay: RelayUrl,
    /// The open connections of this door. The clones of the handler share it.
    pub(super) slots: Arc<Semaphore>,
    pub(super) limits: SharedKnockLimits,
    pub(super) knocks: mpsc::Sender<Knock>,
}

impl fmt::Debug for DoorHandler {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DoorHandler")
            .field("relay", &self.relay)
            .finish_non_exhaustive()
    }
}

impl DoorHandler {
    /// Read the knock and answer it. A knock that is not 1 known byte gets no answer.
    async fn serve(&self, connection: &Connection) {
        let Ok((mut send, mut recv)) = connection.accept_bi().await else {
            return;
        };
        let Ok(request) = recv.read_to_end(1).await else {
            return;
        };
        let Some(lane) = Lane::of_frame(&request) else {
            return;
        };
        let joiner = connection.remote_id();
        // The limits are on what a knock costs, which is the dial. The answer is 32 bytes, and a
        // joiner that knocks on each door at once needs each of them.
        // The room in the queue is taken first: a knock that a full queue drops must spend nothing
        // and start no cooldown, so that the next one can pass.
        if let Ok(room) = self.knocks.try_reserve()
            && self.limits.lock().admit(joiner, Instant::now())
        {
            room.send(Knock {
                joiner,
                lane,
                relay: self.relay.clone(),
            });
        }
        let written = send.write_all(self.holder.as_bytes()).await;
        if written.is_ok() && send.finish().is_ok() {
            // The joiner closes once it has read the id; a close here would cut the stream.
            connection.closed().await;
        }
    }
}

impl ProtocolHandler for DoorHandler {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let Ok(_slot) = self.slots.try_acquire() else {
            connection.close(1u32.into(), b"door full");
            return Ok(());
        };
        let _ = time::timeout(DOOR_KNOCK, self.serve(&connection)).await;
        connection.close(0u32.into(), b"door");
        Ok(())
    }
}
