//! The protocol of a door: a joiner knocks, and the answer names the member that holds the door.
//!
//! A door is an endpoint with an identity of its own for each relay of the list. The request is 1
//! byte on 1 stream: whether the joiner needs a `WebRTC` lane. The answer is the endpoint id of
//! the holder. The id of the joiner is the one that the connection proves.

use std::fmt;
use std::sync::Arc;

use iroh::endpoint::{Connection, Incoming};
use iroh::{EndpointId, RelayUrl};
use n0_future::time;
use tokio::sync::{Semaphore, mpsc};

use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_KNOCK, DOOR_LINGER};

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
    /// Its handshakes and open connections together.
    pub(super) pending: Arc<Semaphore>,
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
    /// Serve 1 attempt to connect: the handshake and the knock have [`DOOR_KNOCK`] together.
    pub(super) async fn take(&self, incoming: Incoming) {
        let started = Instant::now();
        let Ok(accepting) = incoming.accept() else {
            return;
        };
        let Ok(Ok(connection)) = time::timeout(DOOR_KNOCK, accepting).await else {
            return;
        };
        let Ok(_slot) = self.slots.try_acquire() else {
            connection.close(1u32.into(), b"door full");
            return;
        };
        let left = DOOR_KNOCK.saturating_sub(started.elapsed());
        let _ = time::timeout(left, self.serve(&connection)).await;
        connection.close(0u32.into(), b"door");
    }

    /// Give the knock of `joiner` to the loop, if there is room and the limits let it pass.
    fn queue(&self, joiner: EndpointId, lane: Lane) {
        // Both under the lock of the limits, which every door shares: a knock that the limits
        // refuse never holds a place that another one needs, and one that a full queue drops
        // spends nothing and starts no cooldown.
        let mut limits = self.limits.lock();
        if let Ok(room) = self.knocks.try_reserve()
            && limits.admit(joiner, Instant::now())
        {
            room.send(Knock {
                joiner,
                lane,
                relay: self.relay.clone(),
            });
        }
    }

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
        self.queue(joiner, lane);
        let written = send.write_all(self.holder.as_bytes()).await;
        if written.is_ok() && send.finish().is_ok() {
            // The joiner closes once it has read the id; a close here would cut the stream.
            let _ = time::timeout(DOOR_LINGER, connection.closed()).await;
        }
    }
}
