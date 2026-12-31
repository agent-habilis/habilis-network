//! The protocol of a door: a joiner knocks, and the answer names the member that holds the door.
//!
//! A door is an endpoint with an identity of its own for each relay of the list. The request is 1
//! byte on 1 stream: whether the joiner needs a `WebRTC` lane. The answer is 33 bytes: the endpoint
//! id of the holder, then 1 byte that says whether it is at its connection ceiling. The id of the
//! joiner is the one that the connection proves.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use iroh::endpoint::{Connection, Incoming};
use iroh::{EndpointId, RelayUrl};
use n0_future::time;
use tokio::sync::{Semaphore, mpsc, watch};

use crate::util::clock::Instant;
use crate::util::tuning::DOOR_LINGER;

use super::SharedKnockLimits;

/// ALPN of a knock. Wire-load-bearing: both ends must agree, so it moves only with a
/// deliberate protocol break.
pub(crate) const DOOR_ALPN: &[u8] = b"habilis-mesh/door/1";

/// What a joiner asks for in its knock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    /// The holder can link to the joiner as it is.
    AsItIs,
    /// The joiner needs a `WebRTC` lane: it has no UDP path of its own.
    WebRtc,
}

impl Lane {
    /// The request frame.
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

/// Whether the holder has a free connection, as the last byte of its answer says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum HolderRoom {
    #[default]
    Free,
    /// The holder is at its connection ceiling.
    Full,
}

impl HolderRoom {
    fn byte(self) -> u8 {
        match self {
            Self::Free => 0,
            Self::Full => 1,
        }
    }

    /// The room that `byte` says. A byte that a later version adds reads as [`Self::Free`].
    fn of_byte(byte: u8) -> Self {
        match byte {
            1 => Self::Full,
            _ => Self::Free,
        }
    }
}

/// What a door answers to a knock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DoorAnswer {
    /// The member that holds the door.
    pub(crate) holder: EndpointId,
    pub(crate) room: HolderRoom,
}

impl DoorAnswer {
    /// The length of the answer on the wire.
    pub(super) const FRAME_LEN: usize = 33;

    /// The answer frame.
    pub(super) fn frame(self) -> [u8; Self::FRAME_LEN] {
        let mut frame = [self.room.byte(); Self::FRAME_LEN];
        frame[..32].copy_from_slice(self.holder.as_bytes());
        frame
    }

    /// The answer that `frame` gives. `None` for any other length, or for no id.
    pub(super) fn of_frame(frame: &[u8]) -> Option<Self> {
        let frame = <&[u8; Self::FRAME_LEN]>::try_from(frame).ok()?;
        let (holder, room): (&[u8; 32], &[u8]) = frame.split_first_chunk()?;
        Some(Self {
            holder: EndpointId::from_bytes(holder).ok()?,
            room: HolderRoom::of_byte(*room.first()?),
        })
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
    /// The reading of the event loop, at the time of each answer.
    pub(super) room: Arc<watch::Sender<HolderRoom>>,
    pub(super) knocks: mpsc::Sender<Knock>,
    /// How long the handshake and the knock of 1 connection have together: `crate::util::tuning::DOOR_KNOCK` out of
    /// tests.
    pub(super) lifetime: Duration,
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
    /// Serve 1 attempt to connect: the handshake and the knock have `lifetime` together.
    pub(super) async fn take(&self, incoming: Incoming) {
        let started = Instant::now();
        let Ok(accepting) = incoming.accept() else {
            return;
        };
        let Ok(Ok(connection)) = time::timeout(self.lifetime, accepting).await else {
            return;
        };
        let Ok(_slot) = self.slots.try_acquire() else {
            connection.close(1u32.into(), b"door full");
            return;
        };
        let left = self.lifetime.saturating_sub(started.elapsed());
        let _ = time::timeout(left, self.serve(&connection)).await;
        connection.close(0u32.into(), b"door");
    }

    /// Give the knock of `joiner` to the loop, if there is room and the limits let it pass.
    fn queue(&self, joiner: EndpointId, lane: Lane) {
        // The door only asks: the loop takes from the limits when a dial really starts. A knock that
        // the limits refuse holds no place that another one needs.
        if self.limits.lock().may_pass(joiner, Instant::now())
            && let Ok(room) = self.knocks.try_reserve()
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
        // The limits are on what a knock costs, which is the dial. The answer is 33 bytes, and a
        // joiner that knocks on each door at once needs each of them.
        self.queue(joiner, lane);
        let answer = DoorAnswer {
            holder: self.holder,
            room: *self.room.borrow(),
        };
        let written = send.write_all(&answer.frame()).await;
        if written.is_ok() && send.finish().is_ok() {
            // The joiner closes once it has read the answer; a close here would cut the stream.
            let _ = time::timeout(DOOR_LINGER, connection.closed()).await;
        }
    }
}
