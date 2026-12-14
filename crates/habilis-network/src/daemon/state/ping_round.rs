use std::collections::HashMap;
use std::time::Duration;

use n0_future::time::Instant as TokioInstant;

use crate::protocol::{AuthorKey, Message, MessageId, Nickname};

use tokio::sync::oneshot;

/// The first pong of a peer in a round: the nickname it signed and the RTT read from the probe it
/// names. The row keeps the nickname because the peer can leave the roster before the round ends.
#[derive(Debug, Clone)]
pub(crate) struct Pong {
    pub(crate) nickname: Nickname,
    pub(crate) rtt: Duration,
}

/// An in-flight RTT round. [`start_ping_round`](crate::ops::start_ping_round), which a driver
/// calls, arms it and sends the first probe at `t1`; the event loop sends the second, a fresh
/// ping, at the middle of the window, so that a probe lost on the way (the peer was not linked
/// yet, a dropped frame) is made up for. A pong names the probe it answers, so its RTT is read
/// from that probe's send, and a pong that names no probe of this round is dropped. A peer's
/// first pong is the one kept. The price is one more broadcast per round and one more pong per
/// peer. A peer is an author key, so two live keys of one nickname are two responders. A ping that
/// starts while the round is in flight joins it. The round is emitted and cleared at `deadline`,
/// or when the event loop ends.
#[derive(Debug)]
pub(crate) struct PingRound {
    pub(crate) t1: TokioInstant,
    pub(crate) deadline: TokioInstant,
    /// The probes of the round, by message id, with the instant each left.
    pub(crate) probes: HashMap<MessageId, TokioInstant>,
    /// The first pong of each peer, by author key.
    pub(crate) pongs: HashMap<AuthorKey, Pong>,
    /// The callers that wait for the finalized RTT rows: an in-process `ping` request has no event
    /// stream to read the `ping_report` event from. A caller of the CLI/IPC path is not here,
    /// because it consumes the event.
    pub(crate) responses: Vec<oneshot::Sender<Vec<(Nickname, u64)>>>,
}

impl PingRound {
    /// A round whose first probe is `first`, sent at `t1`.
    pub(crate) fn new(
        first: &Message,
        t1: TokioInstant,
        deadline: TokioInstant,
        response: Option<oneshot::Sender<Vec<(Nickname, u64)>>>,
    ) -> Self {
        Self {
            t1,
            deadline,
            probes: HashMap::from([(first.id.clone(), t1)]),
            pongs: HashMap::new(),
            responses: response.into_iter().collect(),
        }
    }

    /// Add a caller to the round: it gets the rows when the round is finalized.
    pub(crate) fn join(&mut self, response: Option<oneshot::Sender<Vec<(Nickname, u64)>>>) {
        self.responses.extend(response);
    }

    /// When the second probe is due: the middle of the window, once.
    pub(crate) fn second_probe_at(&self) -> Option<TokioInstant> {
        (self.probes.len() < 2).then(|| self.t1 + self.deadline.duration_since(self.t1) / 2)
    }

    /// Record the pong of `peer`, signed under `nickname`, that answers `probe`, arriving at
    /// `arrival`: the RTT is read from that probe's send, and the first pong of a peer is kept.
    /// `false` when `probe` is no probe of this round.
    pub(crate) fn record_pong(
        &mut self,
        peer: AuthorKey,
        nickname: Nickname,
        probe: &MessageId,
        arrival: TokioInstant,
    ) -> bool {
        let Some(sent) = self.probes.get(probe) else {
            return false;
        };
        let rtt = arrival.duration_since(*sent);
        self.pongs.entry(peer).or_insert(Pong { nickname, rtt });
        true
    }
}
