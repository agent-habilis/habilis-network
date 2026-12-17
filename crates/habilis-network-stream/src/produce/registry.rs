//! The registry of a node's open streams, by public id.

use std::collections::HashMap;
use std::sync::Mutex;

use habilis_network::iroh::endpoint::{Connection, SendStream};
use habilis_network::protocol;
use tokio::sync::oneshot;

use crate::code;
use crate::hash::{StreamId, StreamSecret};

use std::{fmt, sync};
/// A consumer, admitted: the connection and the half the producer writes.
pub(super) struct Link {
    pub(super) connection: Connection,
    pub(super) send: SendStream,
}

/// One open stream. `waiting` is taken by the first consumer that presents the
/// secret; afterwards the stream is spent.
#[derive(Debug)]
pub(super) struct Entry {
    pub(super) secret: StreamSecret,
    pub(super) waiting: Option<oneshot::Sender<Link>>,
}

/// What a consumer that presents an id and a secret gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Claim {
    /// The consumer is admitted: it takes the one slot.
    Admit,
    /// The secret is right and the slot is taken.
    Taken,
    /// No such stream, or a wrong secret.
    Unknown,
}

/// One claim, as a step over what the registry knows: whether the id is open, whether the secret
/// matches, and whether the slot is still free. It returns the answer and whether the slot is free
/// afterwards. A wrong secret gets the answer of an id that is not open, whatever the slot holds, so
/// the answer tells a stranger nothing about which streams exist or which are taken; the right
/// secret takes the slot once, and every claim after it is `Taken`.
pub(super) fn claim_step(known: bool, secret_ok: bool, waiting: bool) -> (Claim, bool) {
    if !known || !secret_ok {
        (Claim::Unknown, waiting)
    } else if waiting {
        (Claim::Admit, false)
    } else {
        (Claim::Taken, false)
    }
}

/// Every stream a node has open, by public id.
#[derive(Default)]
pub(crate) struct Registry(Mutex<HashMap<StreamId, Entry>>);

impl Registry {
    pub(super) fn entries(&self) -> sync::MutexGuard<'_, HashMap<StreamId, Entry>> {
        self.0.lock().expect("the stream registry is poisoned")
    }

    pub(super) fn open(&self, id: StreamId, secret: StreamSecret) -> oneshot::Receiver<Link> {
        let (waiting, attached) = oneshot::channel();
        self.entries().insert(
            id,
            Entry {
                secret,
                waiting: Some(waiting),
            },
        );
        attached
    }

    pub(super) fn forget(&self, id: &StreamId) {
        self.entries().remove(id);
    }

    /// Forget `id` unless a consumer has claimed it; `true` when forgotten.
    /// Under the lock [`claim`](Self::claim) takes, so a consumer that has
    /// presented the secret cannot be dropped between its claim and its link.
    pub(super) fn forget_unless_claimed(&self, id: &StreamId) -> bool {
        let mut entries = self.entries();
        if entries.get(id).is_some_and(|entry| entry.waiting.is_none()) {
            return false;
        }
        entries.remove(id);
        true
    }

    /// Everything open is abandoned: every waiting producer's `attached` ends.
    pub(crate) fn clear(&self) {
        self.entries().clear();
    }

    /// The one consumer slot for `id`, if `secret` opens it. Taking the slot and
    /// checking it was free are one critical section, so two consumers racing
    /// the same hash cannot both be admitted.
    pub(super) fn claim(
        &self,
        id: &StreamId,
        secret: &StreamSecret,
    ) -> Result<oneshot::Sender<Link>, u32> {
        let mut entries = self.entries();
        let entry = entries.get_mut(id);
        let secret_ok: bool = entry
            .as_ref()
            .is_some_and(|entry| protocol::ct_eq(secret.as_bytes(), entry.secret.as_bytes()));
        let waiting = entry.as_ref().is_some_and(|entry| entry.waiting.is_some());
        let (claim, _) = claim_step(entry.is_some(), secret_ok, waiting);
        match (claim, entry) {
            (Claim::Admit, Some(entry)) => entry.waiting.take().ok_or(code::TAKEN),
            (Claim::Taken, _) => Err(code::TAKEN),
            (Claim::Admit | Claim::Unknown, _) => Err(code::UNKNOWN),
        }
    }
}

impl fmt::Debug for Registry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let open = self.entries().len();
        formatter
            .debug_struct("Registry")
            .field("open", &open)
            .finish()
    }
}

impl fmt::Debug for Link {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Link")
            .field("remote", &self.connection.remote_id())
            .finish_non_exhaustive()
    }
}

#[cfg(kani)]
mod proofs;
