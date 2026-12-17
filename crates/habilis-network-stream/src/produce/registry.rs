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

/// One claim on the slot of a stream. `entry` is the open stream under the id, if any, as whether the
/// consumer's secret matches and its consumer slot. The right secret takes the slot once: the slot
/// that is there goes to the consumer, and the next claim finds it empty and is told `TAKEN`. A wrong
/// secret gets the answer of an id that is not open (`UNKNOWN`) and leaves the slot as it was, whether
/// or not the stream is taken, so the answer tells a stranger nothing about which streams exist.
pub(super) fn claim_slot<Slot>(entry: Option<(bool, &mut Option<Slot>)>) -> Result<Slot, u32> {
    match entry {
        Some((true, waiting)) => waiting.take().ok_or(code::TAKEN),
        Some((false, _)) | None => Err(code::UNKNOWN),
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
        let entry: Option<(bool, &mut Option<oneshot::Sender<Link>>)> =
            entries.get_mut(id).map(|entry| {
                let secret_ok = protocol::ct_eq(secret.as_bytes(), entry.secret.as_bytes());
                (secret_ok, &mut entry.waiting)
            });
        claim_slot(entry)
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
