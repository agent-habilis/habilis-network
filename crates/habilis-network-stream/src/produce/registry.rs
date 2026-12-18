//! The registry of a node's open streams, by public id.

use std::collections::HashMap;
use std::sync::Mutex;

use habilis_network::iroh::endpoint::{Connection, SendStream};
use habilis_network::protocol;
use tokio::sync::oneshot;

use crate::code;
use crate::hash::{SECRET_LEN, StreamId, StreamSecret};

use std::{fmt, sync};
/// What a claim of an id that is not open is compared with, so that it does the work of one that is.
const NO_SECRET: [u8; SECRET_LEN] = [0; SECRET_LEN];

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
        // The secret is compared whether or not the id is open, against a fixed secret on a miss, so the work of a claim
        // does not tell an id that is not open from a secret that is wrong.
        let expected = entries
            .get(id)
            .map_or(&NO_SECRET, |entry| entry.secret.as_bytes());
        let secret_ok = protocol::ct_eq(secret.as_bytes(), expected);
        let entry: Option<(bool, &mut Option<oneshot::Sender<Link>>)> = entries
            .get_mut(id)
            .map(|entry| (secret_ok, &mut entry.waiting));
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

#[cfg(test)]
mod tests {
    use super::Registry;
    use crate::code;
    use crate::hash::{ID_LEN, SECRET_LEN, StreamId, StreamSecret};

    #[test]
    fn a_claim_of_an_id_that_is_not_open_is_unknown_even_with_the_fixed_secret() {
        let registry = Registry::default();
        let id = StreamId::from([1; ID_LEN]);
        let zero = StreamSecret::from([0; SECRET_LEN]);

        assert_eq!(
            registry.claim(&id, &zero).err(),
            Some(code::UNKNOWN),
            "the secret that an unknown id is compared with must not open it"
        );
    }

    #[test]
    fn a_claim_with_the_right_secret_takes_the_slot_once() {
        let registry = Registry::default();
        let id = StreamId::from([2; ID_LEN]);
        let secret = StreamSecret::from([7; SECRET_LEN]);
        let _attached = registry.open(id, StreamSecret::from([7; SECRET_LEN]));

        assert!(
            registry.claim(&id, &secret).is_ok(),
            "the right secret is admitted"
        );
        assert_eq!(
            registry.claim(&id, &secret).err(),
            Some(code::TAKEN),
            "the slot is taken once"
        );
        assert_eq!(
            registry
                .claim(&id, &StreamSecret::from([8; SECRET_LEN]))
                .err(),
            Some(code::UNKNOWN),
            "a wrong secret is told nothing about the stream"
        );
    }
}
