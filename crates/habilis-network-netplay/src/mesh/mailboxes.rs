//! The mailboxes the frame loop and the event loop share.

use std::collections::HashMap;
use std::sync::Mutex;

use habilis_network::protocol::{AuthorKey, Nickname};
use habilis_network::util::bounded_queue::BoundedQueue;

use crate::config::Config;
use crate::transport::Message;

use std::fmt;
/// Everything the frame loop and the event loop share.
///
/// Cloning shares the mailboxes rather than copying them; the driver keeps
/// one handle and each transport another.
pub(crate) struct Mailboxes<T: Config> {
    /// Decoded rollback packets, tagged with the sender's public key.
    pub(crate) inbound: Mutex<BoundedQueue<(AuthorKey, Message<T::Input>)>>,
    /// Raw lobby packets, tagged with the sender's public key.
    pub(crate) lobby: Mutex<BoundedQueue<(AuthorKey, String)>>,
    /// This peer's own public key, known only once the event loop starts.
    pub(crate) local_pubkey: Mutex<Option<AuthorKey>>,
    /// Public key -> nickname, learned from inbound frames. The nickname is a label for display;
    /// the key is the identity, and a packet is addressed by key.
    pub(crate) directory: Mutex<HashMap<AuthorKey, Nickname>>,
}

impl<T: Config> fmt::Debug for Mailboxes<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Mailboxes").finish_non_exhaustive()
    }
}

/// How many rollback packets wait for the frame loop. The loop drains them every frame, a peer sends a
/// few a frame, and the protocol resends what is unacknowledged, so a backlog this long is a loop that
/// is paused or not built. The queue keeps the oldest packets and drops the newest (see
/// `BoundedQueue`), so what it holds is an unbroken run from the first one.
pub(crate) const INBOUND_CAP: usize = 1024;

/// How many lobby packets wait for the frame loop: presence and match packets, a few a second a peer.
pub(crate) const LOBBY_CAP: usize = 256;

impl<T: Config> Mailboxes<T> {
    /// Queue a rollback packet for the frame loop, or say that the queue is full and the packet is dropped.
    pub(crate) fn file_inbound(&self, pubkey: AuthorKey, message: Message<T::Input>) -> bool {
        let Ok(mut inbound) = self.inbound.lock() else {
            return false;
        };
        inbound.push((pubkey, message))
    }

    /// Queue a lobby packet for the frame loop, or say that the queue is full and the packet is dropped.
    pub(crate) fn file_lobby(&self, pubkey: AuthorKey, body: String) -> bool {
        let Ok(mut lobby) = self.lobby.lock() else {
            return false;
        };
        lobby.push((pubkey, body))
    }

    pub(crate) fn new() -> Self {
        Self {
            inbound: Mutex::new(BoundedQueue::new(INBOUND_CAP)),
            lobby: Mutex::new(BoundedQueue::new(LOBBY_CAP)),
            local_pubkey: Mutex::new(None),
            directory: Mutex::new(HashMap::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use habilis_network::protocol::AuthorKey;
    use habilis_network::util::bounded_queue::BoundedQueue;

    use super::{INBOUND_CAP, LOBBY_CAP, Mailboxes};
    use crate::test_game::{TestGame, TestInput};
    use crate::transport::{Body, Message};

    /// How many packets a mailbox holds.
    fn queued<Item>(queue: &Mutex<BoundedQueue<Item>>) -> usize {
        queue.lock().map_or(0, |held| held.len())
    }

    #[test]
    fn a_paused_frame_loop_does_not_let_the_mailboxes_grow_without_limit() {
        let _guard = ::habilis_network_test_tracing::init();
        let mailboxes: Mailboxes<TestGame> = Mailboxes::new();
        let keepalive: Message<TestInput> = Message {
            magic: 1,
            body: Body::KeepAlive,
        };
        let key = AuthorKey::from([7; 32]);

        for _ in 0..INBOUND_CAP + 10 {
            let _ = mailboxes.file_inbound(key, keepalive.clone());
        }
        for _ in 0..LOBBY_CAP + 10 {
            let _ = mailboxes.file_lobby(key, "{}".to_owned());
        }

        let inbound = queued(&mailboxes.inbound);
        let lobby = queued(&mailboxes.lobby);
        assert_eq!(
            inbound, INBOUND_CAP,
            "the inbound queue holds at most its capacity"
        );
        assert_eq!(
            lobby, LOBBY_CAP,
            "the lobby queue holds at most its capacity"
        );
    }
}
