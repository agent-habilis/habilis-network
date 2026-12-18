//! The mailboxes the frame loop and the event loop share.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use habilis_network::protocol::{AuthorKey, Nickname};
use habilis_network::util::bounded_queue::BoundedQueue;

use crate::config::Config;
use crate::transport::Message;

/// Everything the frame loop and the event loop share.
///
/// Cloning shares the mailboxes rather than copying them; the driver keeps
/// one handle and each transport another.
pub(crate) struct Mailboxes<T: Config> {
    /// Decoded rollback packets, a queue for each sender, so a sender that floods fills its own queue and no other.
    inbound: Mutex<HashMap<AuthorKey, BoundedQueue<Message<T::Input>>>>,
    /// Raw lobby packets, a queue for each sender, so a sender that floods pushes out only its own. The newest are kept.
    lobby: Mutex<HashMap<AuthorKey, VecDeque<String>>>,
    /// The packets that a full mailbox refused or pushed out, counted.
    dropped: AtomicU64,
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

/// How many rollback packets of one sender wait for the frame loop. The loop drains them every frame, a peer sends a
/// few a frame, and the protocol resends what is unacknowledged, so a backlog this long is a loop that
/// is paused or not built. The queue keeps the oldest packets and drops the newest (see
/// `BoundedQueue`), so what it holds is an unbroken run from the first one.
pub(crate) const INBOUND_PER_SENDER: usize = 128;

/// How many senders have a rollback queue: the members of a mesh, at most. A packet of one more sender is dropped.
pub(crate) const INBOUND_SENDERS: usize = 1024;

/// How many lobby packets of one sender wait for the frame loop: presence and match packets, a few a second a peer. When
/// they are full the oldest go, because a presence is repeated and a match is announced once.
pub(crate) const LOBBY_PER_SENDER: usize = 32;

impl<T: Config> Mailboxes<T> {
    /// Queue a rollback packet of `pubkey` for the frame loop, or say that its queue is full and the packet is
    /// dropped. The drop is counted.
    pub(crate) fn file_inbound(&self, pubkey: AuthorKey, message: Message<T::Input>) -> bool {
        let Ok(mut inbound) = self.inbound.lock() else {
            return false;
        };
        let known = inbound.contains_key(&pubkey);
        let room = known || inbound.len() < INBOUND_SENDERS;
        let stored = room && {
            let queue = inbound
                .entry(pubkey)
                .or_insert_with(|| BoundedQueue::new(INBOUND_PER_SENDER));
            queue.push(message)
        };
        if !stored {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        stored
    }

    /// Queue a lobby packet of `pubkey` for the frame loop. When its queue is full the oldest packet of that sender goes, and the drop is
    /// counted. Says whether nothing was pushed out.
    pub(crate) fn file_lobby(&self, pubkey: AuthorKey, body: String) -> bool {
        let Ok(mut lobby) = self.lobby.lock() else {
            return false;
        };
        if !lobby.contains_key(&pubkey) && lobby.len() >= INBOUND_SENDERS {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let queue = lobby.entry(pubkey).or_default();
        let pushed_out = queue.len() >= LOBBY_PER_SENDER;
        if pushed_out {
            queue.pop_front();
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        queue.push_back(body);
        !pushed_out
    }

    /// Take every rollback packet waiting, each sender's in the order it was filed.
    pub(crate) fn take_inbound(&self) -> Vec<(AuthorKey, Message<T::Input>)> {
        let Ok(mut inbound) = self.inbound.lock() else {
            return Vec::new();
        };
        let mut taken = Vec::new();
        for (pubkey, queue) in inbound.iter_mut() {
            taken.extend(queue.take().into_iter().map(|message| (*pubkey, message)));
        }
        inbound.retain(|_, queue| !queue.is_empty());
        taken
    }

    /// Take every lobby packet waiting, each sender's in the order it was filed.
    pub(crate) fn take_lobby(&self) -> VecDeque<(AuthorKey, String)> {
        let Ok(mut lobby) = self.lobby.lock() else {
            return VecDeque::new();
        };
        let mut taken = VecDeque::new();
        for (pubkey, queue) in lobby.drain() {
            taken.extend(queue.into_iter().map(|body| (pubkey, body)));
        }
        taken
    }

    /// How many packets a full mailbox has dropped so far.
    #[cfg(test)]
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub(crate) fn new() -> Self {
        Self {
            inbound: Mutex::new(HashMap::new()),
            lobby: Mutex::new(HashMap::new()),
            dropped: AtomicU64::new(0),
            local_pubkey: Mutex::new(None),
            directory: Mutex::new(HashMap::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use habilis_network::protocol::AuthorKey;

    use super::{INBOUND_PER_SENDER, LOBBY_PER_SENDER, Mailboxes};
    use crate::test_game::{TestGame, TestInput};
    use crate::transport::{Body, Message};

    fn keepalive() -> Message<TestInput> {
        Message {
            magic: 1,
            body: Body::KeepAlive,
        }
    }

    #[test]
    fn a_paused_frame_loop_does_not_let_the_mailboxes_grow_without_limit() {
        let _guard = ::habilis_network_test_tracing::init();
        let mailboxes: Mailboxes<TestGame> = Mailboxes::new();
        let key = AuthorKey::from([7; 32]);

        for _ in 0..INBOUND_PER_SENDER + 10 {
            let _ = mailboxes.file_inbound(key, keepalive());
        }
        for _ in 0..LOBBY_PER_SENDER + 10 {
            let _ = mailboxes.file_lobby(key, "{}".to_owned());
        }

        assert_eq!(
            mailboxes.take_inbound().len(),
            INBOUND_PER_SENDER,
            "a sender's queue holds at most its capacity"
        );
        assert_eq!(
            mailboxes.take_lobby().len(),
            LOBBY_PER_SENDER,
            "the lobby queue holds at most its capacity"
        );
        assert_eq!(
            mailboxes.dropped(),
            20,
            "each packet that did not fit is counted"
        );
    }

    #[test]
    fn a_sender_that_floods_does_not_crowd_the_packets_of_another() {
        let _guard = ::habilis_network_test_tracing::init();
        let mailboxes: Mailboxes<TestGame> = Mailboxes::new();
        let flooder = AuthorKey::from([1; 32]);
        let player = AuthorKey::from([2; 32]);

        for _ in 0..INBOUND_PER_SENDER * 20 {
            let _ = mailboxes.file_inbound(flooder, keepalive());
        }
        let stored = mailboxes.file_inbound(player, keepalive());

        assert!(
            stored,
            "the packet of a player is stored while another sender floods"
        );
        let taken = mailboxes.take_inbound();
        let from_player = taken.iter().filter(|(sender, _)| *sender == player).count();
        assert_eq!(from_player, 1, "and it reaches the frame loop");
    }

    #[test]
    fn a_start_after_a_full_queue_of_old_presents_is_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let mailboxes: Mailboxes<TestGame> = Mailboxes::new();
        let key = AuthorKey::from([3; 32]);

        for _ in 0..LOBBY_PER_SENDER {
            let _ = mailboxes.file_lobby(key, "present".to_owned());
        }
        let kept = mailboxes.file_lobby(key, "start".to_owned());

        let taken = mailboxes.take_lobby();
        assert!(!kept, "an old packet was pushed out");
        assert_eq!(
            taken.back().map(|(_, body)| body.as_str()),
            Some("start"),
            "the newest packet is the one kept"
        );
        assert_eq!(
            taken.len(),
            LOBBY_PER_SENDER,
            "and the queue is still at its bound"
        );
    }

    #[test]
    fn a_sender_that_floods_the_lobby_does_not_push_out_the_start_of_a_player() {
        let _guard = ::habilis_network_test_tracing::init();
        let mailboxes: Mailboxes<TestGame> = Mailboxes::new();
        let flooder = AuthorKey::from([4; 32]);
        let player = AuthorKey::from([5; 32]);

        let _ = mailboxes.file_lobby(player, "start".to_owned());
        for _ in 0..LOBBY_PER_SENDER * 4 {
            let _ = mailboxes.file_lobby(flooder, "present".to_owned());
        }

        let taken = mailboxes.take_lobby();
        let from_player = taken.iter().filter(|(sender, _)| *sender == player).count();
        assert_eq!(
            from_player, 1,
            "the start of a player is still there, as the sender of the flood fills its own queue"
        );
    }
}
