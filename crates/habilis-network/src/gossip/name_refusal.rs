use std::fmt;

use crate::lifecycle::heartbeat::QUIET_TTL;
use crate::protocol::Nickname;

/// The peers that do not accept the nickname of this node, so its messages do not reach them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NameRefusal {
    /// Our nickname.
    pub nickname: Nickname,
    /// How many peers refuse it.
    pub refused_by: usize,
    /// How many peers there are: the roster, and the other node of the nickname when it refuses.
    pub peers: usize,
    /// A member of the roster refuses, so another member holds the nickname. Else only the other node
    /// that uses it refuses, and this node cannot say which of the 2 came first.
    pub by_a_peer: bool,
    /// How long the holder has been silent, when a peer says that it is.
    pub silent_secs: Option<u64>,
}

impl fmt::Display for NameRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            nickname,
            by_a_peer,
            silent_secs,
            ..
        } = self;
        if !by_a_peer {
            return write!(
                f,
                "Another node uses your nickname {nickname}. The 2 nodes do not show the messages of each other. No other peer refused your nickname so far. 1 of the 2 nodes must take a different nickname."
            );
        }
        write!(
            f,
            "A peer does not accept your nickname {nickname}, so your messages do not reach it. Another member holds the name: join with a different nickname."
        )?;
        if let Some(seconds) = silent_secs {
            let free_after = QUIET_TTL.as_secs() / 60;
            write!(
                f,
                " The holder is silent for {seconds} s. The name is free {free_after} min after it went silent."
            )?;
        }
        Ok(())
    }
}
