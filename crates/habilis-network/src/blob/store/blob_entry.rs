use std::collections::HashSet;
use std::path::PathBuf;

use crate::protocol::crypto::TicketSecret;

use crate::blob::ContentId;

use super::blob_ledger::Spooled;

/// One spooled blob: the metadata the fetch path needs, plus the spool path to
/// stream from. No bytes are held.
#[derive(Debug, Clone)]
pub(crate) struct BlobEntry {
    pub path: PathBuf,
    pub size: u64,
    /// The value the producer compares a presented token against
    /// (constant-time): the raw bearer secret, or — when the blob is
    /// password-protected — the Argon2id stretch of the ticket's public salt.
    pub secret: TicketSecret,
    /// The public salt the ticket carries (equal to `secret` when not
    /// passworded). Retained so a deduped re-registration mints a ticket that
    /// still matches this entry's compare `secret`.
    pub(super) ticket_secret: TicketSecret,
    /// Whether the minted ticket is password-protected.
    pub(super) password: bool,
    /// Every content group that offloaded these bytes. The spool file goes
    /// only when the last of them is evicted.
    pub(super) owners: HashSet<ContentId>,
    /// A group claimed this blob past `MAX_BLOB_OWNERS` and was not recorded. The blob then stays
    /// when its recorded owners are released, for the calls that are not recorded: only the
    /// store budget removes it.
    pub(super) overflowed: bool,
    /// Monotonic order of the last registration or claim, for oldest-first
    /// eviction under disk pressure.
    pub(super) seq: u64,
}

impl Spooled for BlobEntry {
    fn size(&self) -> u64 {
        self.size
    }

    fn seq(&self) -> u64 {
        self.seq
    }

    fn set_seq(&mut self, seq: u64) {
        self.seq = seq;
    }
}
