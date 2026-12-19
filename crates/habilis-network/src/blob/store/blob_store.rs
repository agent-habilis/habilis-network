use super::blob_ledger::{BlobLedger, StoreBudget};
use super::{BlobEntry, ContentMeta, NewSecret, Registered};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::util::consts::{
    MAX_BLOB_BYTES, MAX_BLOB_OWNERS, MAX_BLOB_STORE_BYTES, MAX_BLOB_STORE_ENTRIES,
};

use crate::blob::{BlobDigest, ContentId};

/// What the store holds, at most.
const STORE_BUDGET: StoreBudget = StoreBudget {
    bytes: MAX_BLOB_STORE_BYTES,
    entries: MAX_BLOB_STORE_ENTRIES,
};

/// A blob that fits the byte budget alone is never the one that its own registration evicts.
const _: () = assert!(
    MAX_BLOB_BYTES <= MAX_BLOB_STORE_BYTES,
    "one blob fits the store"
);

/// Unlinks the spool file of a blob that left the store.
fn unlink(entry: &BlobEntry) {
    let _ = fs::remove_file(&entry.path);
}

/// One store per peer (per daemon). Holds the blobs this peer offloaded — its
/// outbound inputs and produced outputs — content-addressed, never replicated.
#[derive(Debug, Clone)]
#[must_use]
pub(crate) struct BlobStore {
    pub(super) spool_dir: PathBuf,
    pub(super) ledger: BlobLedger<HashMap<BlobDigest, BlobEntry>>,
    /// Blobs the budget removed while a ticket still held them: each such ticket dangles.
    pub(crate) held_evicted: u64,
}

impl BlobStore {
    /// Create the store, ensuring its spool directory exists.
    ///
    /// # Errors
    /// The spool directory cannot be created.
    pub(crate) fn try_new(spool_dir: PathBuf) -> Result<Self> {
        fs::create_dir_all(&spool_dir).with_context(|| {
            format!("creating the blob spool dir {} failed", spool_dir.display())
        })?;
        Ok(Self {
            spool_dir,
            ledger: BlobLedger::new(HashMap::new()),
            held_evicted: 0,
        })
    }

    /// Snapshot `src` into the spool under `sha256`, owned by `content_id`.
    /// `ticket_secret` is the public salt the ticket will carry; `compare_secret`
    /// is what the fetch handshake is checked against (equal to `ticket_secret`
    /// when not passworded, its Argon2id stretch otherwise). Returns the salt +
    /// password flag to mint the ticket — the existing entry's when this content
    /// is already spooled (content-addressed dedup — first registration wins,
    /// `content_id` joins its owners), so a fresh ticket still matches the
    /// stored compare secret.
    ///
    /// # Errors
    /// Snapshotting the file into the spool fails.
    pub(crate) fn snapshot(
        &mut self,
        src: &Path,
        meta: ContentMeta,
        secret: &NewSecret,
    ) -> Result<Registered> {
        let ContentMeta {
            sha256,
            size,
            content_id,
        } = meta;
        if let Some(registered) = self.claim(&sha256, &content_id) {
            return Ok(registered);
        }
        let dest = self.spool_dir.join(sha256.to_string());
        super::snapshot_file(src, &dest)?;
        let entry = BlobEntry {
            path: dest,
            size,
            secret: secret.compare_secret.clone(),
            ticket_secret: secret.ticket_secret.clone(),
            password: secret.password,
            owners: HashSet::from([content_id]),
            overflowed: false,
            seq: 0,
        };
        for evicted in self.ledger.register(sha256, entry, STORE_BUDGET) {
            self.held_evicted += 1;
            tracing::warn!(
                target: "habilis_network::blob",
                held_evicted_total = self.held_evicted,
                "held blob evicted: a ticket for it now dangles"
            );
            unlink(&evicted);
        }
        Ok(Registered {
            ticket_secret: secret.ticket_secret.clone(),
            password: secret.password,
        })
    }

    /// The spool file of each blob that the ledger names.
    pub(crate) fn spool_files(&self) -> Vec<PathBuf> {
        self.ledger
            .entries
            .values()
            .map(|entry| entry.path.clone())
            .collect()
    }

    /// The entry for `hash`, if spooled.
    pub(crate) fn get(&self, hash: &BlobDigest) -> Option<&BlobEntry> {
        self.ledger.entries.get(hash)
    }

    /// For an already-spooled blob (a content-addressed dedup hit), add
    /// `content_id` to its owners, make it the newest blob for disk-pressure
    /// eviction, and return its ticket fields; `None` when the blob is not
    /// spooled. Lets the producer skip the ~100ms password stretch
    /// when re-offloading content it already holds.
    ///
    /// An entry records at most `MAX_BLOB_OWNERS` owners. A group past the cap is not recorded and
    /// marks the entry `overflowed`, so the blob stays when the recorded owners are released. The
    /// claim never fails for want of room.
    pub(crate) fn claim(
        &mut self,
        hash: &BlobDigest,
        content_id: &ContentId,
    ) -> Option<Registered> {
        let entry = self.ledger.touch(hash)?;
        if entry.owners.len() < MAX_BLOB_OWNERS {
            entry.owners.insert(content_id.clone());
        } else if !entry.owners.contains(content_id) {
            entry.overflowed = true;
        }
        Some(Registered {
            ticket_secret: entry.ticket_secret.clone(),
            password: entry.password,
        })
    }

    /// Release `content_id`'s hold on every blob (called from the task
    /// idle-timeout sweep), unlinking each spool file no group owns any more, unless the entry is
    /// overflowed: then the store budget removes it.
    pub(crate) fn evict_content(&mut self, content_id: &ContentId) {
        let doomed: Vec<BlobDigest> = self
            .ledger
            .entries
            .iter_mut()
            .filter_map(|(hash, entry)| {
                (entry.owners.remove(content_id) && entry.owners.is_empty() && !entry.overflowed)
                    .then_some(*hash)
            })
            .collect();
        for hash in doomed {
            if let Some(entry) = self.ledger.remove(&hash) {
                unlink(&entry);
            }
        }
    }
}

impl Drop for BlobStore {
    fn drop(&mut self) {
        // Best-effort: on daemon shutdown/leave the whole spool dir goes.
        let _ = fs::remove_dir_all(&self.spool_dir);
    }
}
