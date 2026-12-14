//! The per-peer blob store: a content-addressed map of **spool-file paths**
//! (never the bytes — serving streams from disk, so memory stays constant
//! regardless of blob size). On offload a file is snapshotted into the spool by
//! hardlink (same filesystem, ≈free) or copy (cross-fs fallback), so the
//! producing agent deleting or overwriting the original can't disturb the served
//! bytes. Spool files are named by hex SHA-256 — traversal-safe and idempotent.

mod blob_entry;
mod blob_store;
mod content_meta;
mod new_secret;
mod registered;

use std::path::Path;
use std::{fs, io};

use anyhow::Context;
use habilis_network_util::private_temp;

#[cfg(test)]
use crate::util::consts::{MAX_BLOB_OWNERS, MAX_BLOB_STORE_BYTES, MAX_BLOB_STORE_ENTRIES};

pub(crate) use blob_entry::BlobEntry;
pub(crate) use blob_store::BlobStore;
pub(crate) use content_meta::ContentMeta;
pub(crate) use new_secret::NewSecret;
pub(crate) use registered::Registered;

/// Hardlink `src` into the spool at `dest`, falling back to a copy when the two
/// are on different filesystems (hardlinks can't cross a mount). Idempotent — a
/// pre-existing `dest` of the source's size (same content, since it's
/// hash-named) is left as is. A `dest` of another size is what a copy cut short
/// leaves, and is replaced.
///
/// `dest`'s own file type is checked with `symlink_metadata` (does not follow), not `metadata`
/// (review round 2, R9): a symlink planted at `dest` (predictable, hash-named) must never be
/// trusted as an existing snapshot by a coincidentally matching target length, and must never be
/// written *through* on the replace path either, so the copy fallback goes through
/// `habilis_network_util::private_temp::create_private_temp` (the same unpredictable-sibling-
/// then-rename helper `StateFile::write` uses) instead of `fs::copy`'s own create-and-truncate
/// open of `dest` — `rename` replaces whatever directory entry sits at `dest`, symlink or not,
/// rather than opening through it.
fn snapshot_file(src: &Path, dest: &Path) -> anyhow::Result<()> {
    if let Ok(existing) = fs::symlink_metadata(dest) {
        let src_metadata =
            fs::metadata(src).with_context(|| format!("reading {} failed", src.display()))?;
        let is_regular_file = existing.file_type().is_file();
        let same_content = is_regular_file && existing.len() == src_metadata.len();
        if same_content {
            return Ok(());
        }
        let _ = fs::remove_file(dest);
    }
    if fs::hard_link(src, dest).is_ok() {
        return Ok(());
    }
    let (temp, mut file) = private_temp::create_private_temp(dest, 8)
        .with_context(|| format!("opening a temp sibling of {} failed", dest.display()))?;
    let copied = fs::File::open(src)
        .and_then(|mut source| io::copy(&mut source, &mut file))
        .and_then(|_bytes| fs::rename(&temp, dest));
    if copied.is_err() {
        let _ = fs::remove_file(&temp);
    }
    copied.with_context(|| format!("snapshotting {} into the blob spool failed", src.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{BlobStore, ContentMeta};
    use crate::blob::{BlobDigest, ContentId, HASH_LEN, SECRET_LEN};
    use crate::protocol::crypto::TicketSecret;
    use rand::RngCore;
    use std::collections::HashSet;
    use std::fs;
    use std::path::{Path, PathBuf};

    use std::env;
    fn temp_dir(tag: &str) -> PathBuf {
        let path = env::temp_dir().join(format!(
            "habilis-network-blob-{tag}-{}",
            rand::rng().next_u64()
        ));
        fs::create_dir_all(&path).expect("temp dir");
        path
    }

    /// Review round 2, R9: `snapshot_file`'s idempotency check used `fs::metadata` (follows a
    /// symlink) to compare `dest`'s length against `src`'s. A symlink planted at `dest`, pointed
    /// at some other file of the same length, read as "already the right content" and was left
    /// in place untouched — the spool would go on serving whatever the symlink pointed at (a
    /// stranger's file, if the spool dir is shared) instead of a real snapshot of `src`, and the
    /// snapshot never happened. A symlink's own `lstat` size (its target path's byte length) is
    /// practically never equal to a real blob's size, so switching to `fs::symlink_metadata`
    /// makes a planted symlink fall through to the replace path like a size-mismatched file does.
    #[test]
    fn a_symlink_at_dest_of_the_same_length_is_replaced_not_trusted() -> anyhow::Result<()> {
        use std::os::unix::fs as unix_fs;

        let _guard = ::habilis_network_test_tracing::init();
        let dir = temp_dir("snapshot-symlink");
        let src = dir.join("src.bin");
        fs::write(&src, b"real content")?;
        let victim = dir.join("victim.bin");
        fs::write(&victim, b"stranger---!")?; // same length as `src`'s content
        let dest = dir.join("dest.bin");
        unix_fs::symlink(&victim, &dest)?;

        super::snapshot_file(&src, &dest)?;

        let dest_is_symlink = fs::symlink_metadata(&dest)?.file_type().is_symlink();
        let dest_contents = fs::read(&dest)?;
        let victim_contents = fs::read(&victim)?;
        fs::remove_dir_all(&dir).ok();

        assert!(
            !dest_is_symlink,
            "a symlink at dest must be replaced by a real snapshot, not trusted as one"
        );
        assert_eq!(
            dest_contents, b"real content",
            "dest must read as src's own content after the snapshot"
        );
        assert_eq!(
            victim_contents, b"stranger---!",
            "the symlink's former target must be untouched"
        );
        Ok(())
    }

    /// Review round 5, J4: `BlobStore::try_new`'s sweep used to accept any base at all ahead of
    /// a `.tmp.<16 hex>` suffix (the blob spool has no 1 fixed final name to check against, 1
    /// entry per content hash) — including a file no program of ours ever created, if another
    /// program's own temp-file scheme happens to share the same `.tmp.<16 hex>` shape.
    #[test]
    fn try_new_leaves_a_stray_file_of_another_program_alone() -> anyhow::Result<()> {
        use std::time::{Duration, SystemTime};

        let dir = temp_dir("stray-other-program");
        let stray = dir.join("other.tmp.0123456789abcdef");
        fs::write(&stray, b"another program's own temp file")?;
        let stray_file = fs::File::open(&stray)?;
        stray_file.set_modified(SystemTime::now() - Duration::from_secs(120))?;

        let _store = BlobStore::try_new(dir.clone())?;

        let stray_contents = fs::read(&stray).unwrap_or_default();
        fs::remove_dir_all(&dir).ok();

        assert_eq!(
            stray_contents, b"another program's own temp file",
            "a file whose base is not a blob digest's own hex shape must survive the spool's \
             own stale-temp-file sweep"
        );
        Ok(())
    }

    /// Review round 6, K4: the sweep's own doc comment claims it removes a stale own-shape temp
    /// file (a crash between `create_private_temp`'s open and its own `rename`), and separately
    /// that it never follows a symlink planted at a name that happens to match. Each half had
    /// its own test, but never both against the blob spool's own `is_blob_digest_hex` shape in 1
    /// place: this proves the sweep removes a stale `<64 hex>.tmp.<16 hex>` file, and leaves a
    /// symlink of that exact shape, and its target, untouched.
    #[test]
    fn try_new_sweeps_a_stale_own_shape_file_but_not_a_same_shape_symlink() -> anyhow::Result<()> {
        use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, utimensat};
        use std::os::unix::fs as unix_fs;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        let dir = temp_dir("sweep-file-vs-symlink");
        let old = SystemTime::now() - Duration::from_secs(120);
        let old_timespec = Timespec {
            tv_sec: old.duration_since(UNIX_EPOCH)?.as_secs().try_into()?,
            tv_nsec: 0,
        };

        let digest_hex = "a".repeat(HASH_LEN * 2);
        let stale_file = dir.join(format!("{digest_hex}.tmp.0123456789abcdef"));
        fs::write(&stale_file, b"a crash leftover of our own")?;
        fs::File::open(&stale_file)?.set_modified(old)?;

        let other_digest_hex = "b".repeat(HASH_LEN * 2);
        let symlink_name = dir.join(format!("{other_digest_hex}.tmp.0123456789abcdef"));
        let target = dir.join("symlink-target.bin");
        fs::write(&target, b"the symlink's real target")?;
        unix_fs::symlink(&target, &symlink_name)?;
        // The symlink's own mtime (not its target's) is backdated too, past the sweep's own
        // staleness floor: this proves the sweep skips it for being a symlink, not merely for
        // looking fresh.
        utimensat(
            CWD,
            &symlink_name,
            &Timestamps {
                last_access: old_timespec,
                last_modification: old_timespec,
            },
            AtFlags::SYMLINK_NOFOLLOW,
        )?;

        let _store = BlobStore::try_new(dir.clone())?;

        let stale_file_gone = !stale_file.exists();
        let symlink_is_still_a_symlink = fs::symlink_metadata(&symlink_name)
            .is_ok_and(|metadata| metadata.file_type().is_symlink());
        let target_contents = fs::read(&target).unwrap_or_default();
        fs::remove_dir_all(&dir).ok();

        assert!(
            stale_file_gone,
            "a stale file of the spool's own <64 hex>.tmp.<16 hex> shape must not survive the \
             sweep"
        );
        assert!(
            symlink_is_still_a_symlink,
            "a symlink of the spool's own temp-file shape must never be followed or replaced \
             by the sweep, however old it looks"
        );
        assert_eq!(
            target_contents, b"the symlink's real target",
            "the symlink's target must be untouched"
        );
        Ok(())
    }

    /// A passwordless capability: the ticket secret is also the compare secret.
    fn plain_secret(secret: [u8; SECRET_LEN]) -> super::NewSecret {
        super::NewSecret {
            ticket_secret: TicketSecret::from(secret),
            compare_secret: TicketSecret::from(secret),
            password: false,
        }
    }

    /// The budget may evict a blob that a ticket still holds, so the eviction must say so: the
    /// ticket dangles from then on.
    #[test]
    fn a_held_blob_evicted_by_the_budget_is_logged() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        habilis_network_test_tracing::expect_warn("habilis_network::blob", "held blob evicted");
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"newest")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let full = super::MAX_BLOB_STORE_ENTRIES;
        for index in 0..full {
            let mut bytes = [0u8; HASH_LEN];
            bytes[..8].copy_from_slice(&(index as u64).to_be_bytes());
            store.map.insert(
                BlobDigest::from(bytes),
                super::BlobEntry {
                    path: store.spool_dir.join(index.to_string()),
                    size: 0,
                    secret: TicketSecret::from([0u8; SECRET_LEN]),
                    ticket_secret: TicketSecret::from([0u8; SECRET_LEN]),
                    password: false,
                    owners: HashSet::from([ContentId::new("held-by-a-ticket")]),
                    overflowed: false,
                    seq: index as u64,
                },
            );
        }
        store.next_seq = full as u64;

        store.snapshot(
            &src,
            ContentMeta {
                sha256: BlobDigest::from([0xffu8; HASH_LEN]),
                size: 6,
                content_id: ContentId::new("newest"),
            },
            &plain_secret([3u8; SECRET_LEN]),
        )?;

        let mut oldest = [0u8; HASH_LEN];
        oldest[..8].copy_from_slice(&0u64.to_be_bytes());
        assert!(
            store.get(&BlobDigest::from(oldest)).is_none(),
            "the budget evicts the oldest blob"
        );
        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    /// An entry that overflowed its owners is kept when the recorded owners are released, because
    /// an owner that it could not record may still hold a ticket. The eviction of such an entry
    /// says so as well: the flag is the reason the entry stayed, so a dangling ticket is as likely
    /// as for an entry with an owner.
    #[test]
    fn an_evicted_blob_that_overflowed_its_owners_is_logged() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        habilis_network_test_tracing::expect_warn("habilis_network::blob", "held blob evicted");
        let src_dir = temp_dir("src-overflowed");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"newest")?;

        let mut store = BlobStore::try_new(temp_dir("spool-overflowed"))?;
        let full = super::MAX_BLOB_STORE_ENTRIES;
        for index in 0..full {
            let mut bytes = [0u8; HASH_LEN];
            bytes[..8].copy_from_slice(&(index as u64).to_be_bytes());
            store.map.insert(
                BlobDigest::from(bytes),
                super::BlobEntry {
                    path: store.spool_dir.join(index.to_string()),
                    size: 0,
                    secret: TicketSecret::from([0u8; SECRET_LEN]),
                    ticket_secret: TicketSecret::from([0u8; SECRET_LEN]),
                    password: false,
                    // The recorded owners were released, and an owner past the cap was never
                    // recorded: the flag is all that is left of it.
                    owners: HashSet::new(),
                    overflowed: true,
                    seq: index as u64,
                },
            );
        }
        store.next_seq = full as u64;

        store.snapshot(
            &src,
            ContentMeta {
                sha256: BlobDigest::from([0xffu8; HASH_LEN]),
                size: 6,
                content_id: ContentId::new("newest"),
            },
            &plain_secret([3u8; SECRET_LEN]),
        )?;

        assert_eq!(
            store.held_evicted, 1,
            "the eviction of an entry that overflowed its owners is counted"
        );
        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    #[test]
    fn snapshot_then_get_streams_from_spool() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, vec![7u8; 4096])?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let hash = BlobDigest::from([1u8; HASH_LEN]);
        let registered = store.snapshot(
            &src,
            ContentMeta {
                sha256: hash,
                size: 4096,
                content_id: ContentId::new("blob-test-content"),
            },
            &plain_secret([9u8; SECRET_LEN]),
        )?;
        assert_eq!(
            registered.ticket_secret.as_bytes(),
            &[9u8; SECRET_LEN],
            "the snapshot keeps the ticket secret"
        );
        assert!(
            !registered.password,
            "the snapshot is not password protected"
        );

        let entry = store.get(&hash).expect("entry present");
        assert_eq!(entry.size, 4096, "the spool entry has the snapshot size");
        assert_eq!(
            fs::read(&entry.path)?,
            vec![7u8; 4096],
            "the spool file holds the snapshot bytes"
        );

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    #[test]
    fn dedup_keeps_the_first_secret() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"same content")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let hash = BlobDigest::from([2u8; HASH_LEN]);
        let first = store.snapshot(
            &src,
            ContentMeta {
                sha256: hash,
                size: 12,
                content_id: ContentId::new("blob-test-content"),
            },
            &plain_secret([1u8; SECRET_LEN]),
        )?;
        let second = store.snapshot(
            &src,
            ContentMeta {
                sha256: hash,
                size: 12,
                content_id: ContentId::new("blob-test-content"),
            },
            &plain_secret([2u8; SECRET_LEN]),
        )?;
        assert_eq!(
            first.ticket_secret.as_bytes(),
            &[1u8; SECRET_LEN],
            "dedup keeps the first ticket secret"
        );
        assert_eq!(
            second.ticket_secret.as_bytes(),
            first.ticket_secret.as_bytes(),
            "dedup must return the first registration's secret"
        );

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    #[test]
    fn snapshot_replaces_a_partial_dest() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = temp_dir("partial");
        let src = dir.join("src");
        let dest = dir.join("dest");
        fs::write(&src, b"whole content")?;
        // What a copy cut short by a full disk leaves behind.
        fs::write(&dest, b"whole")?;
        super::snapshot_file(&src, &dest).expect("snapshot");
        let got = fs::read(&dest)?;
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            got, b"whole content",
            "a partial destination is replaced by the whole content"
        );
        Ok(())
    }

    fn snapshot_as(
        store: &mut BlobStore,
        src: &Path,
        hash: BlobDigest,
        group: &ContentId,
    ) -> anyhow::Result<()> {
        store.snapshot(
            src,
            ContentMeta {
                sha256: hash,
                size: fs::metadata(src)?.len(),
                content_id: group.clone(),
            },
            &plain_secret([0u8; SECRET_LEN]),
        )?;
        Ok(())
    }

    /// Two offloads of the same bytes that both miss the producer's dedup
    /// check land in `snapshot` together; the second must still own the blob.
    #[test]
    fn a_snapshot_race_adds_the_second_group() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"shared")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let hash = BlobDigest::from([4u8; HASH_LEN]);
        let group_a = ContentId::new("blob-test-group-a");
        let group_b = ContentId::new("blob-test-group-b");
        snapshot_as(&mut store, &src, hash, &group_a)?;
        snapshot_as(&mut store, &src, hash, &group_b)?;
        let path = store
            .get(&hash)
            .expect("the snapshot above registered this hash")
            .path
            .clone();

        store.evict_content(&group_a);
        assert!(store.get(&hash).is_some(), "group B still owns the blob");
        assert!(path.exists(), "the spool file exists after a snapshot race");

        store.evict_content(&group_b);
        assert!(
            store.get(&hash).is_none(),
            "the racing group is not yet in the store"
        );
        assert!(
            !path.exists(),
            "the last owner's evict unlinks the spool file"
        );

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    #[test]
    fn the_same_group_twice_is_one_owner() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"twice")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let hash = BlobDigest::from([5u8; HASH_LEN]);
        let group = ContentId::new("blob-test-group");
        snapshot_as(&mut store, &src, hash, &group)?;
        snapshot_as(&mut store, &src, hash, &group)?;
        assert!(
            store.claim(&hash, &group).is_some(),
            "the same group claimed twice is one owner"
        );
        assert_eq!(store.total_bytes, 5, "a dedup hit adds no bytes");
        let path = store
            .get(&hash)
            .expect("the snapshot above registered this hash")
            .path
            .clone();

        store.evict_content(&group);
        assert!(
            store.get(&hash).is_none(),
            "the store drops the blob for the claimed group"
        );
        assert!(!path.exists(), "the spool file is removed with the blob");

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    /// A blob a new group claimed a moment ago is the newest, whatever its
    /// first registration said: under disk pressure the next-oldest goes.
    #[test]
    fn a_claim_makes_the_blob_the_newest_under_disk_pressure() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        habilis_network_test_tracing::expect_warn("habilis_network::blob", "held blob evicted");
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"x")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let (oldest, next_oldest, filler) = (
            BlobDigest::from([6u8; HASH_LEN]),
            BlobDigest::from([7u8; HASH_LEN]),
            BlobDigest::from([8u8; HASH_LEN]),
        );
        let group_a = ContentId::new("blob-test-group-a");
        let group_b = ContentId::new("blob-test-group-b");
        // `size` is the accounted size, so a one-byte file stands in for a
        // blob of any weight.
        for (hash, size) in [(oldest, 1), (next_oldest, 1)] {
            let meta = ContentMeta {
                sha256: hash,
                size,
                content_id: group_a.clone(),
            };
            store.snapshot(&src, meta, &plain_secret([0u8; SECRET_LEN]))?;
        }
        assert!(
            store.claim(&oldest, &group_b).is_some(),
            "a claim makes the blob the newest under disk pressure"
        );

        // One byte over the budget: exactly one blob has to go.
        let meta = ContentMeta {
            sha256: filler,
            size: super::MAX_BLOB_STORE_BYTES - 1,
            content_id: group_a,
        };
        store.snapshot(&src, meta, &plain_secret([0u8; SECRET_LEN]))?;

        assert!(store.get(&oldest).is_some(), "the claimed blob stays");
        assert!(store.get(&next_oldest).is_none(), "the next oldest goes");

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    /// Blobs of a few bytes never meet the byte budget, so the entry budget
    /// holds the map.
    #[test]
    fn ten_times_the_entry_cap_of_tiny_blobs_leaves_the_cap_and_drops_the_oldest()
    -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        habilis_network_test_tracing::expect_warn("habilis_network::blob", "held blob evicted");
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"x")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let group = ContentId::new("blob-test-group");
        let digest = |index: usize| {
            let mut bytes = [0u8; HASH_LEN];
            bytes[..8].copy_from_slice(&(index as u64).to_be_bytes());
            BlobDigest::from(bytes)
        };
        let total = 10 * super::MAX_BLOB_STORE_ENTRIES;
        for index in 0..total {
            let meta = ContentMeta {
                sha256: digest(index),
                size: 1,
                content_id: group.clone(),
            };
            store.snapshot(&src, meta, &plain_secret([0u8; SECRET_LEN]))?;
        }

        assert_eq!(
            store.map.len(),
            super::MAX_BLOB_STORE_ENTRIES,
            "the store holds the entry cap and no more"
        );
        assert!(store.get(&digest(0)).is_none(), "the oldest blob is gone");
        assert!(
            store.get(&digest(total - 1)).is_some(),
            "the newest blob stays"
        );
        let spooled = fs::read_dir(&store.spool_dir)?.count();
        assert_eq!(
            spooled,
            super::MAX_BLOB_STORE_ENTRIES,
            "an evicted blob loses its spool file"
        );

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    /// One file attached to many calls shares one entry. The owner set stops at the cap, a claim
    /// past it still succeeds, and the blob stays for the calls that are not recorded: the 64
    /// recorded owners go, and the blob must stay for the other 36.
    #[test]
    fn claims_past_the_owner_cap_are_not_recorded() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"x")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let hash = BlobDigest::from([5u8; HASH_LEN]);
        let group = |index: usize| ContentId::new(&format!("blob-test-group-{index}"));
        let mut refusals = 0;
        for index in 0..100 {
            let meta = ContentMeta {
                sha256: hash,
                size: 1,
                content_id: group(index),
            };
            if store
                .snapshot(&src, meta, &plain_secret([0u8; SECRET_LEN]))
                .is_err()
            {
                refusals += 1;
            }
        }
        assert_eq!(refusals, 0, "a call past the owner cap is not refused");
        let owners = store.get(&hash).expect("the blob stays").owners.len();
        assert_eq!(
            owners,
            super::MAX_BLOB_OWNERS,
            "the entry records the owner cap and no more"
        );

        for index in 0..super::MAX_BLOB_OWNERS {
            store.evict_content(&group(index));
        }

        let entry = store
            .get(&hash)
            .expect("the 36 owners that are not recorded still need the blob");
        assert!(
            entry.path.exists(),
            "the spool file stays for the calls past the cap"
        );

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    /// The overflowed blob that lost its recorded owners is not kept for ever: the entry budget
    /// removes it, oldest first, like any other blob.
    #[test]
    fn an_overflowed_blob_without_recorded_owners_goes_with_the_entry_budget() -> anyhow::Result<()>
    {
        let _guard = ::habilis_network_test_tracing::init();
        habilis_network_test_tracing::expect_warn("habilis_network::blob", "held blob evicted");
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"x")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let hash = BlobDigest::from([5u8; HASH_LEN]);
        let group = |name: &str, index: usize| ContentId::new(&format!("{name}-{index}"));
        for index in 0..=super::MAX_BLOB_OWNERS {
            let meta = ContentMeta {
                sha256: hash,
                size: 1,
                content_id: group("owner", index),
            };
            store.snapshot(&src, meta, &plain_secret([0u8; SECRET_LEN]))?;
        }
        for index in 0..super::MAX_BLOB_OWNERS {
            store.evict_content(&group("owner", index));
        }
        assert!(
            store.get(&hash).is_some(),
            "the blob stays while the budget has room"
        );

        for index in 0..2 * super::MAX_BLOB_STORE_ENTRIES {
            let mut bytes = [0u8; HASH_LEN];
            bytes[..8].copy_from_slice(&(index as u64 + 1).to_be_bytes());
            let meta = ContentMeta {
                sha256: BlobDigest::from(bytes),
                size: 1,
                content_id: group("filler", index),
            };
            store.snapshot(&src, meta, &plain_secret([0u8; SECRET_LEN]))?;
        }

        assert!(
            store.get(&hash).is_none(),
            "2 times the entry cap later, the oldest blob is gone"
        );
        assert_eq!(
            store.map.len(),
            super::MAX_BLOB_STORE_ENTRIES,
            "the store holds the entry cap"
        );

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }

    #[test]
    fn evict_task_unlinks_the_spool_file() -> anyhow::Result<()> {
        let _guard = ::habilis_network_test_tracing::init();
        let src_dir = temp_dir("src");
        let src = src_dir.join("payload.bin");
        fs::write(&src, b"bye")?;

        let mut store = BlobStore::try_new(temp_dir("spool"))?;
        let hash = BlobDigest::from([3u8; HASH_LEN]);
        let task = ContentId::new("blob-test-content");
        store.snapshot(
            &src,
            ContentMeta {
                sha256: hash,
                size: 3,
                content_id: task.clone(),
            },
            &plain_secret([0u8; SECRET_LEN]),
        )?;
        let path = store
            .get(&hash)
            .expect("the snapshot above registered this hash")
            .path
            .clone();
        assert!(
            path.exists(),
            "the spool file exists before the evict task runs"
        );

        store.evict_content(&task);
        assert!(
            store.get(&hash).is_none(),
            "the evict task removes the blob from the store"
        );
        assert!(!path.exists(), "spool file must be unlinked on evict");

        fs::remove_dir_all(&src_dir).ok();
        Ok(())
    }
}
