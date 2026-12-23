//! The member key file: the seed of the member key and the last run.
//!
//! `<state>.key` holds, in this order and with no tag or version, 32 bytes of seed, 8 bytes that are written as 0 and not
//! read, and, once a run is recorded, 8 bytes (little endian) of the last run. The file is private to the user, and its
//! bytes are the identity of a member across restarts.

use zeroize::Zeroizing;

/// The bytes of the seed, at the start of the file.
pub(crate) const SEED_LEN: usize = 32;
/// The 8 bytes between the seed and the last run. Releases up to 0.9.5 kept the start time of an owner process here. The
/// update of an agent reads their files: the gap stays so that such a file gives the same member and the same last run.
const UNUSED_LEN: usize = 8;
/// Where the last run is.
pub(crate) const RUN_AT: usize = SEED_LEN + UNUSED_LEN;

/// What a member key file holds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct KeyFile<'seed> {
    /// The seed of the member key.
    pub(crate) seed: &'seed [u8],
    /// The last run that the file records, if one is.
    pub(crate) last_run: Option<u64>,
}

impl<'seed> KeyFile<'seed> {
    /// The bytes of the file. They hold the seed, so they wipe themselves when dropped.
    pub(crate) fn encode(&self) -> Zeroizing<Vec<u8>> {
        let mut bytes = Zeroizing::new(Vec::with_capacity(RUN_AT + 8));
        bytes.extend_from_slice(self.seed);
        bytes.extend_from_slice(&[0; UNUSED_LEN]);
        if let Some(last_run) = self.last_run {
            bytes.extend_from_slice(&last_run.to_le_bytes());
        }
        bytes
    }

    /// The file that `bytes` hold, or `None` for bytes that are too short for a seed. Bytes past the run are not read.
    pub(crate) fn parse(bytes: &'seed [u8]) -> Option<Self> {
        let seed = bytes.get(..SEED_LEN)?;
        Some(Self {
            seed,
            last_run: u64_at(bytes, RUN_AT),
        })
    }
}

/// The 8 bytes at `at`, as a little-endian number, if the bytes reach that far.
fn u64_at(bytes: &[u8], at: usize) -> Option<u64> {
    let end = at.checked_add(8)?;
    let eight = <[u8; 8]>::try_from(bytes.get(at..end)?).ok()?;
    Some(u64::from_le_bytes(eight))
}

#[cfg(test)]
mod wire_vectors;
