//! The member key file: the seed of the member key and the last run.
//!
//! `<state>.key` holds, in this order and with no tag or version, 32 bytes of seed, 8 bytes that are written as 0 and not
//! read, and, once a run is recorded, 8 bytes (little endian) of the last run. The file is private to the user, and its
//! bytes are the identity of a member across restarts.
//!
//! Each number that a run writes is at most 2^53 - 1, so its last byte is 0: no text file reads as a key file or as
//! a run counter.

use zeroize::Zeroizing;

use crate::util::js_number::JsUint;

/// The bytes of the seed, at the start of the file.
pub(crate) const SEED_LEN: usize = 32;
/// The 8 bytes between the seed and the last run. Releases up to 0.10.2 kept the start time of an owner process here. The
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
    /// The most bytes that a key file holds: the seed, the unused bytes, and the last run.
    pub(crate) const MAX_LEN: usize = RUN_AT + 8;

    /// The bytes of the file. They hold the seed, so they wipe themselves when dropped.
    pub(crate) fn encode(&self) -> Zeroizing<Vec<u8>> {
        let mut bytes = Zeroizing::new(Vec::with_capacity(Self::MAX_LEN));
        bytes.extend_from_slice(self.seed);
        bytes.extend_from_slice(&[0; UNUSED_LEN]);
        if let Some(last_run) = self.last_run {
            bytes.extend_from_slice(&last_run.to_le_bytes());
        }
        bytes
    }

    /// The file that `bytes` hold, or `None` for bytes that no run wrote: a length that [`Self::encode`] does not
    /// give, a number that no run writes, or a seed of zeros, which a write that was not synced can leave.
    pub(crate) fn parse(bytes: &'seed [u8]) -> Option<Self> {
        let seed = bytes.get(..SEED_LEN)?;
        if seed.iter().all(|byte| *byte == 0) {
            return None;
        }
        number_at(bytes, SEED_LEN)?;
        let last_run = match bytes.len() {
            RUN_AT => None,
            Self::MAX_LEN => Some(number_at(bytes, RUN_AT)?),
            _ => return None,
        };
        Some(Self { seed, last_run })
    }
}

/// The run that the bytes of `<state>.run` hold, or `None` for bytes that no run wrote.
pub(crate) fn parse_run(bytes: &[u8]) -> Option<u64> {
    if bytes.len() == 8 {
        number_at(bytes, 0)
    } else {
        None
    }
}

/// The 8 bytes at `at`, as a little-endian number, if a run can write it.
fn number_at(bytes: &[u8], at: usize) -> Option<u64> {
    let end = at.checked_add(8)?;
    let eight = <[u8; 8]>::try_from(bytes.get(at..end)?).ok()?;
    JsUint::new(u64::from_le_bytes(eight)).map(JsUint::get)
}

#[cfg(test)]
mod wire_vectors;
