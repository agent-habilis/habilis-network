//! How a body that is over one wire frame is cut into shards.
//!
//! The functions are pure. The sender counts in JSON-escaped bytes, because the body travels
//! inside a JSON string, and the [`ReassemblyStore`](super::ReassemblyStore) joins the chunks
//! again byte for byte. The split adds no field to a frame and changes no byte on the wire.

use habilis_network_util::consts::MAX_SHARD_TOTAL;

use super::shard_cut::ShardCut;
use crate::messages::{Shard, ShardGroup};

/// Headroom subtracted from a shard's body budget so the first shard's measured
/// envelope still covers later shards, whose `seq` may have grown a digit or two.
const PART_BUDGET_MARGIN: usize = 16;

/// The JSON-escaped byte length of one char inside a `"…"` string.
///
/// `serde_json` keeps non-ASCII as UTF-8; only the quote, the backslash, and `\n`/`\t`/`\r` expand.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::reassembly::escaped_char_len;
///
/// assert_eq!(escaped_char_len('a'), 1);
/// assert_eq!(escaped_char_len('"'), 2);
/// assert_eq!(escaped_char_len('世'), 3);
/// ```
#[must_use]
pub fn escaped_char_len(ch: char) -> usize {
    match ch {
        '"' | '\\' | '\n' | '\t' | '\r' => 2,
        ch if (ch as u32) < 0x20 => 6, // other controls → \u00XX (rejected by MessageBody)
        ch => ch.len_utf8(),
    }
}

/// The escaped-body budget of one shard: `wire_cap` minus the serialized length of an empty-body
/// shard, minus a margin. Measure that envelope on the shard that [`probe_shard`] returns.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::reassembly::shard_body_budget;
///
/// assert_eq!(shard_body_budget(3840, 400), 3840 - 400 - 16);
/// // An envelope over the cap leaves no room, and does not wrap.
/// assert_eq!(shard_body_budget(100, 400), 0);
/// ```
#[must_use]
pub fn shard_body_budget(wire_cap: usize, empty_envelope_len: usize) -> usize {
    wire_cap.saturating_sub(empty_envelope_len + PART_BUDGET_MARGIN)
}

/// The shard whose envelope is the largest of a group: its index and total have the most digits.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::ShardGroup;
/// use habilis_network_protocol::reassembly::probe_shard;
///
/// let group = ShardGroup::parse_uuid("550e8400-e29b-41d4-a716-446655440000").expect("a uuid");
/// let probe = probe_shard(&group);
/// assert_eq!(probe.total, 65_536);
/// assert_eq!(probe.index, 65_535);
/// ```
#[must_use]
pub fn probe_shard(group: &ShardGroup) -> Shard {
    Shard::new(group.clone(), MAX_SHARD_TOTAL).index(MAX_SHARD_TOTAL - 1)
}

const ONES: u64 = u64::from_ne_bytes([1; 8]);

/// 0x80 in each byte of `word` that is zero, and 0 in each other byte.
fn zero_bytes(word: u64) -> u64 {
    const LOW_BITS: u64 = ONES * 0x7f;
    !(((word & LOW_BITS) + LOW_BITS) | word | LOW_BITS)
}

/// The sum of [`escaped_char_len`] over the 8 bytes of a word of UTF-8: each byte counts 1, a byte
/// that has a 2-byte escape counts 1 more, and another control counts 5 more.
fn escaped_word_len(word: u64) -> usize {
    let holds = |byte: u8| zero_bytes(word ^ (ONES * u64::from(byte)));
    let short_controls = holds(b'\n') | holds(b'\t') | holds(b'\r');
    let two = short_controls | holds(b'"') | holds(b'\\');
    // A byte below 0x20 has none of its 3 high bits.
    let six = zero_bytes(word & (ONES * 0xe0)) & !short_controls;
    8 + two.count_ones() as usize + 5 * six.count_ones() as usize
}

/// The byte length of the first chunk of `body` whose JSON-escaped length fits `budget`: 0 when
/// not one char fits.
///
/// It takes 8 bytes at a time while they fit, and then 1 char at a time: a body can be tens of
/// megabytes, and the wasm32 build has no SIMD.
fn chunk_len(body: &str, budget: usize) -> usize {
    let (words, _): (&[[u8; 8]], &[u8]) = body.as_bytes().as_chunks();
    let mut used = 0;
    let mut end = 0;
    for word in words {
        let cost = escaped_word_len(u64::from_ne_bytes(*word));
        if used + cost > budget {
            break;
        }
        used += cost;
        end += word.len();
    }
    // The words can end inside a char. Each byte of its first part counted 1.
    while !body.is_char_boundary(end) {
        end -= 1;
        used -= 1;
    }
    for ch in body[end..].chars() {
        let cost = escaped_char_len(ch);
        if used + cost > budget {
            break;
        }
        used += cost;
        end += ch.len_utf8();
    }
    end
}

/// Cut `body`, in 1 walk, into the fewest UTF-8-safe chunks whose JSON-escaped length each fits `budget`.
///
/// `None` if it would need more than [`MAX_SHARD_TOTAL`] shards (the caller refuses the send), or
/// if `budget` is zero.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::reassembly::split_body;
///
/// let body = "héllo wörld";
/// let cut = split_body(body, 6).expect("a small body fits the shard cap");
/// assert_eq!(cut.chunks(body).collect::<String>(), body);
/// assert!(split_body("a", 0).is_none());
/// ```
#[must_use]
pub fn split_body(body: &str, budget: usize) -> Option<ShardCut> {
    if budget == 0 {
        return None;
    }
    let mut ends = Vec::new();
    let mut end = 0;
    while end < body.len() {
        let len = chunk_len(&body[end..], budget);
        if len == 0 {
            return None; // a single char exceeds the budget — never, for a sane budget
        }
        end += len;
        ends.push(end);
        if ends.len() > MAX_SHARD_TOTAL as usize {
            return None;
        }
    }
    Some(ShardCut::new(ends))
}
