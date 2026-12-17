//! Kani proofs of the census reader of a frame: the bytes are a peer's, read before any signature.
//!
//! The reader takes its search for a key as a parameter. These proofs pass a plain loop for it, and
//! assume what any finder must do: return the index of the first match. A test checks that the
//! `memchr` search that a node runs returns the same index on a few inputs.

use crate::daemon::state::wire_out_tally;

/// The search for the end of the body finds the first `","pubkey":"` at or after the start of the
/// body, and nothing else: a frame that holds the key twice (the second one in the `ext`, say) has its
/// body end at the first, and a frame that holds it before the body start is not read at that place.
#[kani::proof]
#[kani::unwind(40)]
fn the_end_of_the_body_is_the_first_pubkey_key_after_its_start() {
    let key = b"\",\"pubkey\":\"";
    let lead: u8 = kani::any();
    let gap: u8 = kani::any();
    let tail: u8 = kani::any();
    let mut frame: Vec<u8> = vec![lead];
    frame.extend_from_slice(key);
    frame.push(gap);
    frame.extend_from_slice(key);
    frame.push(tail);
    let start: usize = kani::any_where(|start: &usize| *start <= frame.len());

    let found = wire_out_tally::signature_at(&frame, start, wire_out_tally::find_windows);

    if start <= 1 {
        assert_eq!(
            found,
            Some(1),
            "the first key ends the body, the key of the ext comes after it"
        );
    } else if start <= 2 + key.len() {
        assert_eq!(
            found,
            Some(2 + key.len()),
            "a start past the first key finds the second one"
        );
    } else {
        assert_eq!(found, None, "no key after the last one");
    }
    kani::cover!(found == Some(1), "the first key is reachable");
    kani::cover!(
        found == Some(2 + key.len()),
        "the key of the ext is reachable"
    );
    kani::cover!(found.is_none(), "no key is reachable");
}

/// A shard header counts only right after the signature block: the same bytes in the `ext` that
/// follows do not make an app frame a shard, and the reading does not panic where the block is cut
/// short, whatever the index.
#[kani::proof]
#[kani::unwind(40)]
fn a_shard_header_counts_only_right_after_the_signature() {
    let key = b"\",\"pubkey\":\"";
    let sig_key = b"\",\"sig\":\"";
    let mut with_shard: Vec<u8> = Vec::new();
    with_shard.extend_from_slice(key);
    with_shard.push(b'a');
    with_shard.extend_from_slice(sig_key);
    with_shard.push(b'b');
    with_shard.extend_from_slice(b"\",\"shard\":{");
    let mut in_ext: Vec<u8> = Vec::new();
    in_ext.extend_from_slice(key);
    in_ext.push(b'a');
    in_ext.extend_from_slice(sig_key);
    in_ext.push(b'b');
    in_ext.extend_from_slice(b"\",\"ext\":{\"x\":1,\"shard\":{");
    let cut: usize = kani::any_where(|cut: &usize| *cut <= with_shard.len());

    assert!(
        wire_out_tally::shard_follows(&with_shard, 0),
        "a header right after the signature counts"
    );
    assert!(
        !wire_out_tally::shard_follows(&in_ext, 0),
        "a header in the ext does not"
    );
    let shortened = wire_out_tally::shard_follows(&with_shard[..cut], 0);
    kani::cover!(shortened, "a complete block is reachable");
    kani::cover!(!shortened && cut > 0, "a cut block is reachable");
}

/// A value that the reader takes from a frame is a part of it: it starts inside the frame, holds no
/// quote, and the byte after it is the closing quote. The frame is any bytes, as a peer sends them, and
/// the start is any point of it.
#[kani::proof]
#[kani::unwind(12)]
fn a_value_that_is_read_is_a_part_of_the_frame_that_ends_at_a_quote() {
    let frame: [u8; 6] = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    let from: usize = kani::any_where(|from: &usize| *from <= frame.len());

    let read = wire_out_tally::value_after(&frame, b"k\"", from, wire_out_tally::find_windows);

    if let Some((value, start)) = read {
        assert!(
            start + value.len() < frame.len(),
            "the value and its closing quote are in the frame"
        );
        assert!(!value.contains(&b'"'), "the value has no quote");
        assert_eq!(
            frame[start + value.len()],
            b'"',
            "the closing quote follows the value"
        );
        assert_eq!(
            &frame[start..start + value.len()],
            value,
            "the value is the bytes at its start"
        );
    }
    kani::cover!(read.is_some(), "a value read is reachable");
    kani::cover!(read.is_none(), "no value is reachable");
}
