//! Kani proofs of the census reader of a frame: the bytes are a peer's, read before any signature.
//!
//! The reader takes its search for a key as a parameter. These proofs pass a plain loop for it, and
//! assume what any finder must do: return the index of the first match. A test checks that the
//! `memchr` search that a node runs returns the same index on a few inputs.

use crate::daemon::state::wire_out_tally;

/// The end of the body is its first unescaped quote, for any bytes of a peer, and the signature block
/// counts only where `","pubkey":"` starts exactly there: with no backslash it is the first quote, an escaped
/// byte never ends the body, and the key of the `ext` further on is never read.
#[kani::proof]
#[kani::unwind(16)]
fn the_end_of_the_body_is_its_first_unescaped_quote_and_the_block_starts_there() {
    let frame: [u8; 14] = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    let start: usize = kani::any_where(|start: &usize| *start <= frame.len());

    let end = wire_out_tally::body_end(&frame, start);
    let signed = wire_out_tally::signature_at(&frame, start);

    if let Some(end) = end {
        assert!(start <= end, "the end is not before the start");
        assert_eq!(frame[end], b'"', "the end is a quote");
    }
    if !frame[start..].contains(&b'\\') {
        assert_eq!(
            end,
            frame[start..]
                .iter()
                .position(|&byte| byte == b'"')
                .map(|at| start + at),
            "with no escape the first quote ends the body"
        );
    }
    if start < frame.len() && frame[start] == b'\\' {
        assert_ne!(
            end,
            Some(start + 1),
            "the byte after a backslash is escaped"
        );
    }
    if let Some(at) = signed {
        assert_eq!(end, Some(at), "the block starts where the body ends");
    }
    kani::cover!(signed.is_some(), "a signature block is reachable");
    kani::cover!(end.is_some(), "an end is reachable");
    kani::cover!(
        end.is_some() && signed.is_none(),
        "a body that ends with no block is reachable"
    );
    kani::cover!(
        start < frame.len() && frame[start] == b'\\' && end.is_some(),
        "an escape before the end is reachable"
    );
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
