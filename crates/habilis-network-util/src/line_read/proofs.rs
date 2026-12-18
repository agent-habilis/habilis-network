//! Kani proofs of the bounded line framing.

use crate::line_read;

/// The buffer never holds more than `max` bytes, and a piece that does not fit leaves it as it was.
#[kani::proof]
#[kani::unwind(6)]
fn an_overflowing_piece_leaves_the_buffer_untouched() {
    let max: usize = kani::any_where(|max: &usize| *max <= 4);
    let held: [u8; 4] = kani::any();
    let held_len: usize = kani::any_where(|length: &usize| *length <= max.min(4));
    let piece: [u8; 4] = kani::any();
    let piece_len: usize = kani::any_where(|length: &usize| *length <= 4);
    let mut buffer = held[..held_len].to_vec();

    let overflowed = line_read::would_overflow(&mut buffer, &piece[..piece_len], max);

    assert_eq!(
        overflowed,
        held_len + piece_len > max,
        "a piece overflows exactly when it does not fit in the room that is left"
    );
    assert!(buffer.len() <= max, "the buffer never passes the cap");
    if overflowed {
        assert_eq!(
            buffer,
            held[..held_len],
            "an overflow leaves the buffer as it was"
        );
    } else {
        assert_eq!(
            buffer.len(),
            held_len + piece_len,
            "a piece that fits is kept whole"
        );
        assert_eq!(
            buffer[..held_len],
            held[..held_len],
            "what was held stays where it was"
        );
        assert_eq!(
            buffer[held_len..],
            piece[..piece_len],
            "the appended bytes are the piece"
        );
    }
    kani::cover!(overflowed, "a piece overflows");
    kani::cover!(!overflowed && piece_len > 0, "a piece fits");
}

/// Two chunks of any split frame the line the same way as the whole: the line is dropped exactly when
/// it is longer than `max`, the newline is consumed with it, and no byte after the newline is.
#[kani::proof]
#[kani::unwind(6)]
fn the_framing_does_not_depend_on_where_the_chunks_split() {
    let max: usize = kani::any_where(|max: &usize| *max <= 3);
    let bytes: [u8; 4] = kani::any();
    let split: usize = kani::any_where(|split: &usize| *split >= 1 && *split <= 3);
    let mut buffer: Vec<u8> = Vec::new();
    let mut overflow = false;

    let first = line_read::absorb(&mut buffer, &mut overflow, &bytes[..split], max);
    let mut consumed = first.consumed;
    let mut ended = first.line_ended;
    if !ended {
        let second = line_read::absorb(&mut buffer, &mut overflow, &bytes[split..], max);
        consumed = split + second.consumed;
        ended = second.line_ended;
    }

    assert!(buffer.len() <= max, "the buffer never passes the cap");
    if ended {
        let newline = bytes.iter().position(|&byte| byte == b'\n');
        let end = newline.expect("a line ended, so a newline is there");
        assert_eq!(
            consumed,
            end + 1,
            "the newline is consumed, and nothing after it"
        );
        assert_eq!(
            overflow,
            end > max,
            "the line is dropped exactly when it is over the cap"
        );
        if !overflow {
            assert_eq!(
                buffer,
                bytes[..end],
                "a kept line is the bytes before the newline"
            );
        }
    }
    if !ended {
        assert_eq!(
            consumed,
            bytes.len(),
            "with no newline every byte is consumed"
        );
        assert_eq!(
            overflow,
            bytes.len() > max,
            "the open line is dropped exactly when it is over the cap so far"
        );
        if !overflow {
            assert_eq!(buffer, bytes, "an open line that fits is kept whole");
        }
    }
    kani::cover!(
        ended && overflow,
        "an oversize line is drained to its newline"
    );
    kani::cover!(ended && !overflow, "a line is framed");
    kani::cover!(!ended, "no newline in the two chunks");
}
