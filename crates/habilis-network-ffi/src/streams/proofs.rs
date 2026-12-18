//! Kani proofs of how a read steps through the kept bytes and the end of a stream.

use crate::streams::{self, ReadState, Step};

/// Kept bytes are handed over first, whether or not the stream is closed; with none kept, a closed
/// stream is the end and an open one is fetched from; the three steps are all reachable.
#[kani::proof]
fn kept_bytes_come_first_and_the_end_needs_a_closed_stream_with_nothing_kept() {
    let kept: usize = kani::any();
    let ended: bool = kani::any();

    let state = ReadState::of(kept, ended);
    let step = streams::next_step(state);

    assert_eq!(
        step == Step::Drain,
        kept > 0,
        "kept bytes are drained, and only kept bytes"
    );
    assert_eq!(
        step == Step::End,
        kept == 0 && ended,
        "the end is a closed stream with nothing kept"
    );
    assert_eq!(
        step == Step::Fetch,
        kept == 0 && !ended,
        "an open stream with nothing kept is fetched from"
    );
    kani::cover!(
        step == Step::Drain && ended,
        "kept bytes after the close are still handed over"
    );
    kani::cover!(step == Step::End, "the end");
    kani::cover!(step == Step::Fetch, "a fetch");
}
