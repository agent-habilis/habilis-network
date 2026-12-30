//! Kani proofs of the rung ladder and of the segment split.

use std::time::Duration;

use crate::Rung;
use crate::rung::{self, RTT_SWITCHING_MIN};

/// The current path stays exactly when no other path is faster by the switching margin, for every
/// pair of RTTs, `Duration::MAX` included.
#[kani::proof]
fn a_path_stays_unless_the_best_beats_it_by_the_margin() {
    let kept_secs: u64 = kani::any();
    let kept_nanos: u32 = kani::any_where(|nanos: &u32| *nanos < 1_000_000_000);
    let best_secs: u64 = kani::any();
    let best_nanos: u32 = kani::any_where(|nanos: &u32| *nanos < 1_000_000_000);
    let kept = Duration::new(kept_secs, kept_nanos);
    let best = Duration::new(best_secs, best_nanos);

    let stays = rung::stays_at(kept, best);

    // The exact `best + RTT_SWITCHING_MIN` as (seconds, nanoseconds), with the seconds widened so
    // that the sum cannot wrap.
    let margin_nanos = RTT_SWITCHING_MIN.subsec_nanos();
    let raw_nanos = best_nanos + margin_nanos;
    let carry = u128::from(raw_nanos >= 1_000_000_000);
    let limit = (
        u128::from(best_secs) + carry + u128::from(RTT_SWITCHING_MIN.as_secs()),
        raw_nanos % 1_000_000_000,
    );
    assert_eq!(
        stays,
        (u128::from(kept_secs), kept_nanos) < limit,
        "the comparison is the exact one, with no wrap-around at the top of the range"
    );
    kani::cover!(!stays, "a clearly faster path moves the selection");
    kani::cover!(stays && best < kept, "a slightly faster path does not");
}

/// The lowest measured RTT wins, the first of equals, and an item with no RTT is picked only when
/// no item has one.
#[kani::proof]
#[kani::unwind(5)]
fn the_lowest_measured_rtt_wins_and_an_unmeasured_set_falls_back_to_the_first() {
    let rtts: [Option<u8>; 3] = kani::any();
    let items = [(0u8, rtts[0]), (1, rtts[1]), (2, rtts[2])];

    let picked = rung::lowest_measured(items.into_iter().map(|(item, rtt)| {
        (
            item,
            rtt.map(|millis| Duration::from_millis(u64::from(millis))),
        )
    }));

    let picked = picked.expect("a non-empty set always picks one");
    let measured_rtts: Vec<u8> = rtts.iter().flatten().copied().collect();
    let measured: Option<u8> = measured_rtts.iter().min().copied();
    match measured {
        Some(lowest) => {
            assert_eq!(
                rtts[usize::from(picked)],
                Some(lowest),
                "the pick has the lowest RTT"
            );
            let first = rtts.iter().position(|rtt| *rtt == Some(lowest));
            assert_eq!(
                Some(usize::from(picked)),
                first,
                "equal RTTs keep the first path"
            );
        }
        None => assert_eq!(picked, 0, "with no stats the first path is the fallback"),
    }
    kani::cover!(
        measured.is_some() && rtts[0].is_none(),
        "an unmeasured path is skipped"
    );
    kani::cover!(measured.is_none(), "no path has stats");
}

/// With no path to pick from, the pick is empty rather than a panic.
#[kani::proof]
fn an_empty_set_picks_nothing() {
    let none: [(u8, Option<Duration>); 0] = [];

    let picked = rung::lowest_measured(none.into_iter());

    assert!(picked.is_none(), "no path, no pick");
    kani::cover!(picked.is_none(), "the empty set is reached");
}

/// The expected rung is the first of the ladder that is allowed and available, and none exists
/// exactly when no rung is both.
#[kani::proof]
#[kani::unwind(7)]
fn the_expected_rung_is_the_first_allowed_and_available_one() {
    let allowed: [bool; 5] = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    let available: [bool; 5] = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    // The ladder as this proof reads it, so a reordered or incomplete `Rung::LADDER` is caught.
    let slot = |rung: Rung| match rung {
        Rung::Udp => 0,
        Rung::WebRtc => 1,
        Rung::Multihop => 2,
        Rung::Relay => 3,
        Rung::Other => 4,
    };

    let expected = rung::expected_rung(|rung| allowed[slot(rung)], |rung| available[slot(rung)]);

    let first = (0..5).find(|&index| allowed[index] && available[index]);
    assert_eq!(
        expected.map(slot),
        first,
        "the ladder order decides, and only an allowed available rung counts"
    );
    kani::cover!(expected.is_some(), "a rung is found");
    kani::cover!(expected.is_none(), "no rung is found");
}

/// A pinned connection admits the multihop rung only, and an unpinned one admits every rung.
#[kani::proof]
fn a_pinned_connection_admits_only_the_multihop_rung() {
    let rungs = [
        Rung::Udp,
        Rung::WebRtc,
        Rung::Multihop,
        Rung::Relay,
        Rung::Other,
    ];
    let index: usize = kani::any_where(|index: &usize| *index < 5);
    let rung = rungs[index];
    let pinned: bool = kani::any();

    let allowed = crate::pin_allows(pinned, rung);

    if pinned {
        assert_eq!(
            allowed,
            rung == Rung::Multihop,
            "a pinned connection takes multihop alone"
        );
    } else {
        assert!(allowed, "an unpinned connection keeps every rung");
    }
    kani::cover!(pinned && rung == Rung::Multihop, "a pinned multihop path");
    kani::cover!(
        pinned && rung != Rung::Multihop,
        "a pinned path of another rung"
    );
    kani::cover!(!pinned && rung == Rung::Udp, "an unpinned direct path");
}

/// The split never panics, for any segment size. Its parts are never empty unless the buffer is, they
/// concatenate to the contents, every part but the last has the full segment width, and an empty
/// buffer gives one empty keep-alive segment.
#[kani::proof]
#[kani::unwind(10)]
fn the_split_concatenates_to_the_contents_in_full_width_segments() {
    let bytes: [u8; 4] = kani::any();
    let length: usize = kani::any_where(|length: &usize| *length <= 4);
    let contents = &bytes[..length];
    let segment_size: Option<usize> = kani::any();
    let width = match segment_size {
        None => contents.len().max(1),
        Some(0) => 1,
        Some(size) => size,
    };

    let mut count = 0usize;
    let mut rebuilt = 0usize;
    for part in rung::split_segments(contents, segment_size) {
        count += 1;
        assert!(part.len() <= width, "no segment exceeds the segment width");
        if !contents.is_empty() {
            assert!(!part.is_empty(), "a non-empty buffer has no empty segment");
        }
        assert_eq!(
            part,
            &contents[rebuilt..rebuilt + part.len()],
            "the segments follow the contents in order"
        );
        rebuilt += part.len();
        if rebuilt < contents.len() {
            assert_eq!(part.len(), width, "every segment but the last is full");
        }
    }

    assert_eq!(
        rebuilt,
        contents.len(),
        "the segments cover the whole buffer"
    );
    if contents.is_empty() {
        assert_eq!(count, 1, "an empty buffer is one keep-alive segment");
    }
    kani::cover!(
        segment_size == Some(0) && !contents.is_empty(),
        "a zero size is clamped"
    );
    kani::cover!(count > 1, "a buffer splits in several segments");
    kani::cover!(
        count == 1 && !contents.is_empty(),
        "a buffer fits one segment"
    );
}
