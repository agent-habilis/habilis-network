//! Kani proofs of which pointers a fetch round takes, on two names with symbolic sizes and flags.

use crate::chunk_fetch::fetches;

/// A round takes at most as many names as it has room for, none that is blocked, and bytes within the room, in the order of the
/// waiting; and a name that fits the bytes left and has room is never passed over for a name that is larger (no head of line):
/// a name that is not taken and not blocked did not fit the bytes left at its turn, or the room was full.
#[kani::proof]
#[kani::unwind(4)]
fn a_round_takes_what_fits_in_order_and_one_large_value_does_not_block_the_rest() {
    let sizes: [u64; 2] = [kani::any(), kani::any()];
    let blocked: [bool; 2] = [kani::any(), kani::any()];
    let room: usize = kani::any();
    let byte_room: u64 = kani::any();
    kani::assume(room <= 2 && byte_room <= 6);
    for size in sizes {
        kani::assume(size <= 6);
    }

    let due = fetches::select_due(
        [0_usize, 1],
        room,
        byte_room,
        |name| blocked[*name],
        |name| sizes[*name],
    );

    assert!(
        due.len() <= room,
        "a round takes no more names than it has room for"
    );
    let mut bytes = 0;
    let mut previous: Option<usize> = None;
    let mut taken_flags = [false; 2];
    for name in &due {
        taken_flags[*name] = true;
        assert!(!blocked[*name], "a blocked name is never taken");
        assert!(
            previous.is_none_or(|before| before < *name),
            "the names come in the order of the waiting, each once"
        );
        previous = Some(*name);
        bytes += sizes[*name];
    }
    assert!(
        bytes <= byte_room,
        "the bytes of the names taken fit the room in bytes"
    );
    let mut taken_before = 0;
    let mut bytes_before = 0;
    for name in 0..2_usize {
        let taken = taken_flags[name];
        if !taken && !blocked[name] {
            assert!(
                taken_before >= room || sizes[name] > byte_room - bytes_before,
                "a name that is not blocked and not taken found the room full or did not fit the bytes left"
            );
        }
        if taken {
            taken_before += 1;
            bytes_before += sizes[name];
        }
    }
    kani::cover!(
        due.len() == 1 && due[0] == 1 && sizes[0] > byte_room,
        "a large first name that does not stop the rest"
    );
    kani::cover!(
        due.len() == room && room == 1,
        "a round that fills its room"
    );
    kani::cover!(due.is_empty(), "a round that takes nothing");
}
