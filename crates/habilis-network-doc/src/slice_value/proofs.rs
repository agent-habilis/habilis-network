//! Kani proofs of what a slice holds: what a reader sees, and what a new version keeps.

use habilis_network_chunks::Root;

use crate::chunk_pointer::ChunkPointer;
use crate::slice_value::{Body, SliceValue};

/// A one byte value, `0` for `null`, so the proofs need no JSON.
impl Body for u8 {
    fn is_null(&self) -> bool {
        *self == 0
    }

    fn take_out(&mut self) -> Self {
        std::mem::take(self)
    }
}

/// Two pointers that differ by their root.
fn pointer(which: u8) -> ChunkPointer {
    ChunkPointer::new(Root::from_bytes([which; 32]), 100, 3)
}

/// A pointer to the root `which` for a value of `100 + extra` bytes: the same root can name another size.
fn sized_pointer(which: u8, extra: u64) -> ChunkPointer {
    ChunkPointer::new(Root::from_bytes([which; 32]), 100 + extra, 3)
}

/// A slice value of the kind `kind`, with the pointer `which` and the byte `content` where it has them.
fn slice_value(kind: u8, which: u8, content: u8, last: bool) -> SliceValue<u8> {
    match kind {
        0 => SliceValue::Inline(content),
        1 => SliceValue::Pointer {
            pointer: pointer(which),
            last: last.then_some(content),
        },
        _ => SliceValue::Chunked {
            pointer: pointer(which),
            value: content,
        },
    }
}

/// What a reader of the view sees: the value of an inline slice, the whole value of a chunked one, and
/// of a pointer that is not fetched only the last complete value of the author, or nothing. A reader
/// never sees the pointer itself, and a slice with a pointer and no value before it shows nothing.
#[kani::proof]
fn a_reader_sees_the_value_or_the_last_complete_value_and_never_the_pointer() {
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    let content: u8 = kani::any();
    let last: bool = kani::any();

    let seen = slice_value(kind, 1, content, last).to_value();

    match kind {
        0 | 2 => assert_eq!(
            seen,
            Some(content),
            "the value of the slice is what is seen"
        ),
        _ => assert_eq!(
            seen,
            last.then_some(content),
            "an unfetched pointer shows the last complete value, or nothing"
        ),
    }
    kani::cover!(kind == 1 && !last, "an author seen as nothing is reachable");
    kani::cover!(
        kind == 1 && last,
        "the last complete value kept is reachable"
    );
}

/// The pointers and the whole values of the slices partition what a slice can be: an inline slice has
/// no pointer, an unfetched pointer has a pointer and no value, a chunked slice has both.
#[kani::proof]
fn a_slice_has_a_pointer_and_a_whole_value_by_its_kind() {
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    let content: u8 = kani::any();

    let value = slice_value(kind, 1, content, true);

    assert_eq!(
        value.pointer().is_some(),
        kind != 0,
        "a pointer is there unless the slice is inline"
    );
    assert_eq!(
        value.resolved().is_some(),
        kind != 1,
        "the whole value is there unless the pointer is not fetched"
    );
    assert_eq!(
        value.is_tombstone(),
        kind == 0 && content == 0,
        "only a null inline value is a tombstone"
    );
    kani::cover!(kind == 0 && content == 0, "a tombstone is reachable");
}

/// What a new version that is a pointer keeps of the slice it replaces. The root held whole stays
/// whole, so a sweep keeps its chunks. Another pointer keeps the last complete value of the held slice
/// for readers: across several versions that are not fetched yet, the last complete value stays; a
/// tombstone and an author with no slice before leave nothing to keep. An inline version stands alone.
#[kani::proof]
#[kani::unwind(34)]
fn a_new_pointer_keeps_the_root_held_whole_or_the_last_complete_value() {
    let held_kind: u8 = kani::any_where(|kind: &u8| *kind < 4);
    let held_pointer: u8 = kani::any_where(|which: &u8| *which < 2);
    let new_pointer: u8 = kani::any_where(|which: &u8| *which < 2);
    let content: u8 = kani::any();
    let last: bool = kani::any();
    let mut held = slice_value(held_kind % 3, held_pointer, content, last);
    let incoming = slice_value(1, new_pointer, 0, false);

    let none_held = held_kind == 3;
    let replaced = incoming.replacing(if none_held { None } else { Some(&mut held) });

    let SliceValue::Pointer {
        pointer: kept,
        last: kept_last,
    } = &replaced
    else {
        let SliceValue::Chunked {
            pointer: kept,
            value,
        } = &replaced
        else {
            panic!("a pointer is replaced by a pointer or a chunked value");
        };
        assert_eq!(
            *kept,
            pointer(new_pointer),
            "the chunked value names the new pointer"
        );
        assert!(
            held_kind == 2 && held_pointer == new_pointer,
            "only the root held whole stays whole"
        );
        assert_eq!(*value, content, "the value held whole is kept");
        kani::cover!(true, "the root held whole stays whole");
        return;
    };
    assert_eq!(
        *kept,
        pointer(new_pointer),
        "the slice names the new pointer"
    );
    let expected_last = match held_kind {
        _ if none_held => None,
        0 | 2 => (content != 0).then_some(content),
        _ => (last && content != 0).then_some(content),
    };
    assert_eq!(
        *kept_last, expected_last,
        "readers keep the last complete value, not a null"
    );
    kani::cover!(
        held_kind == 1 && last,
        "the last complete value survives an unfetched version"
    );
    kani::cover!(
        held_kind == 2 && held_pointer != new_pointer && content != 0,
        "a changed root keeps the old value for readers"
    );
    kani::cover!(
        held_kind == 0 && content == 0,
        "a tombstone leaves nothing to keep"
    );
}

/// A new version that is an inline value stands alone: nothing of the slice it replaces stays.
#[kani::proof]
fn an_inline_version_stands_alone() {
    let held_kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    let content: u8 = kani::any();
    let incoming_content: u8 = kani::any();
    let mut held = slice_value(held_kind, 1, content, true);

    let replaced = SliceValue::Inline(incoming_content).replacing(Some(&mut held));

    assert_eq!(
        replaced.to_value(),
        Some(incoming_content),
        "the new value stands alone"
    );
    assert!(
        replaced.pointer().is_none(),
        "the new inline value has no pointer"
    );
    kani::cover!(
        held_kind == 2,
        "an inline version after a chunked one is reachable"
    );
}

/// A value that is fetched takes the place of the pointer it names and of nothing else: a slice that
/// holds that pointer unfetched becomes chunked with the value; another pointer, a pointer fetched
/// already and an inline value are not touched, and the answer says which.
#[kani::proof]
#[kani::unwind(34)]
fn a_fetched_value_replaces_only_the_pointer_it_names() {
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    let held_pointer: u8 = kani::any_where(|which: &u8| *which < 2);
    let named: u8 = kani::any_where(|which: &u8| *which < 2);
    let extra: u64 = kani::any_where(|extra: &u64| *extra < 2);
    let content: u8 = kani::any();
    let value: u8 = kani::any();
    let mut slice = slice_value(kind, held_pointer, content, true);

    let replaced = slice.fetched(sized_pointer(named, extra), value);

    assert_eq!(
        replaced,
        kind == 1 && held_pointer == named && extra == 0,
        "only the unfetched pointer it names, root and size"
    );
    if replaced {
        assert_eq!(
            slice.resolved().copied(),
            Some(value),
            "the whole value is kept"
        );
        assert_eq!(
            slice.pointer().copied(),
            Some(pointer(named)),
            "the pointer stays with it"
        );
    } else {
        let before = slice_value(kind, held_pointer, content, true);
        assert_eq!(
            slice.to_value(),
            before.to_value(),
            "the value does not change"
        );
        assert_eq!(
            slice.pointer().copied(),
            before.pointer().copied(),
            "the pointer does not change"
        );
    }
    kani::cover!(replaced, "a fetched value taking its place is reachable");
    kani::cover!(
        kind == 1 && held_pointer != named,
        "another pointer is reachable"
    );
    kani::cover!(
        kind == 1 && held_pointer == named && extra == 1,
        "the same root with another size is reachable"
    );
}

/// The author that chunked its own value completes the pointer that its slice holds, and only that: an
/// inline slice and a chunked one keep what they hold.
#[kani::proof]
#[kani::unwind(34)]
fn a_completed_slice_keeps_its_pointer_and_only_a_pointer_changes() {
    let kind: u8 = kani::any_where(|kind: &u8| *kind < 3);
    let content: u8 = kani::any();
    let value: u8 = kani::any();
    let mut slice = slice_value(kind, 1, content, true);

    slice.completed(value);

    if kind == 1 {
        assert_eq!(
            slice.resolved().copied(),
            Some(value),
            "the pointer is completed with the value"
        );
        assert_eq!(
            slice.pointer().copied(),
            Some(pointer(1)),
            "the pointer is kept"
        );
    } else {
        assert_eq!(
            slice.resolved().copied(),
            Some(content),
            "an inline or chunked slice keeps its value"
        );
    }
    kani::cover!(kind == 1, "a pointer completed is reachable");
}
