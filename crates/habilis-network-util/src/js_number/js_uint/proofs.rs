//! Kani proofs that every constructor of [`JsUint`] stays at or below the bound, for every `u64`.

use crate::js_number::{JsUint, MAX_SAFE_INTEGER};

/// `new` keeps a value exactly when it is at or below the bound, and keeps it unchanged.
#[kani::proof]
fn the_values_at_or_below_the_bound_are_exactly_the_ones_kept() {
    let value: u64 = kani::any();
    let made = JsUint::new(value);
    assert_eq!(
        made.is_some(),
        value <= MAX_SAFE_INTEGER,
        "the bound decides, and nothing else"
    );
    if let Some(kept) = made {
        assert_eq!(kept.get(), value, "a kept value is not changed");
    }
    kani::cover!(made.is_some(), "a value at or below the bound");
    kani::cover!(made.is_none(), "a value above the bound");
}

/// `saturating` is the smaller of the value and the bound.
#[kani::proof]
fn saturating_is_the_value_or_the_bound() {
    let value: u64 = kani::any();
    let made = JsUint::saturating(value);
    assert_eq!(
        made.get(),
        value.min(MAX_SAFE_INTEGER),
        "a counter stops at the bound and is unchanged below it"
    );
    kani::cover!(value > MAX_SAFE_INTEGER, "a value that saturates");
}

/// `masked` keeps the low 53 bits, so it is at or below the bound.
#[kani::proof]
fn masked_keeps_the_low_bits_under_the_bound() {
    let value: u64 = kani::any();
    let made = JsUint::masked(value);
    assert!(
        made.get() <= MAX_SAFE_INTEGER,
        "a mask of 53 bits cannot pass the bound"
    );
    assert_eq!(
        made.get(),
        value & MAX_SAFE_INTEGER,
        "the low bits and only them"
    );
    kani::cover!(made.get() != value, "a hash whose high bits are dropped");
}

/// `checked_add` gives the sum exactly when it is at or below the bound.
#[kani::proof]
fn checked_add_stops_at_the_bound() {
    let start: u64 = kani::any_where(|start: &u64| *start <= MAX_SAFE_INTEGER);
    let addend: u64 = kani::any();
    let Some(base) = JsUint::new(start) else {
        return;
    };
    let sum = base.checked_add(addend);
    let fits = start
        .checked_add(addend)
        .is_some_and(|total| total <= MAX_SAFE_INTEGER);
    assert_eq!(sum.is_some(), fits, "the sum is kept exactly when it fits");
    if let Some(kept) = sum {
        assert_eq!(kept.get(), start + addend, "a kept sum is the sum");
    }
    kani::cover!(sum.is_none(), "a sum past the bound");
}
