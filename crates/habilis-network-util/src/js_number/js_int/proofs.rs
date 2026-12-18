//! Kani proofs that every constructor of [`JsInt`] keeps its magnitude at or below the bound, for every `i64`.

use crate::js_number::{JsInt, MAX_SAFE_INTEGER};

/// The magnitude of `value`, which `unsigned_abs` gives for every `i64`, `i64::MIN` included.
fn magnitude(value: i64) -> u64 {
    value.unsigned_abs()
}

/// `new` keeps a value exactly when its magnitude is at or below the bound, and keeps it unchanged.
#[kani::proof]
fn the_values_within_the_bound_are_exactly_the_ones_kept() {
    let value: i64 = kani::any();
    let made = JsInt::new(value);
    assert_eq!(
        made.is_some(),
        magnitude(value) <= MAX_SAFE_INTEGER,
        "the magnitude decides, on both sides of zero"
    );
    if let Some(kept) = made {
        assert_eq!(kept.get(), value, "a kept value is not changed");
    }
    kani::cover!(made.is_none() && value < 0, "a value below the bottom");
    kani::cover!(made.is_none() && value > 0, "a value above the top");
}

/// `saturating` is always within the bound, and unchanged when it already was.
#[kani::proof]
fn saturating_is_within_the_bound() {
    let value: i64 = kani::any();
    let made = JsInt::saturating(value);
    assert!(
        magnitude(made.get()) <= MAX_SAFE_INTEGER,
        "the result is within the bound"
    );
    if magnitude(value) <= MAX_SAFE_INTEGER {
        assert_eq!(made.get(), value, "a value within the bound is unchanged");
    }
    kani::cover!(made == JsInt::MIN, "a value clamped to the bottom");
}
