//! Kani proofs of the bound of a sealed body.

use crate::wire;

/// The bound never falls below the plain length and never falls as the plain length grows, so a size check on a
/// sealed write cannot be passed by a longer body. The lengths are below 2^16: the bound divides by 100, and a wider symbolic division did not finish in 4 minutes; the
/// saturating edge of a longer length is the test `the_mesh_key_length_bound_never_falls_below_the_plain_length`.
#[kani::proof]
fn the_sealed_bound_never_falls_below_the_plain_length_and_never_falls_as_it_grows() {
    let short: u16 = kani::any();
    let long: u16 = kani::any();
    kani::assume(short <= long);

    let low = wire::sealed_body_len_bound(usize::from(short));
    let high = wire::sealed_body_len_bound(usize::from(long));

    assert!(
        low >= usize::from(short),
        "the bound is below the plain length"
    );
    assert!(low <= high, "a longer body has a smaller bound");
    kani::cover!(short < long, "two lengths");
}
