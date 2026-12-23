//! Kani proofs of the overlay of a member, for every state and every fault.

use crate::daemon::state::overlay::Overlay;

/// A symbolic overlay.
fn any_overlay() -> Overlay {
    let kind: u8 = kani::any();
    kani::assume(kind < 3);
    match kind {
        0 => Overlay::NeverMeshed,
        1 => Overlay::Meshed,
        _ => Overlay::Degraded,
    }
}

/// A fault suspects only an overlay that was meshed: a member that never meshed stays so, and its relayed
/// inbound traffic never heals it into a mesh it was never in. Only a degraded member is healed, and only by
/// inbound traffic.
#[kani::proof]
fn a_member_that_never_meshed_is_neither_degraded_by_a_fault_nor_healed_by_traffic() {
    let overlay = any_overlay();

    let faulted = overlay.faulted();
    let (after_inbound, healed) = overlay.inbound();

    if overlay == Overlay::NeverMeshed {
        assert_eq!(
            faulted,
            Overlay::NeverMeshed,
            "a fault does not degrade a member that never meshed"
        );
        assert_eq!(
            after_inbound,
            Overlay::NeverMeshed,
            "inbound traffic does not mesh a member that never meshed"
        );
    }
    assert_eq!(
        healed,
        overlay == Overlay::Degraded,
        "inbound traffic heals exactly a degraded overlay"
    );
    assert!(
        !(faulted.is_meshed() && faulted.is_degraded()),
        "an overlay is never meshed and degraded at once"
    );
    kani::cover!(
        overlay == Overlay::Meshed && faulted == Overlay::Degraded,
        "a meshed member is degraded"
    );
    kani::cover!(healed, "a degraded member is healed by traffic");
    kani::cover!(
        overlay == Overlay::NeverMeshed,
        "a member that never meshed"
    );
}

/// A fault and then traffic bring a meshed member back to meshed, with the heal reported once: the second
/// message of a healed member heals nothing.
#[kani::proof]
fn a_degraded_member_is_healed_once_by_the_first_inbound_message() {
    let faulted = Overlay::Meshed.faulted();

    let (first, healed_first) = faulted.inbound();
    let (second, healed_second) = first.inbound();

    assert!(healed_first, "the first message heals the degraded member");
    assert_eq!(
        first,
        Overlay::Meshed,
        "the member is meshed after the heal"
    );
    assert!(!healed_second, "the second message heals nothing");
    assert_eq!(second, Overlay::Meshed, "the member stays meshed");
    kani::cover!(healed_first && !healed_second, "a member healed once");
}
