//! Kani proofs of the plan after a link loss, for every verdict, path and cooldown.

use crate::daemon::state::LinkLossPlan;
use crate::transport::probe::PathKind;

/// A symbolic path: none, the relay, or another kind.
fn any_path() -> Option<PathKind> {
    let pick: u8 = kani::any();
    match pick % 3 {
        0 => None,
        1 => Some(PathKind::Relay),
        _ => Some(PathKind::Udp),
    }
}

/// A pair that is not proven gets neither step, a relay path races and never re-grafts, and any other path re-grafts
/// exactly when the peer is off its cooldown.
#[kani::proof]
fn a_relay_path_races_never_regrafts_and_an_unproven_pair_gets_neither() {
    let direct: bool = kani::any();
    let path = any_path();
    let on_cooldown: bool = kani::any();

    let plan = LinkLossPlan::of(direct, path, on_cooldown);

    if !direct {
        assert_eq!(
            plan,
            LinkLossPlan::Leave,
            "an unproven pair gets neither step"
        );
    }
    if plan == LinkLossPlan::Regraft {
        assert!(
            direct && path != Some(PathKind::Relay) && !on_cooldown,
            "a re-graft needs a proven pair, no relay path and no cooldown"
        );
    }
    if plan == LinkLossPlan::RelayRace {
        assert!(
            direct && path == Some(PathKind::Relay),
            "a race needs a proven pair on the relay"
        );
    }
    if direct && path == Some(PathKind::Relay) {
        assert_eq!(
            plan,
            LinkLossPlan::RelayRace,
            "a relay path races whatever the cooldown"
        );
    }
    kani::cover!(plan == LinkLossPlan::Regraft, "a re-graft");
    kani::cover!(
        plan == LinkLossPlan::RelayRace && on_cooldown,
        "a race on a cooldown"
    );
    kani::cover!(
        direct && !on_cooldown && path.is_none() && plan == LinkLossPlan::Regraft,
        "a pair with no readable path"
    );
    kani::cover!(
        direct && on_cooldown && path != Some(PathKind::Relay) && plan == LinkLossPlan::Leave,
        "a flapping pair"
    );
}
