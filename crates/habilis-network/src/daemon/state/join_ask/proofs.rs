//! Kani proofs of the `Join` fallback value, for every stamp and every peer of a small domain.

use std::time::Duration;

use crate::daemon::state::join_ask::JoinAsk;

/// A symbolic value over small clocks and peers.
fn any_ask() -> JoinAsk<u8, u8> {
    let pick: u8 = kani::any();
    let at: u8 = kani::any();
    let target: u8 = kani::any();
    kani::assume(target < 3);
    match pick % 3 {
        0 => JoinAsk::Never,
        1 => JoinAsk::Asked { at, target: None },
        _ => JoinAsk::Asked {
            at,
            target: Some(target),
        },
    }
}

/// The span between two small instants.
fn elapsed(now: u8, at: u8) -> Duration {
    Duration::from_secs(u64::from(now.saturating_sub(at)))
}

/// A new stamp has no target, an aim needs a stamp, and a refusal by the target clears stamp and target while a
/// refusal by another peer changes nothing: a target never outlives its stamp.
#[kani::proof]
fn a_target_never_outlives_its_stamp_and_only_its_refusal_clears_it() {
    let ask = any_ask();
    let now: u8 = kani::any();
    let peer: u8 = kani::any();
    kani::assume(peer < 3);

    let stamped: JoinAsk<u8, u8> = JoinAsk::stamp(now);
    assert_eq!(
        stamped,
        JoinAsk::Asked {
            at: now,
            target: None
        },
        "a new stamp has no target"
    );
    let never: JoinAsk<u8, u8> = JoinAsk::Never;
    assert_eq!(
        never.aimed(peer),
        JoinAsk::Never,
        "with no stamp there is nothing to aim"
    );
    if let JoinAsk::Asked { at, .. } = ask {
        assert_eq!(
            ask.aimed(peer),
            JoinAsk::Asked {
                at,
                target: Some(peer)
            },
            "an aim keeps the stamp and replaces the target"
        );
    }
    let (after, cleared) = ask.refused_by(peer);
    match ask {
        JoinAsk::Asked {
            target: Some(target),
            ..
        } if target == peer => {
            assert!(
                cleared && after == JoinAsk::Never,
                "the refusal of the target clears the stamp and the target"
            );
        }
        JoinAsk::Asked { .. } | JoinAsk::Never => {
            assert!(
                !cleared && after == ask,
                "a refusal by another peer changes nothing"
            );
        }
    }
    kani::cover!(cleared, "a refused target");
    kani::cover!(
        !cleared
            && matches!(
                ask,
                JoinAsk::Asked {
                    target: Some(_),
                    ..
                }
            ),
        "a refusal by a peer that is not the target"
    );
}

/// The wait never shortens: with no stamp it is over, and with one it is over exactly when the stamp is a window old.
#[kani::proof]
fn the_wait_is_over_exactly_when_the_stamp_is_a_window_old() {
    let ask = any_ask();
    let now: u8 = kani::any();
    let window: u8 = kani::any();

    let waited = ask.waited(now, Duration::from_secs(u64::from(window)), elapsed);

    match ask {
        JoinAsk::Never => assert!(waited, "no stamp, nothing to wait for"),
        JoinAsk::Asked { at, .. } => assert_eq!(
            waited,
            now.saturating_sub(at) >= window,
            "the wait is over exactly when the stamp is a window old"
        ),
    }
    kani::cover!(
        matches!(ask, JoinAsk::Asked { .. }) && waited,
        "a stamp that is old enough"
    );
    kani::cover!(
        matches!(ask, JoinAsk::Asked { .. }) && !waited,
        "a stamp that is too new"
    );
}
