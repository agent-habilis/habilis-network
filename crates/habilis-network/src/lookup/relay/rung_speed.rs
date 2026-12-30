use std::time::Duration;

/// How much less time a probe must take on another rung than on the current one, at least. A probe
/// is some round trips and some local work, so a smaller gain can be noise.
const MIN_GAIN: Duration = Duration::from_millis(50);

/// What the speed probe of one rung read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RungSpeed<Rung> {
    /// The rung.
    pub(super) rung: Rung,
    /// Whether the relay is behind an HTTP tunnel, so that it tells no member its public address.
    pub(super) tunnel: bool,
    /// How long the relay took to accept a relay connection, or `None` when it did not. A full
    /// relay refuses the connection, so it has no time.
    pub(super) took: Option<Duration>,
}

/// The rungs of a list in the order that one member prefers them for its own home, `home` being
/// its current one. `speeds` is in the order of the list.
///
/// - A rung that answered comes before one that did not.
/// - A direct rung comes before a tunnel rung.
/// - Then the fastest comes first.
/// - The current home stays first when it is of the same kind (direct or tunnel) as the fastest
///   rung and that rung is not clearly faster: by a third, as iroh asks, and by [`MIN_GAIN`].
/// - A tunnel home gives way to a direct rung that answered, whatever their times are.
///
/// The rungs that did not answer keep the order of the list. If none answered, the order is the
/// list.
pub(super) fn by_speed<Rung: Clone + PartialEq>(
    speeds: &[RungSpeed<Rung>],
    home: &Rung,
) -> Vec<Rung> {
    let mut order: Vec<&RungSpeed<Rung>> = speeds.iter().collect();
    // The sort is stable, so equal rungs keep the order of the list.
    order.sort_by_key(|speed| {
        let silent = speed.took.is_none();
        (silent, !silent && speed.tunnel, speed.took)
    });
    let home = speeds.iter().find(|speed| speed.rung == *home);
    if let (Some(home), Some(best)) = (home, order.first().copied())
        && home.tunnel == best.tunnel
        && let (Some(now), Some(then)) = (home.took, best.took)
        && !clearly_faster(then, now)
    {
        order.retain(|speed| speed.rung != home.rung);
        order.insert(0, home);
    }
    order.into_iter().map(|speed| speed.rung.clone()).collect()
}

/// The rung that a member on `home` moves to after a measurement, or `None` to stay.
///
/// `alive` says that the liveness reads of the home have not failed. A live home with a silent
/// probe stays: the probe is a new client, so a relay that is almost full refuses it and still
/// holds the member. Else the member takes the first rung of [`by_speed`]. It stays when no rung
/// answered.
pub(super) fn next_home<Rung: Clone + PartialEq>(
    speeds: &[RungSpeed<Rung>],
    home: &Rung,
    alive: bool,
) -> Option<Rung> {
    let answered = |speed: &&RungSpeed<Rung>| speed.took.is_some();
    let silent_home: bool = speeds
        .iter()
        .find(|speed| speed.rung == *home)
        .is_some_and(|speed| speed.took.is_none());
    if (alive && silent_home) || !speeds.iter().any(|speed| answered(&speed)) {
        return None;
    }
    let first = by_speed(speeds, home).into_iter().next();
    first.filter(|next| next != home)
}

/// Whether a probe that took `then` is worth a move from a rung whose probe took `now`.
fn clearly_faster(then: Duration, now: Duration) -> bool {
    then * 3 <= now * 2 && then + MIN_GAIN <= now
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{RungSpeed, by_speed, next_home};

    fn direct(rung: &'static str, millis: Option<u64>) -> RungSpeed<&'static str> {
        RungSpeed {
            rung,
            tunnel: false,
            took: millis.map(Duration::from_millis),
        }
    }

    fn tunnel(rung: &'static str, millis: Option<u64>) -> RungSpeed<&'static str> {
        RungSpeed {
            tunnel: true,
            ..direct(rung, millis)
        }
    }

    #[test]
    fn the_fastest_direct_rung_comes_first_and_the_tunnels_after_the_direct_ones() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [
            direct("new-york", Some(900)),
            tunnel("tunnel", Some(100)),
            direct("europe", Some(700)),
            direct("asia", Some(200)),
        ];
        let order = by_speed(&speeds, &"new-york");
        assert_eq!(
            order,
            ["asia", "europe", "new-york", "tunnel"],
            "direct rungs by speed, then the tunnel"
        );
    }

    #[test]
    fn a_rung_that_did_not_answer_comes_last() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [
            direct("full", None),
            tunnel("tunnel", Some(300)),
            direct("down", None),
            direct("far", Some(900)),
        ];
        let order = by_speed(&speeds, &"full");
        assert_eq!(
            order,
            ["far", "tunnel", "full", "down"],
            "the silent rungs come last, in list order"
        );
    }

    #[test]
    fn the_home_stays_when_no_rung_is_clearly_faster() {
        let _guard = ::habilis_network_test_tracing::init();
        let by_a_quarter = [direct("home", Some(400)), direct("other", Some(300))];
        assert_eq!(
            by_speed(&by_a_quarter, &"home"),
            ["home", "other"],
            "a quarter less time is not enough"
        );
        let by_little_time = [direct("home", Some(40)), direct("other", Some(10))];
        assert_eq!(
            by_speed(&by_little_time, &"home"),
            ["home", "other"],
            "30 ms less can be noise"
        );
        let by_a_third = [direct("home", Some(300)), direct("other", Some(200))];
        assert_eq!(
            by_speed(&by_a_third, &"home"),
            ["other", "home"],
            "a third less time is enough"
        );
    }

    #[test]
    fn the_home_is_the_one_given_and_not_the_first_of_the_list() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [direct("other", Some(290)), direct("home", Some(300))];
        assert_eq!(
            by_speed(&speeds, &"home"),
            ["home", "other"],
            "10 ms less can be noise"
        );
    }

    #[test]
    fn a_home_that_did_not_answer_has_no_claim_to_stay() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [direct("other", Some(900)), direct("home", None)];
        assert_eq!(
            by_speed(&speeds, &"home"),
            ["other", "home"],
            "a silent home comes last"
        );
    }

    #[test]
    fn a_tunnel_home_gives_way_to_a_direct_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [tunnel("tunnel", Some(100)), direct("direct", Some(150))];
        let order = by_speed(&speeds, &"tunnel");
        assert_eq!(
            order,
            ["direct", "tunnel"],
            "a direct rung comes before a faster tunnel"
        );
    }

    #[test]
    fn a_tunnel_home_stays_against_a_tunnel_that_is_a_little_faster() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [tunnel("other", Some(100)), tunnel("home", Some(110))];
        let order = by_speed(&speeds, &"home");
        assert_eq!(order, ["home", "other"], "10 ms less can be noise");
    }

    #[test]
    fn a_live_home_stays_when_its_probe_is_silent() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [direct("home", None), direct("other", Some(10))];
        assert_eq!(next_home(&speeds, &"home", true), None, "the home is up");
        assert_eq!(
            next_home(&speeds, &"home", false),
            Some("other"),
            "a failed home has no claim"
        );
    }

    #[test]
    fn a_live_home_that_answered_gives_way_to_a_clearly_faster_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [direct("home", Some(300)), direct("other", Some(100))];
        assert_eq!(next_home(&speeds, &"home", true), Some("other"), "faster");
        let close = [direct("home", Some(300)), direct("other", Some(290))];
        assert_eq!(next_home(&close, &"home", true), None, "not clearly faster");
    }

    #[test]
    fn a_member_stays_when_no_rung_answered() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [direct("home", None), direct("other", None)];
        assert_eq!(next_home(&speeds, &"home", false), None, "nowhere to go");
    }

    #[test]
    fn a_list_with_no_answer_keeps_its_order() {
        let _guard = ::habilis_network_test_tracing::init();
        let speeds = [
            direct("one", None),
            tunnel("two", None),
            direct("three", None),
        ];
        let order = by_speed(&speeds, &"two");
        assert_eq!(order, ["one", "two", "three"], "the order of the list");
    }
}
