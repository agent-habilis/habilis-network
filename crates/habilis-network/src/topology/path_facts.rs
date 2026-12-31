//! The open paths of the connections to one peer, and their round trip.

use std::time::Duration;

use super::PathPlace;

use super::PathLabel;

/// The order of the labels, best first: it is the order in which the engine prefers a path.
const ORDER: [PathLabel; 4] = [
    PathLabel::Udp,
    PathLabel::Webrtc,
    PathLabel::Multihop,
    PathLabel::Relay,
];

/// One open path of one connection.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OpenPath {
    pub(crate) label: PathLabel,
    /// Whether the connection sends on this path.
    pub(crate) selected: bool,
    /// The smoothed round trip of the path, or `None` while nothing came back on it.
    pub(crate) rtt: Option<Duration>,
    /// Where the far end of the path is, or `None` where the node cannot tell.
    pub(crate) place: Option<PathPlace>,
}

/// What the open paths to one peer say together.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct PathFacts {
    /// Each kind of open path, once, best first.
    pub(crate) kinds: Vec<PathLabel>,
    /// The round trip of the best selected path that has one.
    pub(crate) rtt: Option<Duration>,
    /// The path in use, one of `kinds`: `None` only when no path is open.
    pub(crate) in_use: Option<PathLabel>,
    /// The place of the path in use. `None` for a route through other members.
    pub(crate) place: Option<PathPlace>,
}

impl PathFacts {
    /// What `paths` say. The path in use is the best selected one. While none is selected, as in
    /// a change of path, it is `last`, the last one that was read, if it is still open, and else
    /// the best open one.
    pub(crate) fn of(paths: &[OpenPath], last: Option<PathLabel>) -> Self {
        let mut facts = Self::default();
        for label in ORDER {
            let mut of_label = paths.iter().filter(|path| path.label == label).peekable();
            if of_label.peek().is_none() {
                continue;
            }
            facts.kinds.push(label);
            let measured = of_label.filter(|path| path.selected);
            facts.rtt = facts
                .rtt
                .or_else(|| measured.filter_map(|path| path.rtt).min());
        }
        let selected: Option<PathLabel> = ORDER.into_iter().find(|label| {
            let mut used = paths.iter().filter(|path| path.selected);
            used.any(|path| path.label == *label)
        });
        let kept = last.filter(|label| facts.kinds.contains(label));
        facts.in_use = selected.or(kept).or_else(|| facts.kinds.first().copied());
        // Of the paths of that kind, a selected one, and of those the fastest: the one that
        // `rtt` is about.
        let carrier: Option<&OpenPath> = paths
            .iter()
            .filter(|path| Some(path.label) == facts.in_use)
            .min_by_key(|path| (!path.selected, path.rtt.is_none(), path.rtt));
        facts.place = carrier.and_then(|path| path.place);
        facts
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{OpenPath, PathFacts};
    use crate::topology::{PathLabel, PathPlace};

    fn path(label: PathLabel, selected: bool, millis: Option<u64>) -> OpenPath {
        OpenPath {
            label,
            selected,
            rtt: millis.map(Duration::from_millis),
            place: None,
        }
    }

    /// A pair on UDP that keeps its relay path reads as both, and the round trip is the one of the path in use.
    #[test]
    fn an_udp_path_beside_a_relay_path_names_both() {
        let _guard = ::habilis_network_test_tracing::init();
        let facts = PathFacts::of(
            &[
                path(PathLabel::Relay, false, Some(80)),
                path(PathLabel::Udp, true, Some(2)),
                path(PathLabel::Udp, true, Some(3)),
            ],
            None,
        );
        assert_eq!(
            facts.kinds,
            [PathLabel::Udp, PathLabel::Relay],
            "both kinds, best first"
        );
        assert_eq!(
            facts.rtt,
            Some(Duration::from_millis(2)),
            "the lowest reading of the path in use"
        );
    }

    /// A path with no reading, and a path that nothing is sent on, give no round trip.
    #[test]
    fn only_a_selected_path_with_a_reading_gives_a_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let facts = PathFacts::of(
            &[
                path(PathLabel::Udp, false, Some(2)),
                path(PathLabel::Webrtc, true, None),
            ],
            None,
        );
        assert_eq!(
            facts.kinds,
            [PathLabel::Udp, PathLabel::Webrtc],
            "an unused path is still open"
        );
        assert_eq!(facts.rtt, None, "neither path gives a reading of its use");
        assert_eq!(
            PathFacts::of(&[], None),
            PathFacts::default(),
            "no connection says nothing"
        );
    }

    /// A multihop path that stays open beside a UDP path in use is listed, and it is not the path
    /// in use: the report is what the frames take.
    #[test]
    fn a_selected_udp_path_beside_an_open_multihop_path_is_the_path_in_use() {
        let _guard = ::habilis_network_test_tracing::init();
        let facts = PathFacts::of(
            &[
                path(PathLabel::Multihop, false, Some(9)),
                path(PathLabel::Udp, true, Some(2)),
            ],
            Some(PathLabel::Multihop),
        );
        assert_eq!(
            facts.in_use,
            Some(PathLabel::Udp),
            "the selected path, whatever was read before"
        );
        assert_eq!(
            facts.kinds,
            [PathLabel::Udp, PathLabel::Multihop],
            "the multihop path is still open"
        );
        assert_eq!(
            facts.rtt,
            Some(Duration::from_millis(2)),
            "the round trip of the path in use"
        );
    }

    /// The path in use is the best selected one. With none selected it is the last one read, while
    /// it is open, and else the best open one. It is `None` only when no path is open.
    #[test]
    fn the_path_in_use_is_one_of_the_open_paths() {
        let _guard = ::habilis_network_test_tracing::init();
        let open = [
            path(PathLabel::Relay, false, None),
            path(PathLabel::Multihop, false, None),
        ];
        let in_use = |paths: &[OpenPath], last| PathFacts::of(paths, last).in_use;
        assert_eq!(
            in_use(
                &[
                    path(PathLabel::Udp, false, None),
                    path(PathLabel::Relay, true, None)
                ],
                Some(PathLabel::Udp)
            ),
            Some(PathLabel::Relay),
            "the selected path wins over a better one and over the last reading"
        );
        assert_eq!(
            in_use(&open, Some(PathLabel::Relay)),
            Some(PathLabel::Relay),
            "with no selection the last reading stays"
        );
        assert_eq!(
            in_use(&open, Some(PathLabel::Udp)),
            Some(PathLabel::Multihop),
            "a last reading that is closed does not stay: the best open path"
        );
        assert_eq!(
            in_use(&open, None),
            Some(PathLabel::Multihop),
            "with no reading at all, the best open path"
        );
        assert_eq!(
            in_use(&[], Some(PathLabel::Udp)),
            None,
            "no open path, no path, whatever was read before"
        );
    }

    #[test]
    fn the_place_is_that_of_the_selected_and_fastest_path_of_the_kind_in_use() {
        let at = |label, selected, millis, place| OpenPath {
            place: Some(place),
            ..path(label, selected, millis)
        };

        let facts = PathFacts::of(
            &[
                at(PathLabel::Udp, false, Some(1), PathPlace::Local),
                at(PathLabel::Udp, true, Some(40), PathPlace::Internet),
                at(PathLabel::Udp, true, Some(5), PathPlace::Network),
                at(PathLabel::Relay, false, Some(1), PathPlace::Internet),
            ],
            None,
        );

        assert_eq!(
            facts.place,
            Some(PathPlace::Network),
            "the path of the round trip"
        );
        assert_eq!(PathFacts::of(&[], None).place, None, "no path has no place");
    }
}
