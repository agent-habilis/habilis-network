//! The open paths of the connections to one peer, and their round trip.

use std::time::Duration;

use super::PathLabel;

/// The order of the labels, best first: it is the order in which the engine prefers a path.
const ORDER: [PathLabel; 5] = [
    PathLabel::Ip,
    PathLabel::Webrtc,
    PathLabel::Multihop,
    PathLabel::Relay,
    PathLabel::Unknown,
];

/// One open path of one connection.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OpenPath {
    pub(crate) label: PathLabel,
    /// Whether the connection sends on this path.
    pub(crate) selected: bool,
    /// The smoothed round trip of the path, or `None` while nothing came back on it.
    pub(crate) rtt: Option<Duration>,
}

/// What the open paths to one peer say together.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct PathFacts {
    /// Each kind of open path, once, best first.
    pub(crate) kinds: Vec<PathLabel>,
    /// The round trip of the best selected path that has one.
    pub(crate) rtt: Option<Duration>,
}

impl PathFacts {
    pub(crate) fn of(paths: &[OpenPath]) -> Self {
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
        facts
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{OpenPath, PathFacts};
    use crate::topology::PathLabel;

    fn path(label: PathLabel, selected: bool, millis: Option<u64>) -> OpenPath {
        OpenPath {
            label,
            selected,
            rtt: millis.map(Duration::from_millis),
        }
    }

    /// A pair on IP that keeps its relay path reads as both, and the round trip is the one of the path in use.
    #[test]
    fn an_ip_path_beside_a_relay_path_names_both() {
        let _guard = ::habilis_network_test_tracing::init();
        let facts = PathFacts::of(&[
            path(PathLabel::Relay, false, Some(80)),
            path(PathLabel::Ip, true, Some(2)),
            path(PathLabel::Ip, true, Some(3)),
        ]);
        assert_eq!(
            facts.kinds,
            [PathLabel::Ip, PathLabel::Relay],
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
        let facts = PathFacts::of(&[
            path(PathLabel::Ip, false, Some(2)),
            path(PathLabel::Webrtc, true, None),
        ]);
        assert_eq!(
            facts.kinds,
            [PathLabel::Ip, PathLabel::Webrtc],
            "an unused path is still open"
        );
        assert_eq!(facts.rtt, None, "neither path gives a reading of its use");
        assert_eq!(
            PathFacts::of(&[]),
            PathFacts::default(),
            "no connection says nothing"
        );
    }
}
