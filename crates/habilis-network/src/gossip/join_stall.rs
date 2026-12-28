//! Why a node that joined a mesh has no link to a member yet.

use std::time::Duration;

use n0_future::time::Instant;

use crate::beacon::HolderRoom;
use crate::directory;
use crate::protocol::MeshId;
use crate::protocol::meshes::{LookupOpts, MeshName};

/// The time that a joiner has no link to a member before it says why.
pub(crate) const STALL_AFTER: Duration = Duration::from_secs(20);

/// The wait from the first reading of the cause to the second, while there is still no link.
const STALL_RECHECK: Duration = Duration::from_secs(5);

/// The wait between the readings after that: a lone node on a topic wakes seldom.
const STALL_LATER: Duration = Duration::from_secs(15);

/// Why a node that joined a mesh has no link to a member.
///
/// # Examples
///
/// Each cause has a text for people.
///
/// ```
/// use habilis_network::embed::JoinStall;
///
/// assert!(JoinStall::NoRelay.message(false).contains("relay"));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum JoinStall {
    /// The mesh uses relays, and this node has no relay connection.
    NoRelay,
    /// A member answered, and said that it is at its connection ceiling.
    HolderFull,
    /// This node has a relay, or the mesh uses none, and no member or beacon was reached.
    NobodyAnswered,
    /// A remote endpoint answered, and no link to a member came up.
    NoPath,
}

impl JoinStall {
    /// A short text for people: what is wrong and what to check. `topic` says that the node
    /// joined a topic, where it can be the first one.
    #[must_use]
    pub fn message(
        self,
        // the node joined a topic, so "nobody answered" can be normal
        topic: bool,
    ) -> &'static str {
        match (self, topic) {
            (Self::NoRelay, _) => {
                "No link to a member yet: this node has no relay connection. \
                 Check the network, the firewall and the relay address."
            }
            (Self::HolderFull, _) => {
                "No link to a member yet: a member answered lately that it had no free connection. \
                 This node keeps trying. If this stays, check the firewall and NAT too."
            }
            (Self::NoPath, _) => {
                "No link to a member yet: a member answered, and no allowed path to it came up. \
                 Check the firewall and NAT, or let the relay carry data."
            }
            (Self::NobodyAnswered, false) => {
                "No link to a member yet: nobody answered. \
                 Check that a member is online and that the id is right."
            }
            (Self::NobodyAnswered, true) => {
                "No link to a member yet: nobody answered. This is normal if you are the first \
                 one on the topic. Check that a member is online and uses the same topic."
            }
        }
    }
}

/// Whether the mesh `id` is the directory of its name. A node joins a directory on its own
/// account and not on the user's, and an empty one is normal, so it has nothing to report.
pub(crate) fn is_directory(id: &MeshId, name: &MeshName, lookups: &LookupOpts) -> bool {
    let directory = directory::directory_mesh(name, lookups.clone()).to_string();
    id.as_str() == directory
}

/// What the cause is read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StallFacts {
    /// The mesh looks for members through a relay.
    pub(crate) uses_relay: bool,
    /// This node has a relay connection.
    pub(crate) has_relay: bool,
    /// What the doors said lately of their holder, see `DoorLinks::holder_room`.
    pub(crate) holder: HolderRoom,
    /// A remote endpoint answered lately, see `EventLoopState::member_answered`.
    pub(crate) found: bool,
}

/// The cause of a stall: no relay comes first, then a full holder, then no path, then nobody
/// answered.
pub(crate) fn stall_cause(facts: StallFacts) -> JoinStall {
    if facts.uses_relay && !facts.has_relay {
        JoinStall::NoRelay
    } else if facts.holder == HolderRoom::Full {
        JoinStall::HolderFull
    } else if facts.found {
        JoinStall::NoPath
    } else {
        JoinStall::NobodyAnswered
    }
}

/// The watch of one run: when to read the cause, and the last one that it said.
#[derive(Debug, Clone, Default)]
pub(crate) struct JoinWatch {
    next: Option<Instant>,
    last: Option<JoinStall>,
}

impl JoinWatch {
    /// The watch of a node that joined at `started`. The creator of a room and a loopback mesh
    /// have nobody to report about, so they get no watch.
    pub(crate) fn new(started: Instant, joiner: bool, loopback: bool) -> Self {
        let watched = joiner && !loopback;
        Self {
            next: watched.then(|| started + STALL_AFTER),
            last: None,
        }
    }

    /// When the next reading is due: `None` for a node that has a link to a member, and for one
    /// with nothing to watch. A linked node never wakes for this.
    pub(crate) fn due(&self, linked: bool) -> Option<Instant> {
        if linked {
            return None;
        }
        self.next
    }

    /// The reading of `facts` at `now`. Gives the cause only when it differs from the last one.
    pub(crate) fn read(&mut self, facts: StallFacts, now: Instant) -> Option<JoinStall> {
        self.next?;
        let wait = if self.last.is_none() {
            STALL_RECHECK
        } else {
            STALL_LATER
        };
        self.next = Some(now + wait);
        let cause = stall_cause(facts);
        (self.last.replace(cause) != Some(cause)).then_some(cause)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        JoinStall, JoinWatch, STALL_AFTER, STALL_LATER, STALL_RECHECK, StallFacts, is_directory,
        stall_cause,
    };
    use crate::beacon::HolderRoom;
    use crate::daemon::params;
    use crate::directory;
    use crate::protocol::MeshId;
    use crate::protocol::meshes::{LookupOpts, Mesh, MeshName, RelayChoice};
    use n0_future::time::Instant;

    fn facts(uses_relay: bool, has_relay: bool, found: bool) -> StallFacts {
        StallFacts {
            uses_relay,
            has_relay,
            found,
            holder: HolderRoom::Free,
        }
    }

    fn full(facts: StallFacts) -> StallFacts {
        StallFacts {
            holder: HolderRoom::Full,
            ..facts
        }
    }

    #[test]
    fn a_mesh_with_relays_and_no_relay_connection_is_no_relay() {
        assert_eq!(
            stall_cause(facts(true, false, false)),
            JoinStall::NoRelay,
            "a mesh with relays and no relay connection"
        );
    }

    #[test]
    fn a_member_that_was_found_and_not_linked_is_no_path() {
        assert_eq!(
            stall_cause(facts(true, true, true)),
            JoinStall::NoPath,
            "a member answered and no link came up"
        );
    }

    #[test]
    fn a_relay_and_nobody_is_nobody_answered() {
        assert_eq!(
            stall_cause(facts(true, true, false)),
            JoinStall::NobodyAnswered,
            "a relay, and nobody answered"
        );
    }

    #[test]
    fn a_mesh_without_relays_needs_none() {
        assert_eq!(
            stall_cause(facts(false, false, false)),
            JoinStall::NobodyAnswered,
            "no relay in the mesh is not a missing relay"
        );
        assert_eq!(
            stall_cause(facts(false, false, true)),
            JoinStall::NoPath,
            "a member found on a mesh without relays"
        );
    }

    #[test]
    fn no_relay_comes_before_no_path() {
        assert_eq!(
            stall_cause(facts(true, false, true)),
            JoinStall::NoRelay,
            "no relay wins over no path"
        );
    }

    #[test]
    fn a_full_holder_comes_before_no_path_and_after_no_relay() {
        for found in [false, true] {
            assert_eq!(
                stall_cause(full(facts(true, true, found))),
                JoinStall::HolderFull,
                "a full holder, found = {found}"
            );
        }
        assert_eq!(
            stall_cause(full(facts(true, false, true))),
            JoinStall::NoRelay,
            "no relay wins over a full holder"
        );
    }

    #[test]
    fn a_full_holder_is_an_old_report_that_rules_out_no_firewall() {
        for topic in [false, true] {
            let text = JoinStall::HolderFull.message(topic);
            assert!(
                text.contains("check the firewall and NAT too"),
                "{topic}: {text}"
            );
            assert!(
                !text.contains(" now"),
                "the report can be 60 s old, {topic}: {text}"
            );
        }
    }

    #[test]
    fn a_directory_is_told_from_a_room_of_the_same_name() {
        let lookups = LookupOpts::new(RelayChoice::Disabled);
        let name = MeshName::try_new("global").expect("a name");
        let id = |mesh: Mesh| MeshId::from(mesh.to_string().as_str());
        let directory_id = id(directory::directory_mesh(&name, lookups.clone()));
        let topic =
            params::derive_topic_mesh_with("global", lookups.clone()).expect("a topic mesh");
        assert!(
            is_directory(&directory_id, &name, &lookups),
            "the directory of the name"
        );
        assert!(
            !is_directory(&id(topic), &name, &lookups),
            "a topic of the same name is a room"
        );
    }

    #[test]
    fn the_first_reading_is_due_after_the_stall_time() {
        let started = Instant::now();
        let watch = JoinWatch::new(started, true, false);
        assert_eq!(
            watch.due(false),
            Some(started + STALL_AFTER),
            "the first reading waits for the stall time"
        );
    }

    #[test]
    fn a_creator_and_a_loopback_mesh_are_not_watched() {
        let started = Instant::now();
        for mut watch in [
            JoinWatch::new(started, false, false),
            JoinWatch::new(started, true, true),
        ] {
            assert_eq!(watch.due(false), None, "nothing is due");
            assert_eq!(
                watch.read(facts(true, false, false), started),
                None,
                "nothing is said"
            );
        }
    }

    #[test]
    fn a_cause_is_said_again_only_when_it_changes() {
        let started = Instant::now();
        let mut watch = JoinWatch::new(started, true, false);
        let now = started + STALL_AFTER;
        let without_relay = facts(true, false, false);
        let found = facts(true, true, true);
        let first = watch.read(without_relay, now);
        assert_eq!(first, Some(JoinStall::NoRelay), "the first cause is said");
        assert_eq!(
            watch.due(false),
            Some(now + STALL_RECHECK),
            "the next reading is set"
        );
        let same = watch.read(without_relay, now);
        assert_eq!(same, None, "the same cause is not said again");
        let changed = watch.read(found, now);
        assert_eq!(changed, Some(JoinStall::NoPath), "a new cause is said");
        let back = watch.read(without_relay, now);
        assert_eq!(
            back,
            Some(JoinStall::NoRelay),
            "a cause that returns is said"
        );
    }

    #[test]
    fn a_node_with_a_link_has_nothing_due() {
        let watch = JoinWatch::new(Instant::now(), true, false);
        assert_eq!(watch.due(true), None, "no wake for a linked node");
    }

    #[test]
    fn the_readings_after_the_second_come_less_often() {
        let started = Instant::now();
        let mut watch = JoinWatch::new(started, true, false);
        let alone = facts(true, true, false);
        let mut now = started + STALL_AFTER;
        for wait in [STALL_RECHECK, STALL_LATER, STALL_LATER] {
            let _ = watch.read(alone, now);
            assert_eq!(watch.due(false), Some(now + wait), "the wait after {now:?}");
            now += wait;
        }
        assert_eq!(
            (STALL_RECHECK.as_secs(), STALL_LATER.as_secs()),
            (5, 15),
            "one early second look, then a slow one"
        );
    }

    #[test]
    fn each_text_says_what_to_check() {
        for topic in [false, true] {
            for cause in [
                JoinStall::NoRelay,
                JoinStall::NoPath,
                JoinStall::NobodyAnswered,
            ] {
                assert!(cause.message(topic).contains("Check"), "{cause:?} {topic}");
            }
        }
    }

    #[test]
    fn nobody_answered_on_a_topic_says_that_this_node_can_be_the_first() {
        let topic = JoinStall::NobodyAnswered.message(true);
        assert!(topic.contains("first"), "a topic: {topic}");
        let by_id = JoinStall::NobodyAnswered.message(false);
        assert!(!by_id.contains("first"), "an id: {by_id}");
    }
}
