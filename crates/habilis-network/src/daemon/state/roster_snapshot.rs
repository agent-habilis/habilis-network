use std::collections::HashMap;

use super::RosterEntry;
use crate::protocol::{AuthorKey, Nickname};

use serde::Serialize;

use crate::util::js_number::JsUint;

/// Live peer roster: every known peer (active + quiet) sorted
/// most-recently-seen first, plus `count == peers.len() + 1` (the
/// `+1` is self — same definition as the statusline `peer_count`).
///
/// # Examples
///
/// A roster snapshot lists the members that a node sees. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::embed::RosterSnapshot;
///
/// # fn demo(snapshot: RosterSnapshot) -> usize {
/// snapshot.peers.len()
/// # }
/// ```
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct RosterSnapshot {
    /// The members of the roster.
    pub peers: Vec<RosterEntry>,
    /// How many members there are.
    pub count: JsUint,
    /// The member key of this node on this mesh, or `None` where there is no file to keep a key in.
    pub own_member: Option<AuthorKey>,
    /// The nickname of every live peer, shown or not, one entry per key. A peer that is not shown
    /// has no row, but a send to its nickname still counts it. Not part of the JSON.
    #[serde(skip)]
    pub(crate) live: Vec<Nickname>,
}

impl RosterSnapshot {
    /// The rows of the members that are not quiet.
    fn live_rows(&self) -> impl Iterator<Item = &RosterEntry> {
        self.peers.iter().filter(|entry| !entry.quiet)
    }

    /// How many live peers use each nickname, the peers that are not shown yet included.
    fn live_uses(&self) -> HashMap<&Nickname, usize> {
        let mut uses: HashMap<&Nickname, usize> = HashMap::new();
        for nickname in &self.live {
            *uses.entry(nickname).or_default() += 1;
        }
        uses
    }

    /// The nicknames that a directed send can name: each shown live member whose nickname no other
    /// live peer uses, shown or not. A quiet member is no addressee, because its endpoint is likely
    /// dead. A nickname of two live peers is no addressee either, because the engine refuses a send
    /// to it.
    pub fn addressees(&self) -> impl Iterator<Item = &Nickname> {
        let uses = self.live_uses();
        self.live_rows()
            .map(|entry| &entry.nickname)
            .filter(move |nickname| uses.get(nickname) == Some(&1))
    }

    /// The keys that a directed send can name: each shown live member. Two live members that use
    /// one nickname are two addressees, because a frame names the key. A quiet member is no
    /// addressee, because its endpoint is likely dead.
    pub fn addressee_keys(&self) -> impl Iterator<Item = &AuthorKey> {
        self.live_rows().map(|entry| &entry.key)
    }

    /// The nicknames that two or more live peers use, shown or not, each once, in nickname order.
    pub fn ambiguous_nicknames(&self) -> impl Iterator<Item = &Nickname> {
        let uses = self.live_uses();
        let mut shared: Vec<&Nickname> = uses
            .into_iter()
            .filter(|(_, count)| *count > 1)
            .map(|(nickname, _)| nickname)
            .collect();
        shared.sort_by_key(|nickname| nickname.as_str());
        shared.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use crate::util::js_number::JsUint;
    use serde_json::json;

    use super::RosterSnapshot;
    use crate::daemon::state::{Reach, RosterEntry};
    use crate::member_role::MemberRole;
    use crate::protocol::js_number::MAX_SAFE_INTEGER;
    use crate::protocol::{AuthorKey, Nickname};
    use crate::transport::Lane;

    /// The count and the age of a member go to `JavaScript` as plain numbers: above the largest exact integer they read as it.
    #[test]
    fn a_count_and_an_age_above_the_largest_javascript_integer_serialize_as_the_bound() {
        let entry = RosterEntry {
            key: AuthorKey::from([1; 32]),
            nickname: Nickname::try_new("bob").expect("a nickname"),
            member: None,
            last_seen_secs_ago: Some(JsUint::saturating(u64::MAX)),
            quiet: false,
            reach: Reach::Direct,
            transport: Lane::Unicast,
            role: MemberRole::Member,
        };
        let snapshot = RosterSnapshot {
            peers: vec![entry],
            count: JsUint::saturating_usize(usize::MAX),
            own_member: None,
            live: Vec::new(),
        };

        let json = serde_json::to_value(&snapshot).expect("a roster serializes");

        assert_eq!(
            json["count"],
            json!(MAX_SAFE_INTEGER),
            "the count saturates at the bound"
        );
        assert_eq!(
            json["peers"][0]["last_seen_secs_ago"],
            json!(MAX_SAFE_INTEGER),
            "the age saturates at the bound"
        );
    }
}
