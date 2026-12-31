use super::Reach;

use serde::Serialize;

use crate::util::js_number::JsUint;

use crate::protocol::{AuthorKey, Nickname};

use crate::member_role::MemberRole;
use crate::transport;
/// One peer in a [`RosterSnapshot`](super::RosterSnapshot). `last_seen_secs_ago` is
/// `None` until the peer's first heartbeat is timed; `quiet` marks a
/// peer heartbeat-evicted past `ALIVE_TIMEOUT` (still returnable);
/// `reach` is `direct` only while we hold a live link to it; `transport`
/// is the lane a directed frame to this peer would take right now (the
/// live `crate::transport` send decision — distinct from `reach`, which
/// is a gossip-overlay link fact). Serialized directly into the
/// consumer's roster surfaces.
///
/// # Examples
///
/// A roster entry names a member and how long since it was last heard from. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::embed::RosterEntry;
///
/// # fn demo(entry: &RosterEntry) {
/// let _nickname = &entry.nickname;
/// # }
/// ```
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct RosterEntry {
    /// The author key of the member, in the JSON as `key`: 64 lowercase hex digits. A nickname is
    /// a label that two live members can share, and a directed send names the key.
    pub key: AuthorKey,
    /// The nickname of the member.
    pub nickname: Nickname,
    /// The member key of the member, in the JSON as `member`: 64 lowercase hex digits, or `null` when
    /// no proof of it was verified. A proof counts only for the session of this row and only for the
    /// nickname of this row. A member key is stable across the runs of a node (see the docs of the
    /// identity), and `key` is the key of one run.
    pub member: Option<AuthorKey>,
    /// Seconds since the member was last heard from.
    pub last_seen_secs_ago: Option<JsUint>,
    /// Whether the member has been silent past the alive timeout.
    pub quiet: bool,
    /// How the member is reached.
    pub reach: Reach,
    /// The transport that carries the member's traffic.
    pub transport: transport::Lane,
    /// Whether the member named itself an observer. Not in the JSON of a normal member.
    #[serde(skip_serializing_if = "MemberRole::is_member")]
    pub role: MemberRole,
}
