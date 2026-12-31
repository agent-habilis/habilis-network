//! The ask of a receiver for one multipart group.

use std::ops::RangeInclusive;

use crate::{AuthorKey, ShardGroup};

/// What a receiver tells the author of a multipart group: the shards that it lacks, or that it
/// holds them all. The engine gives these to `NodeApp::on_shard_asks`.
///
/// A group with nothing missing has [`Self::held`] equal to [`Self::total`]: the receiver has the
/// whole body. That ticket comes once for each group.
///
/// # Examples
///
/// The engine builds these; an app reads them.
///
/// ```
/// use habilis_network_protocol::reassembly::RepairTicket;
///
/// fn note(ticket: &RepairTicket) -> &'static str {
///     if ticket.is_complete() {
///         "whole"
///     } else {
///         "asking"
///     }
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RepairTicket {
    /// The key that sent the shards. A nickname can name two keys, so the ask goes to this key.
    pub author: AuthorKey,
    /// The group.
    pub group: ShardGroup,
    /// How many shards the receiver holds.
    pub held: u32,
    /// How many shards the group has.
    pub total: u32,
    /// Some of the missing positions, the lowest first, as ranges in order.
    pub missing: Vec<RangeInclusive<u32>>,
}

impl RepairTicket {
    /// Whether the receiver holds the whole group.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.held == self.total
    }
}
