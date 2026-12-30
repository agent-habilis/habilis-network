//! What this node drops, counted for each reason.

use std::sync::atomic::{AtomicU64, Ordering};

/// Why this node dropped a cell or a packet.
#[derive(Debug, Clone, Copy)]
pub(super) enum DropReason {
    /// The bytes that wait for all the writers fill the budget.
    ByteBudget,
    /// All the places for a writer are taken.
    WriterCeiling,
    /// The local transport does not keep up.
    InboxFull,
    /// A packet did not fit the buffer that iroh handed the local transport.
    Oversized,
    /// The next hop left between its choice and the send.
    NoVector,
    /// The queue of a hop that waits for a path is full.
    WriterQueueFull,
    /// The endpoint above the local transport shut down, and nothing reads the cell.
    TransportClosed,
    /// The cell claims more forwards than the limit.
    OverHopLimit,
    /// The cell has no forward left.
    NoForwardLeft,
    /// The best next hop is the hop that the cell came from.
    TurnedBack,
    /// No neighbor of this node reaches the destination.
    Unreachable,
    /// The cell came over the relay, and this node does not take the relay.
    OverRelay,
}

impl DropReason {
    /// Whether a person can act on this drop, so that its line is a warning. The other reasons are normal in this
    /// design: the table of this node and the tables around it do not agree while the vectors travel, or a hop waits
    /// for a path. A person has nothing to do about them, so their line is a debug line.
    pub(super) fn is_fault(self) -> bool {
        match self {
            Self::ByteBudget | Self::WriterCeiling | Self::InboxFull | Self::Oversized => true,
            Self::NoVector
            | Self::WriterQueueFull
            | Self::TransportClosed
            | Self::OverHopLimit
            | Self::NoForwardLeft
            | Self::TurnedBack
            | Self::Unreachable
            | Self::OverRelay => false,
        }
    }

    /// The words of this reason in the log.
    pub(super) fn text(self) -> &'static str {
        match self {
            Self::ByteBudget => "forwarding byte budget exhausted",
            Self::WriterCeiling => "next-hop writer ceiling reached",
            Self::InboxFull => "inbox of the local transport is full",
            Self::Oversized => "packet larger than the receive buffer",
            Self::NoVector => "next hop has no vector",
            Self::WriterQueueFull => "writer queue full",
            Self::TransportClosed => "the local transport is closed",
            Self::OverHopLimit => "cell claims more forwards than the limit",
            Self::NoForwardLeft => "cell has no forward left",
            Self::TurnedBack => "the best next hop is the hop that the cell came from",
            Self::Unreachable => "no neighbor reaches the destination",
            Self::OverRelay => "cell arrived over the relay",
        }
    }
}

/// How many drops each reason has had.
#[derive(Debug, Default)]
pub(super) struct DropCounts {
    byte_budget: AtomicU64,
    writer_ceiling: AtomicU64,
    inbox_full: AtomicU64,
    oversized: AtomicU64,
    no_vector: AtomicU64,
    writer_queue_full: AtomicU64,
    transport_closed: AtomicU64,
    over_hop_limit: AtomicU64,
    no_forward_left: AtomicU64,
    turned_back: AtomicU64,
    unreachable: AtomicU64,
    over_relay: AtomicU64,
}

impl DropCounts {
    /// Count a drop. Returns the count of its reason when the log tells of it: for the first drop of that reason and
    /// for each 256th. A storm of one reason does not fill the log, and it hides no other reason.
    pub(super) fn add(&self, reason: DropReason) -> Option<u64> {
        let count = self.of(reason).fetch_add(1, Ordering::Relaxed) + 1;
        (count == 1 || count.is_multiple_of(256)).then_some(count)
    }

    /// The drops of all the reasons.
    pub(super) fn total(&self) -> u64 {
        let Self {
            byte_budget,
            writer_ceiling,
            inbox_full,
            oversized,
            no_vector,
            writer_queue_full,
            transport_closed,
            over_hop_limit,
            no_forward_left,
            turned_back,
            unreachable,
            over_relay,
        } = self;
        let counts = [
            byte_budget,
            writer_ceiling,
            inbox_full,
            oversized,
            no_vector,
            writer_queue_full,
            transport_closed,
            over_hop_limit,
            no_forward_left,
            turned_back,
            unreachable,
            over_relay,
        ];
        counts
            .iter()
            .map(|count| count.load(Ordering::Relaxed))
            .sum()
    }

    fn of(&self, reason: DropReason) -> &AtomicU64 {
        match reason {
            DropReason::ByteBudget => &self.byte_budget,
            DropReason::WriterCeiling => &self.writer_ceiling,
            DropReason::InboxFull => &self.inbox_full,
            DropReason::Oversized => &self.oversized,
            DropReason::NoVector => &self.no_vector,
            DropReason::WriterQueueFull => &self.writer_queue_full,
            DropReason::TransportClosed => &self.transport_closed,
            DropReason::OverHopLimit => &self.over_hop_limit,
            DropReason::NoForwardLeft => &self.no_forward_left,
            DropReason::TurnedBack => &self.turned_back,
            DropReason::Unreachable => &self.unreachable,
            DropReason::OverRelay => &self.over_relay,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DropCounts, DropReason};

    /// Each reason speaks at its own first drop and at its own 256th, whatever its level is.
    #[test]
    fn a_reason_speaks_at_its_first_drop_and_at_each_256th() {
        let _guard = ::habilis_network_test_tracing::init();
        let counts = DropCounts::default();

        let spoken = |reason: DropReason, drops: usize| -> Vec<u64> {
            (0..drops).filter_map(|_| counts.add(reason)).collect()
        };

        assert_eq!(
            spoken(DropReason::Unreachable, 255),
            [1],
            "the first of a normal reason"
        );
        assert_eq!(
            spoken(DropReason::TurnedBack, 1),
            [1],
            "the first of another normal reason"
        );
        assert_eq!(
            spoken(DropReason::InboxFull, 1),
            [1],
            "the first of a fault"
        );
        assert_eq!(
            spoken(DropReason::Unreachable, 257),
            [256, 512],
            "each 256th of its reason"
        );
        assert_eq!(counts.total(), 514, "the sum of the reasons");
    }
}
