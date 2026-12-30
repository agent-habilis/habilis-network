//! Path selection that makes the relay a **rendezvous**, not a transport:
//! prefer a direct UDP path, then `WebRTC`, then multihop, and fall to the relay
//! only when none of them is available.
//!
//! # Why a selector at all
//!
//! The relay is load-bearing for *signalling* — the JSEP exchange rides it —
//! so by the time the mount dial happens, the endpoint's address book already
//! holds a warm relay path for that peer. iroh merges a dial's address into
//! that book and fans the Initial out across everything it knows, so targeting
//! a `WebRTC`-only `EndpointAddr` does not keep the relay out of the race; the
//! warm path simply answers first.
//!
//! That alone would be recoverable — iroh re-selects as paths open. The part
//! that is not is iroh's default `BiasedRttPathSelector`, which skips any path
//! whose stats are not readable yet, and re-selection that fires only on
//! connection/path events with no periodic pass. A `WebRTC` path that opens a
//! moment before its first RTT sample is skipped exactly once and the relay
//! stays selected for the life of the connection. `best_of` is the fix: an
//! unmeasured path is a live candidate, not a non-candidate.
//!
//! # Why this is not "drop the relay"
//!
//! Only the *data plane* moves. iroh exposes no way to close a path, and the
//! demoted relay path is what lets a connection survive a dead data channel —
//! so the relay stays open and unused rather than being torn down.

use habilis_network_iroh_transport_util::{blocked, climb_pinned, custom_rung, rung_of};
use iroh::endpoint::transports::{
    PathSelection, PathSelectionContext, PathSelectionData, PathSelector,
};

use iroh::endpoint::transports;
/// Prefers, in order: direct UDP, `WebRTC`, multihop, relay.
///
/// On a browser target the first rung is always empty — iroh's whole IP stack
/// is `cfg(not(wasm_browser))`, and ICE *is* the tab's hole punch. A browser has
/// no multihop either, so the order collapses to `webrtc > relay` there without a
/// separate policy.
///
/// An endpoint has a single `Builder::path_selector` slot, so this selector and
/// `MultihopLadder` cannot both be installed. They rank by the same ladder
/// (`Rung`) and name a custom transport with the same function, `custom_rung` of
/// `habilis-network-iroh-transport-util`, which is what makes the last-call-wins
/// wiring safe.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WebRtcPreferred {
    /// The endpoint this selector serves, so that a test can take paths away
    /// from one node to some others and not from the whole process.
    local: iroh_base::EndpointId,
}

impl WebRtcPreferred {
    pub(crate) fn new(local: iroh_base::EndpointId) -> Self {
        Self { local }
    }
}

impl PathSelector for WebRtcPreferred {
    fn select(&self, context: &PathSelectionContext<'_>) -> PathSelection {
        let paths: Vec<PathSelectionData<'_>> = context.paths().collect();
        // The first rung with a usable path wins; within a rung, lowest RTT. A pinned peer has the
        // multihop rung only.
        let chosen = climb_pinned(
            self.local,
            context.current(),
            &paths,
            custom_rung,
            |rung, path| !blocked(self.local, rung, path),
        );
        // Trace level, off by default: every call, with what it saw and chose, so
        // that a path that stays unselected can be told from a selector that never
        // ran.
        if tracing::enabled!(target: "habilis_ladder", tracing::Level::TRACE) {
            let seen: Vec<String> = paths
                .iter()
                .map(|path| {
                    format!(
                        "{:?} {:?} rtt={:?}",
                        rung_of(path, custom_rung),
                        path.network_path().remote(),
                        path.stats().map(|stats| stats.rtt)
                    )
                })
                .collect();
            let current = context.current().map(transports::FourTuple::remote);
            let chosen_remote = chosen.map(|path| path.network_path().remote());
            tracing::trace!(
                target: "habilis_ladder",
                local = %self.local.fmt_short(),
                current = ?current,
                ?seen,
                chosen = ?chosen_remote,
                "path selection"
            );
        }
        let mut selection = PathSelection::none();
        if let Some(path) = chosen {
            selection.set(path);
        }
        selection
    }
}

#[cfg(feature = "test-hooks")]
pub use habilis_network_iroh_transport_util::{
    block_rung, block_rung_to, block_udp_paths, block_udp_to, cut_udp_to, restore_udp_to,
};

#[cfg(test)]
mod tests {
    use habilis_network_iroh_transport_util::{Rung, custom_rung};

    /// The ladder names this crate's transport by the id that the transport uses.
    /// The ids are written twice, here and in the util crate, which is below this
    /// one; this is the guard that they stay equal. It was green on its first run.
    #[test]
    fn the_ladder_knows_the_webrtc_transport_id_of_this_crate() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            custom_rung(crate::WEBRTC_TRANSPORT_ID),
            Rung::WebRtc,
            "the ladder knows the webrtc transport id of this crate"
        );
    }
}
