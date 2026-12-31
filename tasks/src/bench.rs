//! `cargo task benchmark` — bulk throughput over the transports.
//!
//! One question: is the iroh↔WebRTC integration the bottleneck? So the cells
//! are habilis-network over `WebRTC` in every pairing that exists — browser↔browser,
//! browser↔native, native↔native — read against two ceilings: plain iroh on
//! UDP, and a bare data channel with no QUIC in it at all.
//!
//! Every cell moves the same bulk protocol (`habilis_network_iroh_webrtc_transport::
//! bench`) over one QUIC bi-stream, times it on the receiving side only, and
//! asserts which path carried it — a cell that claims `WebRTC` and quietly ran
//! on UDP is a wrong number, not a fast one. The JSEP round is timed
//! separately and kept out of the throughput window.

use std::path::PathBuf;

use clap::{Args as ClapArgs, ValueEnum};

use crate::TaskOutcome;
use crate::util::output;

#[cfg(not(feature = "bench"))]
use crate::util;
#[cfg(feature = "bench")]
mod browser;
#[cfg(feature = "bench")]
mod engine;
#[cfg(feature = "bench")]
mod multihop;
#[cfg(feature = "bench")]
mod native;
#[cfg(feature = "bench")]
mod run;
#[cfg(feature = "bench")]
mod serve;

#[derive(ClapArgs)]
pub(crate) struct Args {
    /// Only cells whose label contains this (e.g. `chrome`, `safari`, `native`, `raw`).
    /// Repeat it to run the cells of any of the filters.
    #[arg(long)]
    pub(crate) only: Vec<String>,
    /// Not the cells whose label contains this. Repeat it for more. A skip wins over an `--only`.
    #[arg(long)]
    pub(crate) skip: Vec<String>,
    /// Bytes per transfer. Capped by the protocol's 64 `MiB` ceiling.
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    pub(crate) bytes: usize,
    /// Timed rounds per cell, after one discarded warm-up round: the first
    /// transfer on a connection pays the congestion-window ramp.
    #[arg(long, default_value_t = 5)]
    pub(crate) rounds: usize,
    /// Which way the bulk flows.
    #[arg(long, value_enum, default_value_t = Direction::Down)]
    pub(crate) direction: Direction,
    /// Run the cells in a random order, so that a cell next to a noisy neighbour is not always the same one.
    /// The seed is printed and kept in the JSON.
    #[arg(long)]
    pub(crate) shuffle: bool,
    /// The seed of `--shuffle`, to run in the order of an earlier run.
    #[arg(long, requires = "shuffle")]
    pub(crate) seed: Option<u64>,
    /// Wait, up to 5 minutes before each cell, for the 1-minute load average to fall to this. A cell that
    /// still sees more load runs, and is flagged `busy`.
    #[arg(long)]
    pub(crate) max_load: Option<f64>,
    /// List the cells that would run, without building or launching anything.
    #[arg(long)]
    pub(crate) list: bool,
    /// Also write every row, with its per-round samples, as JSON here.
    #[arg(long)]
    pub(crate) json: Option<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum Direction {
    /// Small request, bulk reply.
    Down,
    /// Bulk request, small reply.
    Up,
    /// Bulk both ways at once.
    Both,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cell {
    /// Two separate Chrome processes, iroh QUIC over the data channel.
    HabilisNetworkChromeChrome,
    /// A Chrome client, a str0m server in this process.
    HabilisNetworkChromeNative,
    /// A Safari Technology Preview client, a str0m server in this process.
    HabilisNetworkSafariNative,
    /// A Safari Technology Preview client, a Chrome server: the two `WebRTC`
    /// stacks against each other.
    HabilisNetworkSafariChrome,
    /// Two native endpoints wired as the engine wires them: the `WebRTC`
    /// transport registered, direct UDP available and preferred. Expected on
    /// `udp`, so it reads as the engine-shaped twin of the iroh baseline.
    HabilisNetworkNativeNative,
    /// Two native endpoints with `WebRTC` as their only transport — str0m at
    /// both ends, the one cell that isolates the native double encryption.
    HabilisNetworkNativeNativeWebRtc,
    /// Plain iroh on loopback UDP, no custom transport: the native ceiling.
    IrohNativeNative,
    /// A bare `RTCDataChannel` between two Chrome processes, no wasm and no
    /// QUIC, in 64 `KiB` messages: the browser ceiling.
    RawChromeChrome,
    /// The same channel in 1200-byte messages — one QUIC datagram's worth,
    /// which is how the transport uses it. The gap to [`Self::RawChromeChrome`]
    /// is the channel's own per-message cost; the gap from here to
    /// [`Self::HabilisNetworkChromeChrome`] is the integration's.
    RawChromeChromeDatagram,
    /// The ladder's UDP rung: plain iroh on loopback, with round trips.
    LadderUdp,
    /// The ladder's `WebRTC` rung: str0m at both ends, with round trips.
    LadderWebRtc,
    /// The ladder's multihop rung over a direct underlay link.
    LadderMultihopDirect,
    /// The ladder's multihop rung through a third member.
    LadderMultihopThird,
    /// The ladder's relay rung: no UDP transport, a local relay between.
    LadderRelay,
}

const CELLS: [Cell; 14] = [
    Cell::HabilisNetworkChromeChrome,
    Cell::HabilisNetworkChromeNative,
    Cell::HabilisNetworkSafariNative,
    Cell::HabilisNetworkSafariChrome,
    Cell::HabilisNetworkNativeNative,
    Cell::HabilisNetworkNativeNativeWebRtc,
    Cell::IrohNativeNative,
    Cell::RawChromeChrome,
    Cell::RawChromeChromeDatagram,
    Cell::LadderUdp,
    Cell::LadderWebRtc,
    Cell::LadderMultihopDirect,
    Cell::LadderMultihopThird,
    Cell::LadderRelay,
];

impl Cell {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::HabilisNetworkChromeChrome => "habilis-network chrome-chrome",
            Self::HabilisNetworkChromeNative => "habilis-network chrome-native",
            Self::HabilisNetworkSafariNative => "habilis-network safari-native",
            Self::HabilisNetworkSafariChrome => "habilis-network safari-chrome",
            Self::HabilisNetworkNativeNative => "habilis-network native-native",
            Self::HabilisNetworkNativeNativeWebRtc => "habilis-network native-native (webrtc-only)",
            Self::IrohNativeNative => "iroh native-native",
            Self::RawChromeChrome => "webrtc chrome-chrome (raw, 64 KiB msgs)",
            Self::RawChromeChromeDatagram => "webrtc chrome-chrome (raw, 1200 B msgs)",
            Self::LadderUdp => "ladder udp",
            Self::LadderWebRtc => "ladder webrtc",
            Self::LadderMultihopDirect => "ladder multihop (direct)",
            Self::LadderMultihopThird => "ladder multihop (via third)",
            Self::LadderRelay => "ladder relay",
        }
    }
}

pub(crate) fn wanted(args: &Args) -> Vec<Cell> {
    CELLS
        .into_iter()
        .filter(|cell| selects(cell.label(), &args.only, &args.skip))
        .collect()
}

fn selects(label: &str, only: &[String], skip: &[String]) -> bool {
    let named = |filter: &String| label.contains(filter.as_str());
    (only.is_empty() || only.iter().any(named)) && !skip.iter().any(named)
}

pub(crate) fn run(args: &Args) -> TaskOutcome {
    if args.list {
        for cell in wanted(args) {
            output::verbatim(&format!("{:<36} would run", cell.label()));
        }
        return Ok(());
    }
    #[cfg(feature = "bench")]
    return run::run(args);
    #[cfg(not(feature = "bench"))]
    util::reexec_with_feature("bench", "the benchmark", true)
}

#[cfg(test)]
mod tests {
    use super::selects;

    fn filters(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn no_filter_selects_every_cell() {
        assert!(selects("ladder relay", &[], &[]));
    }

    #[test]
    fn a_repeated_only_selects_the_cells_of_any_filter() {
        let only = filters(&["ladder", "raw"]);
        assert!(selects("ladder relay", &only, &[]));
        assert!(selects("raw chrome-chrome", &only, &[]));
        assert!(!selects("iroh native-native", &only, &[]));
    }

    #[test]
    fn a_skip_removes_the_cells_that_it_names() {
        let skip = filters(&["safari", "raw"]);
        assert!(!selects("habilis-network safari-native", &[], &skip));
        assert!(!selects("raw chrome-chrome", &[], &skip));
        assert!(selects("ladder relay", &[], &skip));
    }

    #[test]
    fn a_skip_wins_over_an_only() {
        let only = filters(&["ladder"]);
        let skip = filters(&["relay"]);
        assert!(selects("ladder udp", &only, &skip));
        assert!(!selects("ladder relay", &only, &skip));
    }
}
