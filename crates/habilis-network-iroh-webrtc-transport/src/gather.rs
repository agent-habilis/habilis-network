//! The pure half of the browser's wait for ICE gathering: when the candidates in hand are enough.

/// How long gathering may stay quiet — no new candidate line — before the set in hand is taken as
/// complete enough. One srflx (when servers are configured) plus one host/mdns candidate is all a connect
/// needs; the quiet period lets a second prompt server still get its candidate in.
pub(crate) const ICE_QUIET_MS: f64 = 400.0;

/// The candidates in hand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Candidates {
    /// Host plus mDNS lines: Chrome obfuscates host candidates as mDNS `.local` names, so counting `host`
    /// alone would never see them.
    pub(crate) local: usize,
    /// Server-reflexive lines: the only rung that crosses a NAT when no TURN server is configured.
    pub(crate) srflx: usize,
}

/// What a connect needs of the candidates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Expects {
    /// STUN servers are configured, so a server-reflexive candidate can come and is waited for.
    Srflx,
    /// No STUN server is configured: srflx can never arrive, so it is waived.
    HostOnly,
}

/// What the wait does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GatherStep {
    /// The candidates in hand are enough: stop gathering.
    Done,
    /// Keep polling.
    Poll,
}

/// Whether the candidates in hand, quiet for `quiet_ms` on a monotonic clock, are enough to stop gathering
/// early: a local candidate, a srflx one when the servers can give one, and a quiet period.
pub(crate) fn gather_step(found: Candidates, quiet_ms: f64, expects: Expects) -> GatherStep {
    let reflexive = found.srflx >= 1 || expects == Expects::HostOnly;
    if found.local >= 1 && reflexive && quiet_ms >= ICE_QUIET_MS {
        GatherStep::Done
    } else {
        GatherStep::Poll
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{Candidates, Expects, GatherStep, ICE_QUIET_MS, gather_step};

    const QUIET: f64 = ICE_QUIET_MS;

    fn step(local: usize, srflx: usize, quiet_ms: f64, expects: Expects) -> GatherStep {
        gather_step(Candidates { local, srflx }, quiet_ms, expects)
    }

    #[test]
    fn no_candidates_never_settles() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            step(0, 0, QUIET * 100.0, Expects::Srflx),
            GatherStep::Poll,
            "with a srflx wait"
        );
        assert_eq!(
            step(0, 0, QUIET * 100.0, Expects::HostOnly),
            GatherStep::Poll,
            "without one"
        );
    }

    #[test]
    fn srflx_is_required_when_stun_servers_are_configured_and_waived_without() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            step(2, 0, QUIET, Expects::Srflx),
            GatherStep::Poll,
            "host only, srflx is the only NAT rung"
        );
        assert_eq!(
            step(2, 1, QUIET, Expects::Srflx),
            GatherStep::Done,
            "one srflx settles"
        );
        assert_eq!(
            step(1, 0, QUIET, Expects::HostOnly),
            GatherStep::Done,
            "waived without servers"
        );
    }

    #[test]
    fn a_fresh_candidate_resets_the_quiet_period_and_srflx_alone_is_not_enough() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            step(1, 1, QUIET - 1.0, Expects::Srflx),
            GatherStep::Poll,
            "not quiet long enough"
        );
        assert_eq!(
            step(1, 1, QUIET, Expects::Srflx),
            GatherStep::Done,
            "quiet long enough"
        );
        assert_eq!(
            step(0, 1, QUIET, Expects::Srflx),
            GatherStep::Poll,
            "no local candidate yet"
        );
    }
}
