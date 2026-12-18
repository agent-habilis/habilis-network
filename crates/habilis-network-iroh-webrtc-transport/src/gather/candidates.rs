/// The candidates in hand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Candidates {
    /// Host plus mDNS lines: Chrome obfuscates host candidates as mDNS `.local` names, so counting `host`
    /// alone would never see them.
    pub(crate) local: usize,
    /// Server-reflexive lines: the only rung that crosses a NAT when no TURN server is configured.
    pub(crate) srflx: usize,
}
