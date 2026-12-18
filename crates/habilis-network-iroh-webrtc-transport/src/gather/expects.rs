/// What a connect needs of the candidates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Expects {
    /// STUN servers are configured, so a server-reflexive candidate can come and is waited for.
    Srflx,
    /// No STUN server is configured: srflx can never arrive, so it is waived.
    HostOnly,
}
