/// When an endpoint that follows a relay list leaves its home relay. The code that builds the
/// endpoint says it, in its [`TransportHandles`]. It has no meaning for a list of fewer than 2
/// relays.
///
/// [`TransportHandles`]: super::TransportHandles
///
/// # Examples
///
/// An endpoint keeps its home by default, so that an address that was handed out stays true.
///
/// ```
/// use habilis_network::net::{HomePolicy, TransportHandles};
///
/// assert_eq!(TransportHandles::default().home, HomePolicy::KeepUntilFailed);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
#[non_exhaustive]
pub enum HomePolicy {
    /// Leave the home only when it failed. For an endpoint whose address is handed out once, as
    /// in a ticket: nobody tells the holder of that address that the home moved.
    #[default]
    KeepUntilFailed,
    /// Also move to a relay that is clearly faster. Only for an endpoint whose peers learn its new
    /// address, as the members of a mesh do.
    FollowFastest,
}
