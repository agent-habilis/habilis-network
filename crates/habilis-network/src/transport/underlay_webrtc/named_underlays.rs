//! The underlay id that each member named last.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use iroh::{EndpointAddr, EndpointId};

/// The underlay id that each member named last in its link vector, by member id. A vector expires when no newer one
/// arrives, and its member can still be there. So what the rounds with an underlay left goes with the member, and not
/// with the vector.
#[derive(Debug, Clone, Default)]
// the map is shared by the clones of the leg
pub(crate) struct NamedUnderlays(Arc<Mutex<HashMap<EndpointId, EndpointId>>>);

impl NamedUnderlays {
    /// Take in what the vectors in `neighbors` name now, and drop each member that `members` does not hold. Gives the
    /// underlay ids of the members that stay.
    pub(super) fn refresh(
        &self,
        neighbors: &[(EndpointId, EndpointAddr)],
        members: &HashSet<EndpointId>,
    ) -> HashSet<EndpointId> {
        let mut named = self.0.lock().expect("named underlays poisoned");
        let now = neighbors.iter();
        named.extend(now.map(|(member, address)| (*member, address.id)));
        named.retain(|member, _| members.contains(member));
        named.values().copied().collect()
    }
}
