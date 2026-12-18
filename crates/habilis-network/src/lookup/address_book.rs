// Only the `host` loopback bind names a socket address; a browser has no IP
// stack to bind one on.

use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr};

/// The address book of `endpoint`: one `MemoryLookup`, added to the lookup services of the
/// endpoint. Call it once per endpoint, where the endpoint is built, and keep the book with the
/// endpoint. [`add_peer_addr`] is the one writer of the book. The addresses of the peers change
/// (a home relay comes late, an interface changes) and are told again, so a lookup per call would
/// add one service to the endpoint for each of them.
///
/// An endpoint that exposes no lookup services gets a book that nothing reads.
///
/// # Examples
///
/// It makes the address book of an endpoint, which keeps the addresses of its peers. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::iroh::Endpoint;
/// use habilis_network::net::address_book;
///
/// # fn demo(endpoint: &Endpoint) {
/// let _book = address_book(endpoint);
/// # }
/// ```
pub fn address_book(endpoint: &Endpoint) -> MemoryLookup {
    let book = MemoryLookup::new();
    match endpoint.address_lookup() {
        Ok(services) => services.add(book.clone()),
        Err(error) => {
            tracing::warn!(target: "habilis_network::lookup", %error, "the endpoint has no lookup services for its address book");
        }
    }
    book
}

/// Register a peer's address in the address book of the endpoint, so that the endpoint can
/// connect to it by its id. The book is made by [`address_book`].
///
/// # Examples
///
/// It adds the addresses of a peer to the address book, so the endpoint can dial it. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::iroh::{Endpoint, EndpointAddr};
/// use habilis_network::net::{add_peer_addr, address_book};
///
/// # fn demo(endpoint: &Endpoint, address: EndpointAddr) {
/// let book = address_book(endpoint);
/// add_peer_addr(&book, address);
/// # }
/// ```
pub fn add_peer_addr(book: &MemoryLookup, address: EndpointAddr) {
    let node = address.id.fmt_short();
    let ip_addrs: Vec<_> = address.ip_addrs().copied().collect();
    book.add_endpoint_info(address);
    tracing::debug!(target: "habilis_network::lookup", %node, ?ip_addrs, "registered a direct peer address with the endpoint");
}

/// [`add_peer_addr`] for an identity that changes holder: the entry is replaced, not merged. A merge
/// keeps the address of every beacon that this process held under the id, and a dial to the id
/// then tries ports of beacons that are gone.
pub(crate) fn replace_peer_addr(book: &MemoryLookup, address: EndpointAddr) {
    let node = address.id.fmt_short();
    let ip_addrs: Vec<_> = address.ip_addrs().copied().collect();
    book.set_endpoint_info(address);
    tracing::debug!(target: "habilis_network::lookup", %node, ?ip_addrs, "replaced the address of a peer in the endpoint's book");
}

#[cfg(test)]
mod tests {
    use iroh::address_lookup::memory::MemoryLookup;
    use iroh::{EndpointAddr, SecretKey};
    use std::net::SocketAddr;

    use super as address_book;

    /// An address that a `PeerInfo` names for an endpoint, before its proof is checked, is added to the addresses that the
    /// book holds for it, and replaces none: the address of the endpoint is still there, and the claim costs a dial at
    /// most.
    #[test]
    fn an_address_that_a_peer_info_names_is_merged_with_the_victims_and_replaces_none() {
        let _guard = ::habilis_network_test_tracing::init();
        let victim = SecretKey::from_bytes(&[5; 32]).public();
        let real: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
        let claimed: SocketAddr = "198.51.100.9:9".parse().expect("an address");
        let book = MemoryLookup::new();
        address_book::add_peer_addr(&book, EndpointAddr::new(victim).with_ip_addr(real));

        address_book::add_peer_addr(&book, EndpointAddr::new(victim).with_ip_addr(claimed));

        let known = book
            .get_endpoint_info(victim)
            .expect("the book holds the endpoint")
            .into_endpoint_addr();
        let held: Vec<SocketAddr> = known.ip_addrs().copied().collect();
        assert!(
            held.contains(&real),
            "a claimed address replaced the real one: {held:?}"
        );
        assert!(
            held.contains(&claimed),
            "the claimed address is a dial path: {held:?}"
        );
    }
}
