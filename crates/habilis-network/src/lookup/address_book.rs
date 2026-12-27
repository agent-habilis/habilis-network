// Only the `host` loopback bind names a socket address; a browser has no IP
// stack to bind one on.

use iroh::address_lookup::memory::MemoryLookup;
use iroh::address_lookup::{AddressLookup, EndpointInfo, Error, Item};
use iroh::{Endpoint, EndpointAddr, EndpointId, TransportAddr};
use n0_future::boxed::BoxStream;
use n0_future::stream;

/// The address book of an endpoint: the addresses of its peers. [`address_book`] makes it, and [`add_peer_addr`] writes to it.
///
/// # Examples
///
/// ```
/// use habilis_network::net::AddressBook;
///
/// let book = AddressBook::default();
/// # let _ = book;
/// ```
#[derive(Debug, Clone, Default)]
pub struct AddressBook {
    peers: MemoryLookup,
}

impl AddressBook {
    /// What the book holds of `peer`.
    #[must_use]
    pub fn info_of(&self, peer: EndpointId) -> Option<EndpointInfo> {
        self.peers.get_endpoint_info(peer)
    }

    pub(crate) fn forget(&self, peer: EndpointId) {
        self.peers.remove_endpoint_info(peer);
    }
}

impl AddressLookup for AddressBook {
    fn resolve(&self, endpoint_id: EndpointId) -> Option<BoxStream<Result<Item, Error>>> {
        self.peers.resolve(endpoint_id)
    }
}

/// The address book of `endpoint`: one [`AddressBook`], added to the lookup services of the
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
#[must_use]
pub fn address_book(endpoint: &Endpoint) -> AddressBook {
    let book = AddressBook::default();
    add_lookup(endpoint, book.clone());
    book
}

/// Let the rendezvous endpoint of a node find peers in `book`, the address book of that node.
pub(crate) fn read_book_of_member(rendezvous: &Endpoint, book: &AddressBook) {
    add_lookup(rendezvous, BookOfMember(book.clone()));
}

/// The address book of a node, as its rendezvous endpoint reads it. A `WebRTC` session and a multihop route belong to
/// one endpoint, so their addresses in the book of the node are no addresses for its rendezvous.
#[derive(Debug)]
struct BookOfMember(AddressBook);

impl AddressLookup for BookOfMember {
    fn resolve(&self, endpoint_id: EndpointId) -> Option<BoxStream<Result<Item, Error>>> {
        let mut address = self.0.info_of(endpoint_id)?.into_endpoint_addr();
        address
            .addrs
            .retain(|known| !matches!(known, TransportAddr::Custom(_)));
        if address.is_empty() {
            return None;
        }
        let item = Item::new(EndpointInfo::from(address), MemoryLookup::PROVENANCE, None);
        Some(Box::pin(stream::once(Ok(item))))
    }
}

fn add_lookup(endpoint: &Endpoint, lookup: impl AddressLookup) {
    match endpoint.address_lookup() {
        Ok(services) => services.add(lookup),
        Err(error) => {
            tracing::warn!(target: "habilis_network::lookup", %error, "the endpoint has no lookup services for its address book");
        }
    }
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
pub fn add_peer_addr(book: &AddressBook, address: EndpointAddr) {
    let node = address.id.fmt_short();
    let ip_addrs: Vec<_> = address.ip_addrs().copied().collect();
    book.peers.add_endpoint_info(address);
    tracing::debug!(target: "habilis_network::lookup", %node, ?ip_addrs, "registered a direct peer address with the endpoint");
}

/// [`add_peer_addr`] for an identity that changes holder: the entry is replaced, not merged. A merge
/// keeps the address of every beacon that this process held under the id, and a dial to the id
/// then tries ports of beacons that are gone.
pub(crate) fn replace_peer_addr(book: &AddressBook, address: EndpointAddr) {
    let node = address.id.fmt_short();
    let ip_addrs: Vec<_> = address.ip_addrs().copied().collect();
    book.peers.set_endpoint_info(address);
    tracing::debug!(target: "habilis_network::lookup", %node, ?ip_addrs, "replaced the address of a peer in the endpoint's book");
}

#[cfg(test)]
mod tests {
    use iroh::address_lookup::AddressLookup as _;
    use iroh::{EndpointAddr, SecretKey, TransportAddr};
    use n0_future::{StreamExt as _, future};
    use std::collections::BTreeSet;
    use std::net::SocketAddr;

    use super as address_book;

    /// The rendezvous of a node gets the IP and relay addresses of a peer. A session and a route belong to the endpoint
    /// of the node, so it gets no address of them.
    #[test]
    fn the_rendezvous_gets_only_the_ip_and_relay_addresses_of_its_node() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = SecretKey::from_bytes(&[5; 32]).public();
        let direct = TransportAddr::Ip("192.0.2.1:4000".parse().expect("an address"));
        let relay = TransportAddr::Relay("https://relay.example".parse().expect("a relay"));
        let session =
            TransportAddr::Custom(habilis_network_iroh_webrtc_transport::custom_addr(peer));
        let route = TransportAddr::Custom((7_u64, &[1_u8][..]).into());
        let book = address_book::AddressBook::default();
        let addresses: [TransportAddr; 4] = [
            direct.clone(),
            relay.clone(),
            session.clone(),
            route.clone(),
        ];
        address_book::add_peer_addr(&book, EndpointAddr::from_parts(peer, addresses));

        let found = address_book::BookOfMember(book.clone())
            .resolve(peer)
            .expect("the peer has an address for the rendezvous");
        let first = future::block_on(async { { found }.next().await });
        let item = first.expect("one item").expect("an address");
        assert_eq!(
            item.into_endpoint_addr().addrs,
            BTreeSet::from([direct, relay]),
            "the rendezvous gets the IP and relay addresses only"
        );

        address_book::replace_peer_addr(&book, EndpointAddr::from_parts(peer, [session, route]));
        assert!(
            address_book::BookOfMember(book).resolve(peer).is_none(),
            "a peer with a session and a route only has no address for the rendezvous"
        );
    }

    /// An address that is added to the entry of an endpoint replaces none: the first address is still there.
    #[test]
    fn an_address_that_is_added_replaces_none() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = SecretKey::from_bytes(&[5; 32]).public();
        let first: SocketAddr = "192.0.2.1:4000".parse().expect("an address");
        let second: SocketAddr = "198.51.100.9:9".parse().expect("an address");
        let book = address_book::AddressBook::default();
        address_book::add_peer_addr(&book, EndpointAddr::new(peer).with_ip_addr(first));

        address_book::add_peer_addr(&book, EndpointAddr::new(peer).with_ip_addr(second));

        let known = book
            .info_of(peer)
            .expect("the book holds the endpoint")
            .into_endpoint_addr();
        let held: Vec<SocketAddr> = known.ip_addrs().copied().collect();
        assert!(
            held.contains(&first),
            "the second address replaced the first one: {held:?}"
        );
        assert!(
            held.contains(&second),
            "the second address is not in the book: {held:?}"
        );
    }
}
