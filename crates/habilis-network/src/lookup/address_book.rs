// Only the `host` loopback bind names a socket address; a browser has no IP
// stack to bind one on.

use iroh::address_lookup::memory::MemoryLookup;
use iroh::address_lookup::{AddressLookup, EndpointInfo, Error, Item};
use iroh::{Endpoint, EndpointAddr, EndpointId, TransportAddr};
use n0_future::boxed::BoxStream;
use n0_future::{StreamExt as _, stream, time};
use std::time::Duration;
use tokio::sync::watch;

use crate::transport::DIAL_TIMEOUT;

/// How long a dial by id waits for the address of a peer that the book does not hold. It ends before a unicast dial
/// does, so that a send to a peer with no address says that there is none, and not that it timed out. Another lookup of
/// the endpoint can hold the dial longer.
const ADDRESS_WAIT: Duration = DIAL_TIMEOUT.saturating_sub(Duration::from_millis(250));

/// The address book of an endpoint: the addresses of its peers. [`address_book`] makes it, and [`add_peer_addr`] writes to it.
///
/// A member learns the id of a peer from the gossip before the card of the peer tells its address. So a dial to a peer
/// that has no address in the book waits for one, and the write of the address wakes it.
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
    /// Rings when an address is written.
    written: watch::Sender<()>,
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

    /// The addresses of `peer` that are `usable`, as soon as the book holds one. The stream ends with none after
    /// [`ADDRESS_WAIT`].
    fn addresses_of(
        &self,
        peer: EndpointId,
        usable: fn(&TransportAddr) -> bool,
    ) -> BoxStream<Result<Item, Error>> {
        let peers = self.peers.clone();
        let mut written = self.written.subscribe();
        let told = async move {
            loop {
                if let Some(known) = peers.get_endpoint_info(peer) {
                    let mut address = known.into_endpoint_addr();
                    address.addrs.retain(usable);
                    if !address.is_empty() {
                        let info = EndpointInfo::from(address);
                        return Some(Item::new(info, MemoryLookup::PROVENANCE, None));
                    }
                }
                written.changed().await.ok()?;
            }
        };
        let first = stream::once_future(time::timeout(ADDRESS_WAIT, told));
        Box::pin(first.filter_map(|item| item.ok().flatten().map(Ok)))
    }
}

impl AddressLookup for AddressBook {
    fn resolve(&self, endpoint_id: EndpointId) -> Option<BoxStream<Result<Item, Error>>> {
        Some(self.addresses_of(endpoint_id, |_any| true))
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
        let is_of_the_node = |known: &TransportAddr| !matches!(known, TransportAddr::Custom(_));
        Some(self.0.addresses_of(endpoint_id, is_of_the_node))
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
    book.written.send_replace(());
    tracing::debug!(target: "habilis_network::lookup", %node, ?ip_addrs, "registered a direct peer address with the endpoint");
}

/// [`add_peer_addr`] for an identity that changes holder: the entry is replaced, not merged. A merge
/// keeps the address of every beacon that this process held under the id, and a dial to the id
/// then tries ports of beacons that are gone.
pub(crate) fn replace_peer_addr(book: &AddressBook, address: EndpointAddr) {
    let node = address.id.fmt_short();
    let ip_addrs: Vec<_> = address.ip_addrs().copied().collect();
    book.peers.set_endpoint_info(address);
    book.written.send_replace(());
    tracing::debug!(target: "habilis_network::lookup", %node, ?ip_addrs, "replaced the address of a peer in the endpoint's book");
}

#[cfg(test)]
mod tests {
    use iroh::address_lookup::{AddressLookup, Error, Item};
    use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey, TransportAddr};
    use n0_future::boxed::BoxStream;
    use n0_future::task::{self, AbortOnDropHandle};
    use n0_future::{StreamExt as _, future, stream, time};
    use std::collections::BTreeSet;
    use std::net::SocketAddr;
    use std::time::Duration;

    use super as address_book;
    use crate::lookup;
    use crate::protocol::meshes::LookupOpts;

    /// The rendezvous of a node gets the IP and relay addresses of a peer. A session and a route belong to the endpoint
    /// of the node, so it gets no address of them.
    #[tokio::test(start_paused = true)]
    async fn the_rendezvous_gets_only_the_ip_and_relay_addresses_of_its_node() {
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

        let mut found = address_book::BookOfMember(book.clone())
            .resolve(peer)
            .expect("the peer has an address for the rendezvous");
        let first = found.next().await;
        let item = first.expect("one item").expect("an address");
        assert_eq!(
            item.into_endpoint_addr().addrs,
            BTreeSet::from([direct, relay]),
            "the rendezvous gets the IP and relay addresses only"
        );

        address_book::replace_peer_addr(&book, EndpointAddr::from_parts(peer, [session, route]));
        let mut none = address_book::BookOfMember(book)
            .resolve(peer)
            .expect("the rendezvous waits for an address");
        assert!(
            none.next().await.is_none(),
            "a peer with a session and a route only has no address for the rendezvous"
        );
    }

    const ALPN: &[u8] = b"habilis-test/late-address/1";

    /// An endpoint on loopback that takes [`ALPN`], closed at the end of the test.
    async fn loopback_endpoint() -> Endpoint {
        let endpoint = lookup::build_endpoint(
            &LookupOpts::loopback(),
            None,
            None,
            vec![ALPN.to_vec()],
            lookup::TransportHandles::default(),
        )
        .await
        .expect("a loopback endpoint");
        let closer = endpoint.clone();
        habilis_network_test_tracing::at_end(async move { closer.close().await });
        endpoint
    }

    /// A lookup that stays open and gives nothing, as the one of mDNS does for a peer that it does not hear.
    #[derive(Debug)]
    struct OpenLookup;

    impl AddressLookup for OpenLookup {
        fn resolve(&self, _peer: EndpointId) -> Option<BoxStream<Result<Item, Error>>> {
            Some(Box::pin(stream::pending()))
        }
    }

    /// How a dial ends that starts before the address of its peer is in the book. A member learns the id of a new member
    /// from the gossip, and its address a moment later from its card. `prepare` sets the other lookups of the dialer.
    async fn dial_before_the_address(prepare: impl FnOnce(&Endpoint)) -> Result<(), String> {
        let (dialer, peer) = (loopback_endpoint().await, loopback_endpoint().await);
        prepare(&dialer);
        let accepts = peer.clone();
        let _accepted = AbortOnDropHandle::new(task::spawn(async move {
            let incoming = accepts.accept().await.expect("a dial comes");
            incoming.await.expect("the handshake ends").closed().await;
        }));
        let book = address_book::address_book(&dialer);

        let dial = time::timeout(Duration::from_secs(2), dialer.connect(peer.id(), ALPN));
        let card = async {
            time::sleep(Duration::from_millis(300)).await;
            address_book::add_peer_addr(&book, peer.addr());
        };
        let (connected, ()) = future::zip(dial, card).await;
        match connected {
            Ok(Ok(_connection)) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_elapsed) => Err("the dial still waits".to_owned()),
        }
    }

    /// **A dial that starts before the address of its peer is known connects when the book gets the address.**
    #[test]
    fn a_dial_connects_when_the_address_of_its_peer_comes() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ended = dial_before_the_address(|_dialer| {}).await;
            assert_eq!(ended, Ok(()), "a dial with the book alone");
        });
    }

    /// The write of the book alone is enough, also when another lookup of the endpoint is open.
    #[test]
    fn a_dial_beside_an_open_lookup_connects_when_the_address_of_its_peer_comes() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ended = dial_before_the_address(|dialer| {
                address_book::add_lookup(dialer, OpenLookup);
            })
            .await;
            assert_eq!(ended, Ok(()), "a dial beside an open lookup");
        });
    }

    /// A dial to a peer that stays unknown ends after the wait, before the limit of a unicast dial.
    #[tokio::test(start_paused = true)]
    async fn the_wait_for_an_address_ends_before_a_unicast_dial_does() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = address_book::AddressBook::default();
        let other = SecretKey::from_bytes(&[6; 32]).public();
        let mut waits = book
            .resolve(SecretKey::from_bytes(&[5; 32]).public())
            .expect("the dial waits");
        address_book::add_peer_addr(
            &book,
            EndpointAddr::new(other).with_ip_addr(SocketAddr::from(([192, 0, 2, 1], 4000))),
        );

        let started = time::Instant::now();
        assert!(waits.next().await.is_none(), "nobody told an address");
        assert_eq!(started.elapsed(), address_book::ADDRESS_WAIT, "the wait");
        assert!(
            address_book::ADDRESS_WAIT < address_book::DIAL_TIMEOUT,
            "with no other lookup open, a send to a peer with no address says that there is none"
        );
        drop(waits);
        assert_eq!(
            book.written.receiver_count(),
            0,
            "a wait that ended is gone"
        );
    }

    /// A dial that goes away takes its wait with it.
    #[test]
    fn a_dial_that_is_dropped_leaves_no_wait() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dialer = loopback_endpoint().await;
            let book = address_book::address_book(&dialer);
            let unknown = SecretKey::from_bytes(&[5; 32]).public();

            let dial = time::timeout(Duration::from_millis(200), dialer.connect(unknown, ALPN));
            assert!(dial.await.is_err(), "the dial waits for an address");
            assert_eq!(
                book.written.receiver_count(),
                1,
                "the dial waits in the book"
            );
            dialer.close().await;

            let gone = async {
                while book.written.receiver_count() > 0 {
                    time::sleep(Duration::from_millis(10)).await;
                }
            };
            // Less than the rest of the wait, so that a wait that ends by itself comes too late.
            let ended = time::timeout(address_book::ADDRESS_WAIT / 2, gone).await;
            assert!(ended.is_ok(), "a wait outlives the dial and its endpoint");
        });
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
