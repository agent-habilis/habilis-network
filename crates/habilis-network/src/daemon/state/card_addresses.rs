//! The addresses that an endpoint gave for itself.

use std::collections::BTreeSet;
use std::mem;

use iroh::{EndpointAddr, EndpointId, TransportAddr};

use crate::protocol::AuthorKey;

/// How many addresses of a kind this node keeps for 1 endpoint. iroh keeps as many for each Address
/// Lookup service, so all the addresses of an entry of the address book fit there. 32 is the number of
/// IP addresses that iroh takes from a remote for the traversal of a NAT.
const fn max_of_kind(address: &TransportAddr) -> usize {
    match address {
        TransportAddr::Ip(_) => 32,
        // The address of the `WebRTC` session goes into the entry apart from these.
        TransportAddr::Custom(_) => 7,
        TransportAddr::Relay(_) | _ => 8,
    }
}

/// A session of an endpoint, and the number and the address of its last `PeerInfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Card {
    signer: AuthorKey,
    number: u32,
    address: EndpointAddr,
}

/// How many sessions of 1 endpoint this node keeps the address of: the one that holds the endpoint, and 1 other. A
/// restart that keeps the key of the endpoint, on a clock that is behind, is not the holder until the old session is
/// silent, and its address is a path to it.
const MAX_CARDS: usize = 2;

/// The addresses that the `PeerInfo` frames of 1 endpoint gave. Each frame carries the proof of the key
/// of the endpoint, so each address is a word of the endpoint about itself, and a new word of a session
/// takes the place of its last one. The session counts its frames, and the count says which one is the last:
/// the mesh can bring them in another order.
///
/// [`ProvenEndpoints`](crate::transport::proven_endpoints::ProvenEndpoints) says which session holds the endpoint, and
/// that can change with no frame of the session. So nothing here says who the holder is: the caller names the one of now.
#[derive(Debug, Default, Clone)]
pub(crate) struct CardAddresses {
    /// 1 card for each session, the one of the last frame at the end.
    cards: Vec<Card>,
}

impl CardAddresses {
    /// Whether the session `signer` sent the `PeerInfo` with this `number` before the one that is kept. The
    /// same frame again is not late.
    pub(crate) fn is_late(&self, signer: AuthorKey, number: u32) -> bool {
        let mut kept = self.cards.iter();
        kept.any(|card| card.signer == signer && number < card.number)
    }

    /// Keep the `address` of the session `signer`, from its `PeerInfo` with this `number`, in place of its
    /// last one. A session that is new here takes the place of the oldest one that is not the `holder` of the endpoint.
    pub(crate) fn note(
        &mut self,
        signer: AuthorKey,
        number: u32,
        address: EndpointAddr,
        holder: Option<AuthorKey>,
    ) {
        self.cards.retain(|card| card.signer != signer);
        if self.cards.len() >= MAX_CARDS {
            let mut kept = self.cards.iter();
            let oldest = kept.position(|card| Some(card.signer) != holder);
            self.cards.remove(oldest.unwrap_or_default());
        }
        self.cards.push(Card {
            signer,
            number,
            address,
        });
    }

    /// The session `signer` ended. Its address goes if another session of the endpoint gave one, and the last address of
    /// an endpoint stays as long as the state of the endpoint. Says whether an address went.
    pub(crate) fn end_session(&mut self, signer: AuthorKey) -> bool {
        let before = self.cards.len();
        if before > 1 {
            self.cards.retain(|card| card.signer != signer);
        }
        self.cards.len() < before
    }

    /// The addresses, the one of the `holder` first.
    pub(crate) fn in_order(
        &self,
        holder: Option<AuthorKey>,
    ) -> impl Iterator<Item = &EndpointAddr> {
        let of_holder = move |card: &&Card| Some(card.signer) == holder;
        let first = self.cards.iter().filter(of_holder);
        let others = self.cards.iter().filter(move |card| !of_holder(card));
        first.chain(others).map(|card| &card.address)
    }
}

/// 1 address of `endpoint` from the addresses of `sources`, with at most [`max_of_kind`] addresses of
/// each kind. An address of a source goes in before the addresses of the sources after it.
pub(crate) fn joined<'a>(
    endpoint: EndpointId,
    sources: impl IntoIterator<Item = &'a EndpointAddr>,
) -> EndpointAddr {
    let mut addresses: BTreeSet<TransportAddr> = BTreeSet::new();
    let addresses_in_order = sources.into_iter().flat_map(|source| &source.addrs);
    for address in addresses_in_order {
        let same_kind =
            |known: &&TransportAddr| mem::discriminant(*known) == mem::discriminant(address);
        if addresses.iter().filter(same_kind).count() < max_of_kind(address) {
            addresses.insert(address.clone());
        }
    }
    EndpointAddr::from_parts(endpoint, addresses)
}

#[cfg(test)]
mod tests {
    use iroh::{EndpointAddr, RelayUrl};
    use std::net::{Ipv4Addr, SocketAddr};

    use super::{CardAddresses, joined};
    use crate::testing::{addresses_of_each_kind, endpoint_id, test_key};

    fn at(port: u16) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::LOCALHOST, port))
    }

    fn relay(number: u16) -> RelayUrl {
        let url = format!("https://relay{number}.example");
        url.parse().expect("a relay url")
    }

    /// An address with 1 IP address and 1 relay, both named by `number`.
    fn address(number: u16) -> EndpointAddr {
        EndpointAddr::new(endpoint_id(1))
            .with_ip_addr(at(number))
            .with_relay_url(relay(number))
    }

    /// Each row is a frame: its session, whether the session holds the endpoint, the number of its
    /// address. The last one says which addresses are kept, in order.
    #[test]
    fn a_session_has_1_address_and_only_the_holder_replaces_the_holder() {
        let _guard = ::habilis_network_test_tracing::init();
        let (old, new, older) = (test_key("old"), test_key("new"), test_key("older"));
        let mut cards = CardAddresses::default();
        let mut holder = None;
        let rows: [(_, bool, u16, &[u16]); 9] = [
            (old, true, 1, &[1]),
            (old, true, 1, &[1]),
            (old, true, 2, &[2]),
            // A restart whose clock is behind: the old session holds the endpoint for now.
            (new, false, 3, &[2, 3]),
            (new, false, 3, &[2, 3]),
            // The old session is silent, and the restart holds the endpoint. The address of the old one stays until
            // its session ends or another session needs its place.
            (new, true, 3, &[3, 2]),
            // Frames of older runs take 1 place beside the holder.
            (old, false, 2, &[3, 2]),
            (older, false, 4, &[3, 4]),
            (new, true, 5, &[5, 4]),
        ];
        for (index, row) in (0..).zip(rows) {
            let (signer, holds, number, kept) = row;
            holder = if holds { Some(signer) } else { holder };
            cards.note(signer, 1, address(number), holder);
            let kept: Vec<EndpointAddr> = kept.iter().copied().map(address).collect();
            assert!(
                cards.in_order(holder).eq(&kept),
                "row {index}: {cards:?} does not hold {kept:?}"
            );
        }
    }

    /// A frame is late against the last one of its own session only.
    #[test]
    fn a_frame_is_late_when_its_session_sent_a_later_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let (holder, other, stranger) = (test_key("holder"), test_key("other"), test_key("new"));
        let mut cards = CardAddresses::default();
        cards.note(holder, 3, address(1), Some(holder));
        cards.note(other, 7, address(2), Some(holder));
        let rows = [
            (holder, 2, true),
            (holder, 3, false),
            (holder, 4, false),
            (other, 6, true),
            (other, 7, false),
            (stranger, 1, false),
        ];
        for (signer, number, late) in rows {
            assert_eq!(
                cards.is_late(signer, number),
                late,
                "number {number} of {signer:?} against {cards:?}"
            );
        }
    }

    /// The addresses of the first source are all kept, whatever the other sources name.
    #[test]
    fn an_endpoint_has_a_max_of_addresses_of_each_kind_and_the_first_source_goes_first() {
        let _guard = ::habilis_network_test_tracing::init();
        let of_each_kind = |numbers| addresses_of_each_kind(endpoint_id(1), numbers);
        let (first, second) = (of_each_kind(5000..5005), of_each_kind(4000..4100));

        let kept = joined(endpoint_id(1), [&first, &second]);

        let ips = kept.ip_addrs().count();
        let relays = kept.relay_urls().count();
        let customs = kept.addrs.len() - ips - relays;
        assert_eq!([ips, relays, customs], [32, 8, 7], "[IP, relay, custom]");
        assert!(
            first.addrs.is_subset(&kept.addrs),
            "an address of the first source is gone: {kept:?}"
        );
    }
}
