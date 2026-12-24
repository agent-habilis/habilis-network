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
    number: Option<u32>,
    address: EndpointAddr,
}

/// The addresses that the `PeerInfo` frames of 1 endpoint gave. Each frame carries the proof of the key
/// of the endpoint, so each address is a word of the endpoint about itself, and a new word of a session
/// takes the place of its last one. The session counts its frames, and the count says which one is the last:
/// the mesh can bring them in another order.
#[derive(Debug, Default, Clone)]
pub(crate) struct CardAddresses {
    /// The session that holds the endpoint in [`ProvenEndpoints`](crate::transport::proven_endpoints::ProvenEndpoints).
    holder: Option<Card>,
    /// 1 other session of the endpoint. A restart that keeps the key of the endpoint, on a clock that is
    /// behind, is not the holder until the old session is silent, and its address is a path to it. A
    /// frame of an older run comes here too, so it never replaces the address of the holder.
    other: Option<Card>,
}

impl CardAddresses {
    /// Whether the session `signer` sent the `PeerInfo` with this `number` before the one that is kept. The
    /// same frame again is not late, and neither is a frame with no number.
    pub(crate) fn is_late(&self, signer: AuthorKey, number: Option<u32>) -> bool {
        let mut kept = self.holder.iter().chain(&self.other);
        let kept = kept.find(|card| card.signer == signer);
        let kept = kept.and_then(|card| card.number);
        kept.zip(number).is_some_and(|(last, next)| next < last)
    }

    /// Keep the `address` of the session `signer`, from its `PeerInfo` with this `number`, in place of its
    /// last one. A frame with no number does not say that it is the last one, so its address goes beside the
    /// one that is kept. `holds` says whether the session holds the endpoint.
    pub(crate) fn note(
        &mut self,
        signer: AuthorKey,
        holds: bool,
        number: Option<u32>,
        address: EndpointAddr,
    ) {
        let of_signer = |card: &mut Card| card.signer == signer;
        let kept = self.holder.take_if(of_signer);
        let kept = kept.or_else(|| self.other.take_if(of_signer));
        // A node of a release up to 0.9.5 sends no number. This match goes with the next message version.
        let address = match kept {
            Some(last) if number.is_none() => joined(address.id, [&address, &last.address]),
            Some(_) | None => address,
        };
        let slot = if holds {
            &mut self.holder
        } else {
            &mut self.other
        };
        *slot = Some(Card {
            signer,
            number,
            address,
        });
    }

    /// The addresses, the one of the holder first.
    pub(crate) fn in_order(&self) -> impl Iterator<Item = &EndpointAddr> {
        self.holder
            .iter()
            .chain(&self.other)
            .map(|card| &card.address)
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
        let rows: [(_, bool, u16, &[u16]); 9] = [
            (old, true, 1, &[1]),
            (old, true, 1, &[1]),
            (old, true, 2, &[2]),
            // A restart whose clock is behind: the old session holds the endpoint for now.
            (new, false, 3, &[2, 3]),
            (new, false, 3, &[2, 3]),
            // The old session is silent, and the restart holds the endpoint.
            (new, true, 3, &[3]),
            // Frames of older runs take 1 place beside the holder.
            (old, false, 2, &[3, 2]),
            (older, false, 4, &[3, 4]),
            (new, true, 5, &[5, 4]),
        ];
        for (index, row) in (0..).zip(rows) {
            let (signer, holds, number, kept) = row;
            cards.note(signer, holds, Some(1), address(number));
            let kept: Vec<EndpointAddr> = kept.iter().copied().map(address).collect();
            assert!(
                cards.in_order().eq(&kept),
                "row {index}: {cards:?} does not hold {kept:?}"
            );
        }
    }

    /// A frame is late against the last one of its own session only. A frame with no number is never late,
    /// and nothing is late after it.
    #[test]
    fn a_frame_is_late_when_its_session_sent_a_later_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let (holder, other, stranger) = (test_key("holder"), test_key("other"), test_key("new"));
        let mut cards = CardAddresses::default();
        cards.note(holder, true, Some(3), address(1));
        cards.note(other, false, Some(7), address(2));
        let rows = [
            (holder, Some(2), true),
            (holder, Some(3), false),
            (holder, Some(4), false),
            (holder, None, false),
            (other, Some(6), true),
            (other, Some(7), false),
            (stranger, Some(1), false),
        ];
        for (signer, number, late) in rows {
            assert_eq!(
                cards.is_late(signer, number),
                late,
                "number {number:?} of {signer:?} against {cards:?}"
            );
        }

        cards.note(holder, true, None, address(1));

        assert!(
            !cards.is_late(holder, Some(1)),
            "a frame is late against a frame with no number: {cards:?}"
        );
    }

    /// The order of 2 frames with no number is not known, so the addresses of both are kept. A frame with a
    /// number takes their place.
    #[test]
    fn a_frame_with_no_number_does_not_replace_the_address_of_its_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let (session, other) = (test_key("session"), test_key("other"));
        let mut cards = CardAddresses::default();
        cards.note(other, false, None, address(9));
        let rows: [(Option<u32>, u16, &[u16]); 4] = [
            (None, 1, &[1]),
            (None, 2, &[1, 2]),
            (Some(1), 3, &[3]),
            (None, 4, &[3, 4]),
        ];
        for (number, told, kept) in rows {
            cards.note(session, true, number, address(told));
            let kept: Vec<EndpointAddr> = kept.iter().copied().map(address).collect();
            let kept = joined(endpoint_id(1), &kept);
            assert!(
                cards.in_order().eq([&kept, &address(9)]),
                "{cards:?} does not hold {kept:?} for the session after the frame {number:?}"
            );
        }
    }

    /// At the max of a kind the newest address goes in, and an older one stays out.
    #[test]
    fn the_newest_address_is_kept_among_frames_with_no_number() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut cards = CardAddresses::default();
        for told in 1..=40 {
            cards.note(test_key("session"), true, None, address(told));

            let entry = joined(endpoint_id(1), cards.in_order());
            assert!(
                address(told).addrs.is_subset(&entry.addrs),
                "the address of frame {told} is not in {entry:?}"
            );
            let ips = entry.ip_addrs().count();
            let relays = entry.relay_urls().count();
            let frames = usize::from(told);
            let max = [frames.min(32), frames.min(8)];
            assert_eq!([ips, relays], max, "[IP, relay] after frame {told}");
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
