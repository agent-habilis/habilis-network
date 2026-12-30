//! The three pieces that the habilis-network iroh crates need and no one of them can host.
//!
//! `habilis-network-iroh-webrtc-transport` and `habilis-network-iroh-multihop-transport` are
//! deliberately standalone: neither depends on the other, and neither depends
//! on `habilis-network-util` — so a shared helper has nowhere else to live.
//!
//! That is the whole justification for a crate this small. Unlike the two
//! crates recently folded back into `habilis-network-protocol`, this one is not
//! isolating a dependency it could have inherited; it exists because there is
//! no other sharing point between otherwise-independent crates. It adds no
//! external dependency — `iroh` is already in the manifest of each of them.
//!
//! The third piece is [`loopback()`], which binds the endpoint of a builder to this host only. The
//! engine uses it for a mesh that looks up nothing outside the host, and the tests of every crate use
//! it so that no test endpoint listens on the network. It lives here for the same reason as the other
//! two: the crates that build endpoints share no other crate.
//!
//! # Example
//!
//! ```
//! use habilis_network_iroh_transport_util::split_segments;
//!
//! let segments: Vec<&[u8]> = split_segments(b"abcdef", Some(4)).collect();
//! assert_eq!(segments, [&b"abcd"[..], &b"ef"[..]], "the last segment holds the rest");
//! ```

#![cfg_attr(target_family = "wasm", deny(clippy::disallowed_methods))]

// A browser has no IP stack to bind a socket on.
#[cfg(not(target_family = "wasm"))]
mod loopback;
mod pin_set;
mod protocol_set;
mod rung;
#[cfg(test)]
mod test_path;

#[cfg(not(target_family = "wasm"))]
pub use loopback::loopback;
pub use pin_set::{climb_pinned, is_pinned, multihop_remote_of, pin, pin_allows, pinned_in, unpin};
pub use protocol_set::ProtocolSet;

pub use rung::{
    Candidate, MULTIHOP_TRANSPORT_ID, Rung, WEBRTC_TRANSPORT_ID, best_of, blocked, climb,
    custom_rung, datagrams, expected_rung, ip_remote, remote_id, remote_id_of, rung_of,
    split_segments,
};
#[cfg(feature = "test-hooks")]
pub use rung::{
    block_rung, block_rung_to, block_udp_paths, block_udp_to, cut_udp_to, is_blocked,
    is_blocked_to, restore_udp_to,
};
#[cfg(not(feature = "test-hooks"))]
pub use rung::{is_blocked, is_blocked_to};

#[cfg(test)]
mod wire_vectors;

#[cfg(test)]
mod tests {
    use super::{
        MULTIHOP_TRANSPORT_ID, Rung, WEBRTC_TRANSPORT_ID, custom_rung, expected_rung, remote_id_of,
        split_segments,
    };
    #[cfg(feature = "test-hooks")]
    use super::{
        block_rung, block_rung_to, block_udp_to, cut_udp_to, is_blocked, is_blocked_to,
        restore_udp_to,
    };
    use iroh::endpoint::transports::Addr;

    use std::net;
    #[test]
    fn the_ladder_runs_from_udp_to_the_relay() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            Rung::LADDER.is_sorted(),
            "the declaration order is the ladder"
        );
        assert!(
            Rung::Udp < Rung::WebRtc,
            "the udp rung sits before the webrtc rung"
        );
        assert!(Rung::WebRtc < Rung::Multihop, "multihop is below WebRTC");
        assert!(Rung::Multihop < Rung::Relay, "the relay is below multihop");
        assert!(Rung::Relay < Rung::Other, "a foreign transport is last");
    }

    /// The pure ladder: over every set of allowed rungs and every set of
    /// available ones, the node stands on the best rung in both. The order is
    /// written out here and not read from `LADDER`, so that a rung missing from
    /// `LADDER` fails this test.
    #[test]
    fn the_expected_rung_is_the_best_rung_that_is_allowed_and_available() {
        const ORDER: [Rung; 5] = [
            Rung::Udp,
            Rung::WebRtc,
            Rung::Multihop,
            Rung::Relay,
            Rung::Other,
        ];
        let set = |mask: u8| move |rung: Rung| mask >> (rung as u8) & 1 == 1;
        for allowed in 0..32u8 {
            for available in 0..32u8 {
                let expected = ORDER
                    .into_iter()
                    .find(|&rung| set(allowed)(rung) && set(available)(rung));
                assert_eq!(
                    expected_rung(set(allowed), set(available)),
                    expected,
                    "allowed {allowed:#08b}, available {available:#08b}"
                );
            }
        }

        let _guard = ::habilis_network_test_tracing::init();
    }

    /// One function names the rung of a custom transport id, for every selector.
    #[test]
    fn a_custom_transport_id_names_its_rung() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            custom_rung(WEBRTC_TRANSPORT_ID),
            Rung::WebRtc,
            "the webrtc transport id names the webrtc rung"
        );
        assert_eq!(
            custom_rung(MULTIHOP_TRANSPORT_ID),
            Rung::Multihop,
            "the multihop transport id names the multihop rung"
        );
        assert_eq!(custom_rung(0x1234), Rung::Other, "a foreign id is last");
    }

    #[test]
    fn the_expected_rung_reads_as_the_ladder_does() {
        let _guard = ::habilis_network_test_tracing::init();
        let all = |_: Rung| true;
        let only = |rungs: &'static [Rung]| move |rung: Rung| rungs.contains(&rung);
        assert_eq!(
            expected_rung(all, only(&[Rung::Relay, Rung::Udp])),
            Some(Rung::Udp),
            "the expected rung is the relay when the relay is the only usable rung"
        );
        assert_eq!(
            expected_rung(all, only(&[Rung::Relay, Rung::Multihop])),
            Some(Rung::Multihop),
            "the expected rung is the relay when all rungs are usable"
        );
        // A rung that policy does not allow is passed over, however good.
        assert_eq!(
            expected_rung(
                only(&[Rung::Multihop, Rung::Relay]),
                only(&[Rung::Udp, Rung::WebRtc, Rung::Relay])
            ),
            Some(Rung::Relay),
            "the expected rung is multihop when only multihop is usable"
        );
        assert_eq!(
            expected_rung(all, |_| false),
            None,
            "no rung is expected when none is usable"
        );
        assert_eq!(
            expected_rung(|_| false, all),
            None,
            "no rung is expected when none is allowed"
        );
    }

    /// A relay path and a `WebRTC` path name the endpoint they lead to in their
    /// address; a UDP path and the custom path of another transport do not.
    #[test]
    fn a_relay_or_webrtc_path_names_its_remote_and_no_other_does() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = iroh::SecretKey::from_bytes(&[31; 32]).public();
        let relay: iroh::RelayUrl = "https://relay.example".parse().expect("a relay url");
        assert_eq!(
            remote_id_of(&Addr::Relay(relay, id)),
            Some(id),
            "a relay path names its remote"
        );
        let webrtc = iroh_base::CustomAddr::from_parts(WEBRTC_TRANSPORT_ID, id.as_bytes());
        assert_eq!(
            remote_id_of(&Addr::Custom(webrtc)),
            Some(id),
            "a custom webrtc path names its remote"
        );
        let foreign = iroh_base::CustomAddr::from_parts(0x1234, id.as_bytes());
        assert_eq!(
            remote_id_of(&Addr::Custom(foreign)),
            None,
            "a custom multihop path names its remote"
        );
        let ip = net::SocketAddr::from(([127, 0, 0, 1], 4000));
        assert_eq!(
            remote_id_of(&Addr::Ip(ip)),
            None,
            "a udp path names no remote"
        );
    }

    /// A cut port is taken from every endpoint but the exempt ones, until it is restored.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_cut_takes_a_port_from_every_endpoint_but_the_exempt_one() {
        let _guard = ::habilis_network_test_tracing::init();
        // Ports that no other test of the process cuts or blocks.
        let (cut, other) = (4101, 4102);
        let at = |port| Some(net::SocketAddr::from(([127, 0, 0, 1], port)));
        let (keeper, later) = (node(35), node(36));
        cut_udp_to(&[cut], [keeper]);
        assert!(is_blocked(later, Rung::Udp, at(cut)), "the cut port");
        assert!(!is_blocked(keeper, Rung::Udp, at(cut)), "the exempt one");
        assert!(!is_blocked(later, Rung::Udp, at(other)), "another port");
        assert!(!is_blocked(later, Rung::Relay, at(cut)), "another rung");
        restore_udp_to(&[cut]);
        assert!(!is_blocked(later, Rung::Udp, at(cut)), "the cut ended");
    }

    /// The relay rung can be taken from one remote: the block reads the endpoint id
    /// that the relay address names.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_relay_block_takes_the_relay_rung_to_one_remote_only() {
        let _guard = ::habilis_network_test_tracing::init();
        let (local, remote, other) = (node(32), node(33), node(34));
        let relay: iroh::RelayUrl = "https://relay.example".parse().expect("a relay url");
        let to = |id| remote_id_of(&Addr::Relay(relay.clone(), id));
        block_rung_to(local, Rung::Relay, remote, true);
        assert!(
            is_blocked_to(local, Rung::Relay, None, to(remote)),
            "a relay block takes the relay rung to one remote"
        );
        assert!(
            !is_blocked_to(local, Rung::Relay, None, to(other)),
            "another remote"
        );
        assert!(
            !is_blocked_to(local, Rung::Udp, None, to(remote)),
            "another rung"
        );
        block_rung_to(local, Rung::Relay, remote, false);
        assert!(
            !is_blocked_to(local, Rung::Relay, None, to(remote)),
            "a relay block leaves the relay rung to other remotes"
        );
    }

    #[cfg(feature = "test-hooks")]
    fn node(seed: u8) -> iroh::EndpointId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    /// A block on UDP ports of one node leaves the others alone, whatever rung or
    /// port they ask about.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn an_udp_port_block_takes_one_port_of_the_udp_rung_from_one_node() {
        let _guard = ::habilis_network_test_tracing::init();
        let (blocked, other) = (node(11), node(12));
        let at = |port: u16| Some(net::SocketAddr::from(([127, 0, 0, 1], port)));
        block_udp_to(blocked, [4000, 4001]);
        assert!(
            is_blocked(blocked, Rung::Udp, at(4000)),
            "a udp port block takes one port of the udp rung"
        );
        assert!(
            is_blocked(blocked, Rung::Udp, at(4001)),
            "a udp port block takes that port from the node"
        );
        assert!(!is_blocked(blocked, Rung::Udp, at(4002)), "another port");
        assert!(!is_blocked(other, Rung::Udp, at(4000)), "another node");
        assert!(!is_blocked(blocked, Rung::Relay, None), "another rung");
        block_udp_to(blocked, []);
        assert!(
            !is_blocked(blocked, Rung::Udp, at(4000)),
            "an empty set clears"
        );
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_rung_block_takes_one_whole_rung_from_one_node() {
        let _guard = ::habilis_network_test_tracing::init();
        let (blocked, other) = (node(13), node(14));
        block_rung(blocked, Rung::Multihop, true);
        assert!(
            is_blocked(blocked, Rung::Multihop, None),
            "a rung block takes the whole multihop rung from the node"
        );
        assert!(!is_blocked(blocked, Rung::WebRtc, None), "another rung");
        assert!(!is_blocked(other, Rung::Multihop, None), "another node");
        block_rung(blocked, Rung::Multihop, false);
        assert!(
            !is_blocked(blocked, Rung::Multihop, None),
            "a rung block leaves other rungs alone"
        );
    }

    /// A block of one remote takes the `WebRTC` rung from one remote only: another
    /// remote, another node, another rung and a path with no remote id are not
    /// touched.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_remote_block_takes_a_rung_from_one_remote_only() {
        let _guard = ::habilis_network_test_tracing::init();
        let (local, other_node) = (node(15), node(16));
        let (cut, kept) = (node(17), node(18));
        block_rung_to(local, Rung::WebRtc, cut, true);
        assert!(
            is_blocked_to(local, Rung::WebRtc, None, Some(cut)),
            "a remote block takes the webrtc rung from one remote"
        );
        assert!(
            !is_blocked_to(local, Rung::WebRtc, None, Some(kept)),
            "another remote"
        );
        assert!(
            !is_blocked_to(other_node, Rung::WebRtc, None, Some(cut)),
            "another node"
        );
        assert!(
            !is_blocked_to(local, Rung::Multihop, None, Some(cut)),
            "another rung"
        );
        assert!(
            !is_blocked_to(local, Rung::WebRtc, None, None),
            "a path that names no remote"
        );
        assert!(
            !is_blocked(local, Rung::WebRtc, None),
            "is_blocked reads no remote block"
        );
        block_rung_to(local, Rung::WebRtc, cut, false);
        assert!(
            !is_blocked_to(local, Rung::WebRtc, None, Some(cut)),
            "a remote block leaves the webrtc rung to other remotes"
        );
    }

    /// A block of the whole rung still takes it from every remote.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_whole_rung_block_still_takes_the_rung_from_every_remote() {
        let _guard = ::habilis_network_test_tracing::init();
        let (local, remote) = (node(19), node(20));
        block_rung(local, Rung::WebRtc, true);
        assert!(
            is_blocked_to(local, Rung::WebRtc, None, Some(remote)),
            "a whole rung block takes the rung from every remote"
        );
        block_rung(local, Rung::WebRtc, false);
        assert!(
            !is_blocked_to(local, Rung::WebRtc, None, Some(remote)),
            "a whole rung block leaves other rungs alone"
        );
    }

    /// The property the three copies disagreed on.
    #[test]
    fn an_empty_transmit_still_yields_one_datagram() {
        let _guard = ::habilis_network_test_tracing::init();
        let out: Vec<&[u8]> = split_segments(&[], None).collect();
        assert_eq!(out.len(), 1, "a keep-alive must not be dropped");
        assert!(
            out[0].is_empty(),
            "an empty transmit still yields one datagram"
        );
    }

    #[test]
    fn a_batched_transmit_splits_on_the_segment_size() {
        let _guard = ::habilis_network_test_tracing::init();
        let out: Vec<&[u8]> = split_segments(&[1, 2, 3, 4, 5], Some(2)).collect();
        assert_eq!(
            out,
            vec![&[1u8, 2][..], &[3, 4][..], &[5][..]],
            "a batched transmit splits on the segment size"
        );
    }

    #[test]
    fn an_unbatched_transmit_is_one_datagram() {
        let _guard = ::habilis_network_test_tracing::init();
        let out: Vec<&[u8]> = split_segments(&[1, 2, 3], None).collect();
        assert_eq!(
            out,
            vec![&[1u8, 2, 3][..]],
            "an unbatched transmit is one datagram"
        );
    }

    /// A zero segment size must not divide by zero or spin.
    #[test]
    fn a_zero_segment_size_is_clamped() {
        let _guard = ::habilis_network_test_tracing::init();
        let out: Vec<&[u8]> = split_segments(&[1, 2], Some(0)).collect();
        assert_eq!(
            out,
            vec![&[1u8][..], &[2][..]],
            "a zero segment size is clamped to one byte per datagram"
        );
    }
}
