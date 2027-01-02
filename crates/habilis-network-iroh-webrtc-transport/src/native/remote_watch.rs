//! Keeps the far end that ICE selected for one session.

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};

use crate::SelectedRemote;

/// The TURN candidates that the far side named, and the far end that ICE selected.
#[derive(Debug, Clone, Default)]
pub(crate) struct RemoteWatch {
    relays: Vec<SocketAddr>,
    // the driver writes it and the session handle reads it
    selected: Arc<Mutex<Option<SelectedRemote>>>,
}

impl RemoteWatch {
    /// A watch for the session whose far side sent `sdp`. There is no trickle: a candidate that
    /// is not in `sdp` never arrives, and if ICE sends to it all the same, it reads as direct.
    pub(crate) fn of_sdp(sdp: &str) -> Self {
        Self {
            relays: relay_candidates(sdp),
            ..Self::default()
        }
    }

    /// The session sends `datagram` to `address`. ICE sends its checks to every candidate, and
    /// every other datagram to the selected one only, so one that is no STUN names it. No timer
    /// runs for this.
    pub(crate) fn sent(&self, address: SocketAddr, datagram: &[u8]) {
        // RFC 7983: a STUN datagram starts with a byte of 0 to 3.
        if datagram.first().is_none_or(|first| *first <= 3) {
            return;
        }
        let relayed = self.relays.contains(&address);
        *self.selected.lock().expect("selected remote poisoned") =
            Some(SelectedRemote::new(address, relayed));
    }

    /// The far end that ICE selected, or `None` until the first datagram after the attach.
    pub(crate) fn selected(&self) -> Option<SelectedRemote> {
        *self.selected.lock().expect("selected remote poisoned")
    }
}

/// The addresses of the `relay` candidates of `sdp`. A candidate line is
/// `a=candidate:<foundation> <component> <transport> <priority> <address> <port> typ <type>`.
fn relay_candidates(sdp: &str) -> Vec<SocketAddr> {
    let mut relays = Vec::new();
    for line in sdp.lines() {
        let Some(candidate) = line.strip_prefix("a=candidate:") else {
            continue;
        };
        let fields: Vec<&str> = candidate.split_whitespace().collect();
        let [_, _, _, _, address, port, "typ", "relay", ..] = fields.as_slice() else {
            continue;
        };
        let address: Result<IpAddr, _> = address.parse();
        let port: Result<u16, _> = port.parse();
        if let (Ok(address), Ok(port)) = (address, port) {
            relays.push(SocketAddr::new(address, port));
        }
    }
    relays
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::RemoteWatch;

    const SDP: &str = "v=0\r\n\
        a=candidate:1 1 udp 2130706431 192.168.1.9 5000 typ host\r\n\
        a=candidate:2 1 udp 16777215 203.0.113.7 49000 typ relay raddr 0.0.0.0 rport 0\r\n\
        a=candidate:3 1 udp 1694498815 198.51.100.3 6000 typ srflx raddr 0.0.0.0 rport 0\r\n";

    fn address(text: &str) -> SocketAddr {
        text.parse().expect("an address")
    }

    /// The first byte of a DTLS handshake record.
    const DTLS: &[u8] = &[22];
    /// The first bytes of a STUN binding request.
    const STUN: &[u8] = &[0, 1];

    #[test]
    fn a_check_names_no_selected_remote() {
        let watch = RemoteWatch::of_sdp(SDP);

        watch.sent(address("192.168.1.9:5000"), STUN);

        assert_eq!(watch.selected(), None, "a check goes to every candidate");
    }

    #[test]
    fn only_a_relay_candidate_of_the_far_side_reads_as_relayed() {
        let watch = RemoteWatch::of_sdp(SDP);
        assert_eq!(watch.selected(), None, "ICE has said nothing yet");

        for (text, relayed) in [
            ("203.0.113.7:49000", true),
            ("192.168.1.9:5000", false),
            ("198.51.100.3:6000", false),
        ] {
            watch.sent(address(text), DTLS);

            let selected = watch.selected().expect("noted");
            assert_eq!(selected.address(), address(text), "{text}");
            assert_eq!(selected.is_relayed(), relayed, "{text}");
        }
    }
}
