//! A stream hash: the token that reaches one stream.

use std::fmt;
use std::str::FromStr;

use super::{
    ID_LEN, KIND, KNOWN_FLAGS, NO_UDP_BIT, NO_WEBRTC_BIT, RELAY_TRANSPORT_BIT, SECRET_LEN,
    StreamId, StreamSecret, VERSION,
};
use crate::error::HashError;
use habilis_network::iroh::EndpointAddr;
use habilis_network::net::{endpoint_addr_from_json, endpoint_addr_to_json};
use habilis_network::protocol::base64check::{self, take_array};
use habilis_network::protocol::{LookupOpts, Transport, TransportPolicy, ct_eq};
use zeroize::Zeroizing;

/// The transports that the flags byte of a stream hash names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StreamFlags {
    /// A direct UDP path.
    pub(super) udp: bool,
    /// A `WebRTC` data channel.
    pub(super) webrtc: bool,
    /// The relay may carry the bytes.
    pub(super) relay_transport: bool,
}

/// The flags byte of a stream hash. The two direct paths are written as absent bits, so the default
/// `udp,webrtc` sets neither.
pub(super) fn flags_byte(flags: StreamFlags) -> u8 {
    let mut byte = 0;
    if flags.relay_transport {
        byte |= RELAY_TRANSPORT_BIT;
    }
    if !flags.udp {
        byte |= NO_UDP_BIT;
    }
    if !flags.webrtc {
        byte |= NO_WEBRTC_BIT;
    }
    byte
}

/// The transports of a flags byte. A bit that this build does not know is refused, and so is a byte
/// that leaves out both direct paths: such a hash would open on no path at all.
pub(super) fn parse_flags(flags: u8) -> Result<StreamFlags, HashError> {
    if flags & !KNOWN_FLAGS != 0 {
        return Err(HashError::UnknownFlags(flags));
    }
    let parsed = StreamFlags {
        udp: flags & NO_UDP_BIT == 0,
        webrtc: flags & NO_WEBRTC_BIT == 0,
        relay_transport: flags & RELAY_TRANSPORT_BIT != 0,
    };
    if !parsed.udp && !parsed.webrtc {
        return Err(HashError::NoDirectPath);
    }
    Ok(parsed)
}

/// A decoded stream hash.
///
/// The id and the secret have the same kind of bytes and different types, so a
/// swap does not compile:
///
/// ```compile_fail,E0308
/// fn swap(mut hash: habilis_network_stream::StreamHash) {
///     hash.id = hash.secret;
/// }
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct StreamHash {
    /// The producer's endpoint: its id, its relay, and its direct addresses.
    pub address: EndpointAddr,
    /// How the producer is found, so a consumer binds a compatible endpoint.
    pub lookups: LookupOpts,
    /// The producer's transport list: which direct paths it runs, and whether
    /// the relay may carry the bytes.
    pub transport: TransportPolicy,
    /// Public: the key the producer looks the stream up by.
    pub id: StreamId,
    /// Private: compared in constant time once `id` has found the stream.
    pub secret: StreamSecret,
}

// Hand-written because the secret has no `PartialEq`: it is compared in
// constant time, so two hashes never answer faster for a closer secret. There is no `Eq`: a
// secret-bearing type is not a map key.
impl PartialEq for StreamHash {
    fn eq(&self, other: &Self) -> bool {
        self.address == other.address
            && self.lookups == other.lookups
            && self.transport == other.transport
            && self.id == other.id
            && ct_eq(self.secret.as_bytes(), other.secret.as_bytes())
    }
}

impl fmt::Debug for StreamHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("StreamHash");
        debug
            .field("addr", &self.address)
            .field("lookups", &self.lookups)
            .field("transport", &self.transport);
        debug.field("id", &self.id).finish_non_exhaustive()
    }
}

impl StreamHash {
    /// Encode as a bare `Base64Check` token.
    ///
    /// # Panics
    /// Never: an `EndpointAddr` always serializes to JSON.
    #[must_use]
    pub fn encode(&self) -> String {
        let mut framed = vec![VERSION, KIND];
        framed.push(flags_byte(StreamFlags {
            udp: self.transport.allows(Transport::Udp),
            webrtc: self.transport.allows(Transport::WebRtc),
            relay_transport: self.transport.allows(Transport::Relay),
        }));
        framed.extend_from_slice(self.id.as_bytes());
        framed.extend_from_slice(self.secret.as_bytes());
        self.lookups.encode_into(&mut framed);
        let address = serde_json::to_vec(&endpoint_addr_to_json(&self.address))
            .expect("an EndpointAddr always serializes");
        framed.extend_from_slice(&address);
        base64check::encode(&framed)
    }

    /// The bytes a consumer sends first on the stream it opens: `id ‖ secret`.
    /// The producer reads them back in the same order.
    #[must_use]
    pub(crate) fn header_bytes(&self) -> Zeroizing<[u8; ID_LEN + SECRET_LEN]> {
        let mut header = Zeroizing::new([0; ID_LEN + SECRET_LEN]);
        header[..ID_LEN].copy_from_slice(self.id.as_bytes());
        header[ID_LEN..].copy_from_slice(self.secret.as_bytes());
        header
    }

    /// Decode a bare `Base64Check` token.
    ///
    /// # Errors
    /// # Errors
    /// [`HashError::Field`] when the `Base64Check` text or a field does not decode,
    /// [`HashError::UnknownVersion`] or [`HashError::UnknownFlags`] for a version or
    /// flags this build does not know, [`HashError::WrongKind`] for another kind of
    /// token, and [`HashError::Truncated`] when the payload ends early.
    pub fn decode(hash: &str) -> Result<Self, HashError> {
        let framed = base64check::decode(hash.trim(), "stream hash")
            .map_err(HashError::field("decode the Base64Check token"))?;
        let version = *framed
            .first()
            .ok_or(HashError::Truncated("stream hash too short"))?;
        if version != VERSION {
            return Err(HashError::UnknownVersion(version));
        }
        let kind = *framed
            .get(1)
            .ok_or(HashError::Truncated("stream hash too short"))?;
        if kind != KIND {
            return Err(HashError::WrongKind);
        }
        let payload = framed
            .get(2..)
            .ok_or(HashError::Truncated("stream hash too short"))?;
        let flags = *payload
            .first()
            .ok_or(HashError::Truncated("stream hash missing flags"))?;
        let StreamFlags {
            udp,
            webrtc,
            relay_transport,
        } = parse_flags(flags)?;
        let mut position = 1;
        let id_bytes: [u8; ID_LEN] = take_array(payload, &mut position)
            .ok_or(HashError::Truncated("stream hash missing id"))?;
        let id = StreamId::from(id_bytes);
        let secret_bytes: [u8; SECRET_LEN] = take_array(payload, &mut position)
            .ok_or(HashError::Truncated("stream hash missing secret"))?;
        let secret = StreamSecret::from(secret_bytes);
        let lookups = LookupOpts::decode_from(payload, &mut position)
            .map_err(HashError::field("decode the lookups"))?;
        let addr_json = payload
            .get(position..)
            .ok_or(HashError::Truncated("stream hash missing address"))?;
        let value: serde_json::Value = serde_json::from_slice(addr_json)
            .map_err(HashError::field("invalid stream hash address"))?;
        let (_id, address) = endpoint_addr_from_json(&value)
            .map_err(HashError::field("invalid stream hash address"))?;
        // One hash has one text: an address that is spaced out, or that holds a key the reader ignores, is not what `encode` writes.
        let canonical = serde_json::to_vec(&endpoint_addr_to_json(&address))
            .map_err(HashError::field("invalid stream hash address"))?;
        if canonical != addr_json {
            return Err(HashError::field("check the address")(
                "the stream hash address is not in its canonical form",
            ));
        }
        let policy = TransportPolicy::default().udp(udp).webrtc(webrtc);
        // A stream is one direct lane: its node has no multi-hop.
        let transport = policy.multihop(false).relay_transport(relay_transport);
        Ok(Self {
            address,
            lookups,
            transport,
            id,
            secret,
        })
    }
}

impl fmt::Display for StreamHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.encode())
    }
}

impl FromStr for StreamHash {
    type Err = HashError;

    fn from_str(hash: &str) -> Result<Self, HashError> {
        Self::decode(hash)
    }
}

#[cfg(kani)]
mod proofs;

/// One hash has one text.
#[cfg(test)]
mod one_text {
    use std::fs;
    use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
    use std::path::Path;

    use super::StreamHash;
    use habilis_network::protocol::base64check;

    /// The address is read as free JSON. The golden hash with its address pretty-printed must be refused.
    #[test]
    fn an_address_that_is_not_the_canonical_json_is_not_a_second_text_of_the_hash() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/stream-hash.txt");
        let text = fs::read_to_string(path).expect("the fixture is there");
        let framed = base64check::decode(text.trim_end(), "fixture").expect("a fixture is a hash");
        let json_at = framed
            .iter()
            .position(|&byte| byte == b'{')
            .expect("the address JSON starts with a brace");
        let value: serde_json::Value =
            serde_json::from_slice(&framed[json_at..]).expect("the address parses");
        let spaced = serde_json::to_string_pretty(&value).expect("a value serializes");
        let mut variant = framed[..json_at].to_vec();
        variant.extend_from_slice(spaced.as_bytes());

        let other = base64check::encode(&variant);

        assert!(
            StreamHash::decode(&other).is_err(),
            "a spaced address is a second text of the hash"
        );
        assert!(
            StreamHash::decode(text.trim_end()).is_ok(),
            "the canonical address still decodes"
        );
    }

    /// A hash that this code writes reads back, also when its address holds two sockets that differ only in the `IPv6` flow label, which the
    /// text of a socket does not carry.
    #[test]
    fn a_hash_whose_sockets_differ_only_in_the_flow_label_reads_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/stream-hash.txt");
        let text = fs::read_to_string(path).expect("the fixture is there");
        let mut hash = StreamHash::decode(text.trim_end()).expect("the fixture decodes");
        let ip = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
        hash.address = hash
            .address
            .clone()
            .with_ip_addr(SocketAddr::V6(SocketAddrV6::new(ip, 4433, 0, 1)))
            .with_ip_addr(SocketAddr::V6(SocketAddrV6::new(ip, 4433, 1, 0)));

        let written = hash.encode();

        let read = StreamHash::decode(&written).expect("a written hash reads back");
        assert_eq!(
            read.encode(),
            written,
            "read then write gives the same text"
        );
    }
}

#[cfg(test)]
mod parser_properties {
    use std::fs;
    use std::path::Path;

    use habilis_network::protocol::base64check;
    use habilis_network_property::{Paths, Property, bytes, mutated, overwritten, text};

    use super::StreamHash;

    /// A hash that decodes has one text.
    fn assert_one_text(text: &str) -> bool {
        let Ok(hash) = StreamHash::decode(text) else {
            return false;
        };
        assert_eq!(hash.encode(), text.trim(), "one text");
        true
    }

    #[test]
    fn a_relay_url_in_another_spelling_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/stream-hash.txt");
        let token = fs::read_to_string(path).expect("the fixture is there");
        let framed = base64check::decode(token.trim_end(), "fixture").expect("a fixture is a hash");
        let json_at = framed
            .iter()
            .position(|&byte| byte == b'{')
            .expect("the address JSON starts with a brace");
        // The fixture has no custom relay, so its lookups are the 1 byte before the address.
        let with_relay = |url: &str| {
            let mut spelled = framed[..json_at - 1].to_vec();
            let length = u8::try_from(url.len()).expect("a short URL");
            spelled.extend_from_slice(&[0b1100, 1, length, 0]);
            spelled.extend_from_slice(url.as_bytes());
            spelled.extend_from_slice(&framed[json_at..]);
            base64check::encode(&spelled)
        };

        let canonical = with_relay("https://relay.example/");
        assert!(
            assert_one_text(&canonical),
            "the canonical spelling decodes"
        );
        let other = with_relay("https://relay.example");
        assert!(!assert_one_text(&other), "another spelling of the URL");
    }

    #[test]
    fn prop_a_stream_hash_has_one_text() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/stream-hash.txt");
        let token = fs::read_to_string(path).expect("the fixture is there");
        let framed = base64check::decode(token.trim_end(), "fixture").expect("a fixture is a hash");
        assert!(assert_one_text(token.trim_end()), "the fixture decodes");
        let mut paths = Paths::default();
        Property::new(1024).check(|input| {
            // The checksum is made again, so the edit reaches the fields.
            let edited = mutated(input, &framed)?;
            paths.record(assert_one_text(&base64check::encode(&edited)));
            let other = overwritten(input, &framed)?;
            paths.record(assert_one_text(&base64check::encode(&other)));
            let space = text(input, 1..=4, " \t\r\n")?;
            let padded = format!("{space}{}{space}", token.trim_end());
            assert!(assert_one_text(&padded), "a padded text decodes");
            // An edit rarely hits the byte of the kind, so it gets its own input.
            let mut retagged = framed.clone();
            if let Some(kind) = retagged.get_mut(1) {
                *kind = input.arbitrary()?;
            }
            paths.record(assert_one_text(&base64check::encode(&retagged)));
            let mut reversioned = framed.clone();
            if let Some(version) = reversioned.first_mut() {
                *version = input.arbitrary()?;
            }
            paths.record(assert_one_text(&base64check::encode(&reversioned)));
            let raw = bytes(input, 0..=200)?;
            paths.record(assert_one_text(&base64check::encode(&raw)));
            paths.record(assert_one_text(&String::from_utf8_lossy(&raw)));

            Ok(())
        });
        paths.assert_both("StreamHash::decode");
    }
}
