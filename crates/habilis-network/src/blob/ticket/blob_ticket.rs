use super::{KIND, PASSWORD_BIT, RELAY_TRANSPORT_BIT, VERSION};
use anyhow::{Context, Result, bail};
use iroh::EndpointAddr;

use crate::protocol::base58check::{self, take_array};
use crate::protocol::crypto::TicketSecret;
use crate::protocol::meshes::LookupOpts;
use crate::protocol::peer_addr_error::{endpoint_addr_from_json, endpoint_addr_to_json};
use crate::transport::PayloadPath;

use crate::blob::{BlobDigest, HASH_LEN, SECRET_LEN};

use crate::blob;
/// A decoded blob ticket.
///
/// # Examples
///
/// A blob ticket names the address, the secret, the hash and the size of a blob, and it encodes to text. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::ops::blob::BlobTicket;
///
/// # fn demo(ticket: &BlobTicket) -> (String, String) {
/// (ticket.encode(), ticket.sha256_hex())
/// # }
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BlobTicket {
    /// The endpoint address of the producer that serves the blob.
    pub address: EndpointAddr,
    /// The bearer secret of the ticket.
    pub secret: TicketSecret,
    /// The SHA-256 of the blob.
    pub sha256: BlobDigest,
    /// The size of the blob, in bytes.
    pub size: u64,
    /// The lookups that find the producer's endpoint.
    pub lookups: LookupOpts,
    /// Password-protected: the consumer must present the Argon2id stretch of the
    /// password (salted by `secret`) in the stream header instead of the raw
    /// secret, so the ticket no longer redeems alone.
    pub password: bool,
    /// Whether the relay may carry the transfer (the producer mesh's
    /// `TransportPolicy::relay`). `false` ⇒ the consumer refuses to fetch over
    /// a relayed path, as the producer refuses to serve one.
    pub relay_transport: PayloadPath,
}

impl BlobTicket {
    /// A ticket for the blob with `sha256` and `size` bytes, served by the producer at `address`
    /// and redeemed with `secret`. It has no password until [`Self::password`]. The six types
    /// differ, so no two arguments can be swapped.
    #[must_use]
    pub fn new(
        address: EndpointAddr,
        secret: TicketSecret,
        sha256: BlobDigest,
        size: u64,
        lookups: LookupOpts,
        relay_transport: PayloadPath,
    ) -> Self {
        Self {
            address,
            secret,
            sha256,
            size,
            lookups,
            password: false,
            relay_transport,
        }
    }

    /// Set whether the ticket needs the mesh password.
    #[must_use]
    pub fn password(
        mut self,
        // true makes the consumer present the stretch of the password
        password: bool,
    ) -> Self {
        self.password = password;
        self
    }

    /// Encode as a bare base58 blob ticket.
    #[must_use]
    /// # Panics
    /// Panics if an internal invariant is violated.
    pub fn encode(&self) -> String {
        let mut payload = Vec::with_capacity(SECRET_LEN + 1 + HASH_LEN + 8 + 64);
        payload.extend_from_slice(self.secret.as_bytes());
        let mut flags = 0u8;
        if self.password {
            flags |= PASSWORD_BIT;
        }
        if self.relay_transport.relay_allowed() {
            flags |= RELAY_TRANSPORT_BIT;
        }
        payload.push(flags);
        payload.extend_from_slice(self.sha256.as_bytes());
        payload.extend_from_slice(&self.size.to_le_bytes());
        self.lookups.encode_into(&mut payload);
        let address_json = serde_json::to_vec(&endpoint_addr_to_json(&self.address))
            .expect("EndpointAddr JSON always serializes");
        payload.extend_from_slice(&address_json);
        let mut framed = Vec::with_capacity(2 + payload.len());
        framed.push(VERSION);
        framed.push(KIND);
        framed.extend_from_slice(&payload);
        base58check::encode(&framed)
    }

    /// The blob's content hash as lowercase hex — the content-addressed name to
    /// land the fetched bytes under, mirroring the producer's spool filename
    /// (`src/blob/store.rs`).
    #[must_use]
    pub fn sha256_hex(&self) -> String {
        self.sha256.to_string()
    }

    /// Decode a bare base58 blob ticket.
    ///
    /// # Errors
    /// Bad Base58/checksum, the wrong ticket kind, a bad version, or a
    /// malformed payload.
    pub fn decode(ticket: &str) -> Result<Self, blob::BlobError> {
        Self::decode_checked(ticket).map_err(blob::BlobError::internal)
    }

    fn decode_checked(ticket: &str) -> Result<Self> {
        let framed = base58check::decode(ticket.trim(), "blob ticket")?;
        let version = *framed.first().context("ticket too short")?;
        if version != VERSION {
            bail!("unsupported blob ticket version: {version}");
        }
        let kind = *framed.get(1).context("ticket too short")?;
        if kind != KIND {
            bail!("not a blob ticket: wrong ticket kind");
        }
        let payload = &framed[2..];
        let mut position = 0;
        let secret_bytes: [u8; SECRET_LEN] =
            take_array(payload, &mut position).context("ticket missing secret")?;
        let secret = TicketSecret::from(secret_bytes);
        let flags = *payload.get(position).context("ticket missing flags")?;
        position += 1;
        if flags & !(PASSWORD_BIT | RELAY_TRANSPORT_BIT) != 0 {
            bail!("unsupported blob ticket flag bits: {flags:#04x}");
        }
        let password = flags & PASSWORD_BIT != 0;
        let relay_transport = PayloadPath::from(flags & RELAY_TRANSPORT_BIT != 0);
        let hash_bytes: [u8; HASH_LEN] =
            take_array(payload, &mut position).context("ticket missing hash")?;
        let sha256 = BlobDigest::from(hash_bytes);
        let size_bytes: [u8; 8] =
            take_array(payload, &mut position).context("ticket missing size")?;
        let size = u64::from_le_bytes(size_bytes);
        let lookups = LookupOpts::decode_from(payload, &mut position)?;
        let address_json = payload.get(position..).context("ticket missing address")?;
        let value: serde_json::Value =
            serde_json::from_slice(address_json).context("invalid ticket address json")?;
        let (_id, address) = endpoint_addr_from_json(&value)?;
        // One ticket has one text: an address that is spaced out, or that holds a key the reader ignores, is not what `encode` writes.
        let canonical = serde_json::to_vec(&endpoint_addr_to_json(&address))
            .context("EndpointAddr JSON always serializes")?;
        if canonical != address_json {
            bail!("the ticket address is not in its canonical form");
        }
        Ok(Self {
            address,
            secret,
            sha256,
            size,
            lookups,
            password,
            relay_transport,
        })
    }
}

/// One ticket has one text.
#[cfg(test)]
mod one_text {
    use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
    use std::path::Path;
    use std::{fs, str};

    use super::BlobTicket;
    use crate::protocol::base58check;

    /// The address of a ticket is read as free JSON. The same ticket with its address spaced out must not decode as a second text of the one
    /// ticket: it is refused, or it writes back the text that it was read from.
    #[test]
    fn an_address_that_is_not_the_canonical_json_is_not_a_second_text_of_the_ticket() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/blob-ticket.txt");
        let text = fs::read_to_string(path).expect("the fixture is there");
        let framed =
            base58check::decode(text.trim_end(), "fixture").expect("a fixture is a ticket");
        let json_at = framed
            .iter()
            .position(|&byte| byte == b'{')
            .expect("the address JSON starts with a brace");
        let canonical = str::from_utf8(&framed[json_at..]).expect("the address is text");
        let value: serde_json::Value = serde_json::from_str(canonical).expect("the address parses");
        let spaced = serde_json::to_string_pretty(&value).expect("a value serializes");
        let mut variant = framed[..json_at].to_vec();
        variant.extend_from_slice(spaced.as_bytes());

        let other = base58check::encode(&variant);

        if let Ok(ticket) = BlobTicket::decode(&other) {
            assert_eq!(
                ticket.encode(),
                other,
                "a spaced address is a second text of the ticket"
            );
        }
        assert!(
            BlobTicket::decode(text.trim_end()).is_ok(),
            "the canonical address still decodes"
        );
    }

    /// A ticket that this code writes reads back, also when its address holds two sockets that differ only in the `IPv6` flow label, which the
    /// text of a socket does not carry.
    #[test]
    fn a_ticket_whose_sockets_differ_only_in_the_flow_label_reads_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/blob-ticket.txt");
        let text = fs::read_to_string(path).expect("the fixture is there");
        let mut ticket = BlobTicket::decode(text.trim_end()).expect("the fixture decodes");
        let ip = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
        ticket.address = ticket
            .address
            .clone()
            .with_ip_addr(SocketAddr::V6(SocketAddrV6::new(ip, 4433, 0, 1)))
            .with_ip_addr(SocketAddr::V6(SocketAddrV6::new(ip, 4433, 1, 0)));

        let written = ticket.encode();

        let read = BlobTicket::decode(&written).expect("a written ticket reads back");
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

    use habilis_network_property::{Paths, Property, bytes, mutated, overwritten, text};

    use super::BlobTicket;
    use crate::protocol::base58check;
    use crate::protocol::meshes::RelayChoice;
    use iroh::RelayUrl;

    /// A ticket that decodes has one text.
    fn assert_one_text(text: &str) -> bool {
        let Ok(ticket) = BlobTicket::decode(text) else {
            return false;
        };
        assert_eq!(ticket.encode(), text.trim(), "one text");
        true
    }

    /// A writer holds a parsed URL, so the text of the user does not reach the ticket.
    #[test]
    fn a_ticket_of_a_relay_url_without_its_last_slash_reads_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/blob-ticket.txt");
        let token = fs::read_to_string(path).expect("the fixture is there");
        let mut ticket = BlobTicket::decode(token.trim_end()).expect("the fixture decodes");
        let url: RelayUrl = "https://relay.example".parse().expect("a relay URL");
        ticket.lookups.relay_lookup = RelayChoice::Custom(vec![url.into()]);

        let read = BlobTicket::decode(&ticket.encode()).expect("a written ticket decodes");

        assert_eq!(read.lookups, ticket.lookups, "the lookups");
    }

    #[test]
    fn a_relay_url_in_another_spelling_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/blob-ticket.txt");
        let token = fs::read_to_string(path).expect("the fixture is there");
        let framed =
            base58check::decode(token.trim_end(), "fixture").expect("a fixture is a ticket");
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
            base58check::encode(&spelled)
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
    fn prop_a_blob_ticket_has_one_text() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/blob-ticket.txt");
        let token = fs::read_to_string(path).expect("the fixture is there");
        let framed =
            base58check::decode(token.trim_end(), "fixture").expect("a fixture is a ticket");
        assert!(assert_one_text(token.trim_end()), "the fixture decodes");
        let mut paths = Paths::default();
        Property::new(1024).check(|input| {
            // The checksum is made again, so the edit reaches the fields.
            let edited = mutated(input, &framed)?;
            paths.record(assert_one_text(&base58check::encode(&edited)));
            let other = overwritten(input, &framed)?;
            paths.record(assert_one_text(&base58check::encode(&other)));
            let space = text(input, 1..=4, " \t\r\n")?;
            let padded = format!("{space}{}{space}", token.trim_end());
            assert!(assert_one_text(&padded), "a padded text decodes");
            // An edit rarely hits the byte of the kind, so it gets its own input.
            let mut retagged = framed.clone();
            if let Some(kind) = retagged.get_mut(1) {
                *kind = input.arbitrary()?;
            }
            paths.record(assert_one_text(&base58check::encode(&retagged)));
            let mut reversioned = framed.clone();
            if let Some(version) = reversioned.first_mut() {
                *version = input.arbitrary()?;
            }
            paths.record(assert_one_text(&base58check::encode(&reversioned)));
            let raw = bytes(input, 0..=200)?;
            paths.record(assert_one_text(&base58check::encode(&raw)));
            paths.record(assert_one_text(&String::from_utf8_lossy(&raw)));

            Ok(())
        });
        paths.assert_both("BlobTicket::decode");
    }
}
