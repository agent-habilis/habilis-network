//! A minimal RFC 5389 STUN client — just enough to learn one
//! server-reflexive address.
//!
//! [`str0m`](https://docs.rs/str0m) deliberately does no candidate gathering:
//! it owns no sockets, so discovering addresses is the caller's job. Without
//! this the transport advertises a single `Candidate::host` on a LAN
//! interface, which is why the experiment this was forked from only ever
//! connected on one network.
//!
//! The one rule that matters: the Binding Request **must** go out of the very
//! socket the media will later use. A NAT maps per source port, so a mapping
//! learned on any other socket describes a hole that the data will not arrive
//! through.
//!
//! No TURN. A consumer whose ICE fails outright is expected to fall back to
//! its own ALPN over the iroh relay, which gives the same reachability without
//! a second relay protocol to implement and operate.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use tokio::net::UdpSocket;

use super::ice_config::IceConfig;

use std::{array, error, fmt, io};
use tokio::{net, task, time};
/// STUN message type for a Binding Request.
const BINDING_REQUEST: u16 = 0x0001;
/// STUN message type for a Binding Success Response.
const BINDING_SUCCESS: u16 = 0x0101;
/// STUN message type for a Binding Error Response.
const BINDING_ERROR: u16 = 0x0111;
/// The fixed cookie every RFC 5389 message carries at bytes `4..8`. Also the
/// XOR mask for the port and (`IPv4`) address in `XOR-MAPPED-ADDRESS`.
const MAGIC_COOKIE: u32 = 0x2112_a442;
/// Attribute type `XOR-MAPPED-ADDRESS`.
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;
/// Attribute type `MAPPED-ADDRESS` — the pre-5389 spelling, unXORed. Accepted
/// as a fallback because some deployed servers still answer with it.
const ATTR_MAPPED_ADDRESS: u16 = 0x0001;

/// Every STUN message begins with a 20-byte header.
const HEADER_LEN: usize = 20;
/// Length of the transaction id, which follows the magic cookie.
const TRANSACTION_ID_LEN: usize = 12;

/// Address families inside a `MAPPED-ADDRESS`-shaped attribute.
const FAMILY_IPV4: u8 = 0x01;
const FAMILY_IPV6: u8 = 0x02;

/// A Binding Request carrying `transaction_id`; the reply echoes the id.
fn binding_request(transaction_id: [u8; TRANSACTION_ID_LEN]) -> [u8; HEADER_LEN] {
    let mut message = [0u8; HEADER_LEN];
    message[0..2].copy_from_slice(&BINDING_REQUEST.to_be_bytes());
    // A plain Binding Request carries no attributes, so the body is empty.
    message[2..4].copy_from_slice(&0u16.to_be_bytes());
    message[4..8].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
    message[8..HEADER_LEN].copy_from_slice(&transaction_id);
    message
}

/// Why a datagram is not the Binding Success Response that was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rejected {
    /// Shorter than the 20-byte header.
    ShortHeader,
    /// A message type other than a Binding Success.
    NotSuccess(u16),
    /// Bytes `4..8` are not the magic cookie.
    WrongCookie,
    /// The transaction id is another one's.
    OtherTransaction,
    /// The header announces more body than the datagram holds.
    TruncatedBody,
    /// An attribute announces more value than the body holds.
    TruncatedAttribute,
    /// An address attribute with no room for its family and port.
    ShortAddress,
    /// An `IPv4` address attribute shorter than 8 bytes.
    ShortIpv4,
    /// An `IPv6` address attribute shorter than 20 bytes.
    ShortIpv6,
    /// An address family that is neither `IPv4` nor `IPv6`.
    UnknownFamily(u8),
    /// No address attribute that we understand.
    NoAddress,
}

impl fmt::Display for Rejected {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShortHeader => write!(formatter, "STUN response shorter than a header"),
            Self::NotSuccess(kind) => {
                write!(
                    formatter,
                    "STUN response is not a Binding Success (type {kind:#06x})"
                )
            }
            Self::WrongCookie => write!(formatter, "STUN response has the wrong magic cookie"),
            Self::OtherTransaction => write!(formatter, "STUN response is for another transaction"),
            Self::TruncatedBody => write!(formatter, "STUN response body is truncated"),
            Self::TruncatedAttribute => write!(formatter, "STUN attribute is truncated"),
            Self::ShortAddress => write!(formatter, "address attribute too short"),
            Self::ShortIpv4 => write!(formatter, "IPv4 address attribute too short"),
            Self::ShortIpv6 => write!(formatter, "IPv6 address attribute too short"),
            Self::UnknownFamily(family) => {
                write!(formatter, "unknown STUN address family {family:#04x}")
            }
            Self::NoAddress => {
                write!(
                    formatter,
                    "STUN response carried no address attribute we understand"
                )
            }
        }
    }
}

impl error::Error for Rejected {}

/// Pull the reflexive address out of a Binding Success Response.
///
/// # Errors
/// A short or non-success message, a cookie/transaction-id mismatch (a stray
/// datagram, not our reply), or no address attribute we understand.
fn parse_binding_response(
    message: &[u8],
    transaction_id: &[u8; TRANSACTION_ID_LEN],
) -> Result<SocketAddr, Rejected> {
    let header = message.get(..HEADER_LEN).ok_or(Rejected::ShortHeader)?;
    let kind = u16::from_be_bytes([header[0], header[1]]);
    if kind != BINDING_SUCCESS {
        return Err(Rejected::NotSuccess(kind));
    }
    if u32::from_be_bytes([header[4], header[5], header[6], header[7]]) != MAGIC_COOKIE {
        return Err(Rejected::WrongCookie);
    }
    if &header[8..HEADER_LEN] != transaction_id {
        return Err(Rejected::OtherTransaction);
    }

    // RFC 5389 lets a reader ignore the bytes after the body that the header declares.
    let body_len = usize::from(u16::from_be_bytes([header[2], header[3]]));
    let body = message
        .get(HEADER_LEN..HEADER_LEN + body_len)
        .ok_or(Rejected::TruncatedBody)?;

    // Prefer the XORed form; remember a plain MAPPED-ADDRESS in case that is all we get.
    let mut fallback = None;
    for attribute in attributes(body) {
        let attribute = attribute?;
        match attribute.kind {
            ATTR_XOR_MAPPED_ADDRESS => {
                return decode_address(attribute.value, transaction_id, true);
            }
            ATTR_MAPPED_ADDRESS if fallback.is_none() => {
                fallback = decode_address(attribute.value, transaction_id, false).ok();
            }
            _ => {}
        }
    }
    fallback.ok_or(Rejected::NoAddress)
}

/// One attribute of a STUN body: its type and its value, without the padding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Attribute<'body> {
    kind: u16,
    value: &'body [u8],
}

/// The attributes of `body` in order. Attributes are TLV (a type, a length, the value), each padded to a
/// 4-byte boundary. A header with no room for its own four bytes ends the walk, and an attribute whose
/// length runs past the body is an error and the last item.
fn attributes(body: &[u8]) -> Attributes<'_> {
    Attributes { body, position: 0 }
}

/// The walk of [`attributes`].
struct Attributes<'body> {
    body: &'body [u8],
    position: usize,
}

impl<'body> Iterator for Attributes<'body> {
    type Item = Result<Attribute<'body>, Rejected>;

    fn next(&mut self) -> Option<Self::Item> {
        let header = self.body.get(self.position..self.position + 4)?;
        let kind = u16::from_be_bytes([header[0], header[1]]);
        let length = usize::from(u16::from_be_bytes([header[2], header[3]]));
        let start = self.position + 4;
        let Some(value) = self.body.get(start..start + length) else {
            // Nothing after a truncated attribute can be read.
            self.position = self.body.len();
            return Some(Err(Rejected::TruncatedAttribute));
        };
        // Round the value length up to the next multiple of four.
        self.position = start + length.next_multiple_of(4);
        Some(Ok(Attribute { kind, value }))
    }
}

/// Decode a `MAPPED-ADDRESS`-shaped value: `reserved(1) family(1) port(2) addr(4|16)`.
/// When `xored`, the port and address are masked per RFC 5389 §15.2.
fn decode_address(
    value: &[u8],
    transaction_id: &[u8; TRANSACTION_ID_LEN],
    xored: bool,
) -> Result<SocketAddr, Rejected> {
    let family = *value.get(1).ok_or(Rejected::ShortAddress)?;
    let high = *value.get(2).ok_or(Rejected::ShortAddress)?;
    let low = *value.get(3).ok_or(Rejected::ShortAddress)?;
    let raw_port = u16::from_be_bytes([high, low]);
    // The port is masked with the top 16 bits of the cookie.
    let port = if xored {
        raw_port ^ u16::try_from(MAGIC_COOKIE >> 16).expect("the high half of a u32 fits a u16")
    } else {
        raw_port
    };

    match family {
        FAMILY_IPV4 => {
            let raw: [u8; 4] = value
                .get(4..8)
                .ok_or(Rejected::ShortIpv4)?
                .try_into()
                .expect("4 bytes");
            let octets = if xored {
                let mask = MAGIC_COOKIE.to_be_bytes();
                array::from_fn(|index| raw[index] ^ mask[index])
            } else {
                raw
            };
            Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(octets)), port))
        }
        FAMILY_IPV6 => {
            let raw: [u8; 16] = value
                .get(4..20)
                .ok_or(Rejected::ShortIpv6)?
                .try_into()
                .expect("16 bytes");
            let octets = if xored {
                // IPv6 masks with the cookie followed by the transaction id.
                let mut mask = [0u8; 16];
                mask[..4].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
                mask[4..].copy_from_slice(transaction_id);
                array::from_fn(|index| raw[index] ^ mask[index])
            } else {
                raw
            };
            Ok(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port))
        }
        other => Err(Rejected::UnknownFamily(other)),
    }
}

/// Learn this socket's reflexive address, if any server answers.
///
/// Returns `None` rather than erroring when STUN is disabled or every server
/// fails: losing the reflexive candidate costs reachability, not correctness,
/// and a share that still works on the LAN beats one that refuses to start.
/// The relay fallback covers the rest.
///
/// Every server is asked concurrently and the first Binding Success wins.
/// This gather sits on the answerer's critical path — a browser's signal
/// round waits for the native answer envelope, which waits for this — so
/// servers tried in order with a full timeout each would tax every connect by
/// a whole timeout per dead server. The probes still share the one
/// media socket (see the module docs), which is why this is a single receive
/// loop matching transaction ids rather than racing futures that would steal
/// each other's datagrams.
///
/// # Examples
///
/// It asks a STUN server on the network, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_webrtc_transport::{IceConfig, stun};
/// use tokio::net::UdpSocket;
///
/// # async fn demo(socket: &UdpSocket) -> Option<std::net::SocketAddr> {
/// stun::gather_reflexive(socket, &IceConfig::host_only()).await
/// # }
/// ```
pub async fn gather_reflexive(socket: &UdpSocket, config: &IceConfig) -> Option<SocketAddr> {
    gather_with_resolver(socket, config, |server: String| async move {
        match net::lookup_host(&*server).await {
            Ok(mut addrs) => Ok(addrs.next()),
            Err(error) => Err(error),
        }
    })
    .await
}

/// The two socket calls the gather makes, as a seam: Windows surfaces an
/// ICMP port-unreachable from a dead server as a `recv_from` error, and no
/// real loopback socket reproduces that on macOS or Linux — a test fake
/// implementing this can.
trait ProbeSocket {
    async fn send_to(&self, buffer: &[u8], target: SocketAddr) -> io::Result<usize>;
    async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)>;
}

impl ProbeSocket for UdpSocket {
    async fn send_to(&self, buffer: &[u8], target: SocketAddr) -> io::Result<usize> {
        UdpSocket::send_to(self, buffer, target).await
    }

    async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        UdpSocket::recv_from(self, buffer).await
    }
}

/// [`gather_reflexive`] with the name resolution and the socket injected, so
/// a test can hang a lookup or fake receive errors without real DNS or a
/// platform that produces them.
async fn gather_with_resolver<S, F, Fut>(
    socket: &S,
    config: &IceConfig,
    resolve: F,
) -> Option<SocketAddr>
where
    S: ProbeSocket,
    F: Fn(String) -> Fut,
    Fut: Future<Output = io::Result<Option<SocketAddr>>> + Send + 'static,
{
    if config.stun_servers.is_empty() {
        return None;
    }
    let start = time::Instant::now();
    let deadline = start + config.stun_timeout;

    let mut lookups = task::JoinSet::new();
    for server in config.stun_servers.clone() {
        let resolution = resolve(server.clone());
        lookups.spawn(async move { (server, resolution.await) });
    }

    // One transaction id per server, so a response identifies its sender even
    // if the source address was rewritten along the way.
    let mut pending: Vec<(String, SocketAddr, [u8; TRANSACTION_ID_LEN])> = Vec::new();
    // One retransmit against packet loss: a Binding Request is 20 bytes, and
    // without it a single dropped datagram costs the whole reflexive
    // candidate. A probe sent after the mark goes without one.
    let mut retransmit_at = Some(start + (config.stun_timeout / 4).min(Duration::from_millis(500)));
    let mut buffer = vec![0u8; 1500];

    // One loop for both jobs: a resolution lands whenever it lands, its probe
    // goes out that moment, and the socket is read the whole time. The serial
    // shape this replaces (drain the resolver, then start receiving) parked
    // an already-arrived answer behind the slowest resolver and forfeited the
    // gather outright when nothing resolved by its half-budget drain mark. A
    // hung resolver now costs only its own probe: the JoinSet is dropped on
    // every return, which aborts whatever never resolved.
    loop {
        let now = time::Instant::now();
        if now >= deadline {
            tracing::debug!("no STUN server answered within {:?}", config.stun_timeout);
            return None;
        }
        if pending.is_empty() && lookups.is_empty() {
            // Nothing in flight, and nothing left that could put one there.
            return None;
        }
        if let Some(at) = retransmit_at
            && now >= at
        {
            for (_, address, transaction_id) in &pending {
                let request = binding_request(*transaction_id);
                let _ = socket.send_to(&request, *address).await;
            }
            retransmit_at = None;
        }
        let wake = retransmit_at.map_or(deadline, |at| at.min(deadline));
        let remaining = wake.saturating_duration_since(now);
        tokio::select! {
            joined = lookups.join_next(), if !lookups.is_empty() => {
                let Some(Ok((server, resolved))) = joined else {
                    continue;
                };
                let address = match resolved {
                    Ok(Some(address)) => address,
                    Ok(None) => {
                        tracing::debug!(%server, "STUN server resolved to nothing");
                        continue;
                    }
                    Err(error) => {
                        tracing::debug!(%server, %error, "STUN server did not resolve");
                        continue;
                    }
                };
                let mut transaction_id = [0u8; TRANSACTION_ID_LEN];
                rand::fill(&mut transaction_id);
                let request = binding_request(transaction_id);
                match socket.send_to(&request, address).await {
                    Ok(_) => pending.push((server, address, transaction_id)),
                    Err(error) => {
                        tracing::debug!(%server, %error, "sending a STUN Binding Request failed");
                    }
                }
            }
            received = time::timeout(remaining, socket.recv_from(&mut buffer)) => {
                let received = match received {
                    Ok(Ok((len, _))) => len,
                    Ok(Err(error)) => {
                        // A shared socket can surface transient errors — on
                        // Windows, an ICMP port-unreachable from a dead server
                        // lands here, and several dead servers burst them. An
                        // error never ends the gather: giving up early once
                        // discarded a live server's answer still in flight,
                        // and the deadline already bounds the loop. The pause
                        // keeps a persistent error from spinning it hot.
                        tracing::debug!(%error, "transient error reading a STUN response");
                        time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    // The retransmit mark or the deadline; the loop head decides.
                    Err(_elapsed) => continue,
                };
                // A reply is identified by the transaction id it echoes, never by its
                // source address: a multi-homed or anycast server answers from a
                // different addr:port than the one probed, and the per-server ids in
                // `pending` exist precisely so the sender is still known then.
                let echoed = buffer[..received].get(8..HEADER_LEN);
                let Some((server, _, transaction_id)) = pending
                    .iter()
                    .find(|(_, _, txid)| echoed == Some(txid.as_slice()))
                else {
                    // Someone else's datagram on the shared socket.
                    continue;
                };
                match parse_binding_response(&buffer[..received], transaction_id) {
                    Ok(reflexive) => {
                        tracing::debug!(%server, %reflexive, "learned a reflexive address");
                        return Some(reflexive);
                    }
                    Err(error) => {
                        tracing::debug!(%error, "ignoring a datagram that is not our STUN response");
                    }
                }
            }
        }
    }
}

/// Whether a datagram is a plain RFC 5389 STUN Binding *response* — the
/// shape of a gather straggler: a losing server answering after the winner
/// returned, with no ICE message integrity, which is why str0m refuses it.
/// ICE's own STUN parses in str0m, so it never needs this check; a datagram
/// that fails str0m's parse *and* shows the cookie and a response type is
/// gather residue, not peer traffic.
pub(crate) fn is_plain_stun_response(datagram: &[u8]) -> bool {
    let Some(header) = datagram.get(..HEADER_LEN) else {
        return false;
    };
    let kind = u16::from_be_bytes([header[0], header[1]]);
    let cookie = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    cookie == MAGIC_COOKIE && (kind == BINDING_SUCCESS || kind == BINDING_ERROR)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{
        ATTR_MAPPED_ADDRESS, ATTR_XOR_MAPPED_ADDRESS, BINDING_SUCCESS, FAMILY_IPV4, FAMILY_IPV6,
        HEADER_LEN, IceConfig, MAGIC_COOKIE, Rejected, TRANSACTION_ID_LEN, binding_request,
        gather_reflexive, parse_binding_response,
    };
    use habilis_network_property::{Paths, Property, bytes, mutated, overwritten};
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};
    use tokio::net::UdpSocket;

    use std::future::{self, Future};
    use std::io::ErrorKind;
    use std::task::Poll;
    use std::{cell, io, net};
    use tokio::{task, time};
    const TXID: [u8; TRANSACTION_ID_LEN] = [9u8; TRANSACTION_ID_LEN];

    /// Build a Binding Success Response carrying one address attribute.
    fn response(attr_type: u16, value: &[u8], transaction_id: [u8; TRANSACTION_ID_LEN]) -> Vec<u8> {
        let mut attribute = Vec::new();
        attribute.extend_from_slice(&attr_type.to_be_bytes());
        attribute.extend_from_slice(&u16::try_from(value.len()).expect("small").to_be_bytes());
        attribute.extend_from_slice(value);
        while attribute.len() % 4 != 0 {
            attribute.push(0);
        }
        let mut message = Vec::new();
        message.extend_from_slice(&BINDING_SUCCESS.to_be_bytes());
        message.extend_from_slice(&u16::try_from(attribute.len()).expect("small").to_be_bytes());
        message.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
        message.extend_from_slice(&transaction_id);
        message.extend_from_slice(&attribute);
        message
    }

    /// `203.0.113.7:41234`, XOR-masked per RFC 5389 §15.2.
    fn xor_ipv4_value() -> Vec<u8> {
        let mask = MAGIC_COOKIE.to_be_bytes();
        let address = [203u8, 0, 113, 7];
        let port = 0xa112u16 ^ u16::try_from(MAGIC_COOKIE >> 16).expect("fits"); // 41234
        let mut value = vec![0, FAMILY_IPV4];
        value.extend_from_slice(&port.to_be_bytes());
        value.extend(address.iter().zip(mask).map(|(byte, mask)| byte ^ mask));
        value
    }

    #[test]
    fn prop_a_parse_of_any_datagram_does_not_panic() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(1024).check(|input| {
            let datagram = bytes(input, 0..=80)?;
            let _ = parse_binding_response(&datagram, &TXID);
            // The header of a reply to this request, so that the attributes are read.
            let _ = parse_binding_response(&response(ATTR_MAPPED_ADDRESS, &datagram, TXID), &TXID);
            Ok(())
        });
    }

    /// An edit of a reply is refused, or gives an address. A reply of another request is refused.
    #[test]
    fn prop_a_mutated_reply_of_another_request_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let valid = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), TXID);
        assert!(
            parse_binding_response(&valid, &TXID).is_ok(),
            "the reply parses"
        );
        let mut paths = Paths::default();
        Property::new(1024).check(|input| {
            // RFC 5389: the bytes after the declared body are not part of the message.
            let mut padded = valid.clone();
            padded.extend(bytes(input, 1..=40)?);
            assert_eq!(
                parse_binding_response(&padded, &TXID),
                parse_binding_response(&valid, &TXID),
                "the address of the reply: {padded:?}"
            );
            // The header stays, so that the edit gets to the attributes.
            let mut body_edited = valid[..HEADER_LEN].to_vec();
            body_edited.extend(overwritten(input, &valid[HEADER_LEN..])?);
            let edits = [
                mutated(input, &valid)?,
                overwritten(input, &valid)?,
                body_edited,
            ];
            for edited in edits {
                let accepted = parse_binding_response(&edited, &TXID).is_ok();
                if accepted {
                    // RFC 5389: the success type, the length of the body, the cookie, then the id.
                    assert_eq!(edited[..2], [0x01, 0x01], "a success response");
                    let declared = usize::from(u16::from_be_bytes([edited[2], edited[3]]));
                    assert!(HEADER_LEN + declared <= edited.len(), "the declared body");
                    assert_eq!(edited[4..8], [0x21, 0x12, 0xa4, 0x42], "the cookie");
                    assert_eq!(edited[8..HEADER_LEN], TXID, "the reply of this request");
                }
                paths.record(accepted);
            }
            Ok(())
        });
        paths.assert_both("parse_binding_response");
    }

    /// The address of a reply is the bytes of its attribute: XOR with the cookie and the request
    /// id for `XOR-MAPPED-ADDRESS`, as they are for `MAPPED-ADDRESS`, which counts when it is
    /// alone.
    #[test]
    fn prop_the_address_of_a_reply_is_the_bytes_of_its_attribute() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut mask = [0u8; 16];
        mask[..4].copy_from_slice(&[0x21, 0x12, 0xa4, 0x42]);
        mask[4..].copy_from_slice(&TXID);
        Property::new(256).check(|input| {
            let port: u16 = input.arbitrary()?;
            let address: [u8; 16] = input.arbitrary()?;
            let xored: bool = input.arbitrary()?;
            let (attribute, family, width) = (
                if xored {
                    ATTR_XOR_MAPPED_ADDRESS
                } else {
                    ATTR_MAPPED_ADDRESS
                },
                *input.choose(&[FAMILY_IPV4, FAMILY_IPV6])?,
                4,
            );
            let width = if family == FAMILY_IPV6 { 16 } else { width };
            let mut value = vec![0, family];
            value.extend_from_slice(&port.to_be_bytes());
            value.extend_from_slice(&address[..width]);
            let parsed = parse_binding_response(&response(attribute, &value, TXID), &TXID)
                .expect("a reply with 1 address parses");

            let port_mask = if xored { 0x2112 } else { 0 };
            let plain: Vec<u8> = address
                .iter()
                .zip(mask)
                .take(width)
                .map(|(byte, key)| if xored { byte ^ key } else { *byte })
                .collect();
            let ip = match <[u8; 4]>::try_from(plain.as_slice()) {
                Ok(octets) => net::IpAddr::from(octets),
                Err(_) => net::IpAddr::from(
                    <[u8; 16]>::try_from(plain.as_slice()).expect("4 or 16 bytes"),
                ),
            };
            assert_eq!(parsed, SocketAddr::new(ip, port ^ port_mask), "the address");
            Ok(())
        });
    }

    #[test]
    fn request_is_a_well_formed_binding_request() {
        let _guard = ::habilis_network_test_tracing::init();
        let request = binding_request(TXID);
        assert_eq!(
            request.len(),
            HEADER_LEN,
            "a binding request has the expected length"
        );
        assert_eq!(
            u16::from_be_bytes([request[0], request[1]]),
            0x0001,
            "the binding request has the binding method"
        );
        assert_eq!(
            u16::from_be_bytes([request[2], request[3]]),
            0,
            "the binding request has a body length of zero"
        );
        assert_eq!(
            &request[4..8],
            &MAGIC_COOKIE.to_be_bytes(),
            "the binding request carries the magic cookie"
        );
        assert_eq!(
            &request[8..],
            &TXID,
            "the binding request carries the transaction id"
        );
    }

    #[test]
    fn xor_mapped_ipv4_is_unmasked() {
        let _guard = ::habilis_network_test_tracing::init();
        let message = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), TXID);
        let address = parse_binding_response(&message, &TXID).expect("parse");
        assert_eq!(
            address,
            SocketAddr::from(([203, 0, 113, 7], 41234)),
            "an xor-mapped ipv4 address is unmasked"
        );
    }

    #[test]
    fn plain_mapped_address_is_accepted_as_a_fallback() {
        let _guard = ::habilis_network_test_tracing::init();
        // Older servers answer with the unXORed attribute; still usable.
        let mut value = vec![0, FAMILY_IPV4];
        value.extend_from_slice(&41234u16.to_be_bytes());
        value.extend_from_slice(&[203, 0, 113, 7]);
        let message = response(ATTR_MAPPED_ADDRESS, &value, TXID);
        let address = parse_binding_response(&message, &TXID).expect("parse");
        assert_eq!(
            address,
            SocketAddr::from(([203, 0, 113, 7], 41234)),
            "a plain mapped address is accepted as a fallback"
        );
    }

    #[test]
    fn xor_mapped_ipv6_masks_with_the_transaction_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut mask = [0u8; 16];
        mask[..4].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
        mask[4..].copy_from_slice(&TXID);
        let address: net::Ipv6Addr = "2001:db8::1".parse().expect("addr");
        let port = 0x1388u16 ^ u16::try_from(MAGIC_COOKIE >> 16).expect("fits"); // 5000
        let mut value = vec![0, FAMILY_IPV6];
        value.extend_from_slice(&port.to_be_bytes());
        let octets = address.octets();
        let masked = octets.iter().zip(mask).map(|(byte, mask)| byte ^ mask);
        value.extend(masked);
        let message = response(ATTR_XOR_MAPPED_ADDRESS, &value, TXID);
        let parsed = parse_binding_response(&message, &TXID).expect("parse");
        assert_eq!(
            parsed,
            SocketAddr::new(address.into(), 5000),
            "an xor-mapped ipv6 address masks with the transaction id"
        );
    }

    #[test]
    fn plain_stun_responses_are_recognized_and_peer_traffic_is_not() {
        let _guard = ::habilis_network_test_tracing::init();
        // A gather straggler: a well-formed Binding Success.
        let success = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), TXID);
        assert!(
            super::is_plain_stun_response(&success),
            "a plain stun response is recognized"
        );

        // A Binding Error Response counts too — a losing server can refuse.
        let mut error = success.clone();
        error[0..2].copy_from_slice(&0x0111u16.to_be_bytes());
        assert!(
            super::is_plain_stun_response(&error),
            "a second plain stun response is recognized"
        );

        // A Binding *Request* is not a response; neither is a wrong cookie.
        let request = binding_request(TXID);
        assert!(
            !super::is_plain_stun_response(&request),
            "peer traffic is not a plain stun response"
        );
        let mut bad_cookie = success.clone();
        bad_cookie[4] ^= 0xff;
        assert!(
            !super::is_plain_stun_response(&bad_cookie),
            "a short packet is not a plain stun response"
        );

        // Truncated garbage and DTLS-shaped bytes are peer traffic, not
        // gather residue.
        assert!(
            !super::is_plain_stun_response(&[]),
            "a packet without the magic cookie is not a plain stun response"
        );
        assert!(
            !super::is_plain_stun_response(&success[..HEADER_LEN - 1]),
            "a packet with the wrong method is not a plain stun response"
        );
        assert!(
            !super::is_plain_stun_response(&[
                0x16, 0xfe, 0xfd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            ]),
            "a packet with a bad length is not a plain stun response"
        );
    }

    #[test]
    fn a_reply_for_another_transaction_is_rejected() {
        let _guard = ::habilis_network_test_tracing::init();
        // Two handshakes can share a socket; matching on the transaction id is
        // what keeps one from stealing the other's answer.
        let message = response(
            ATTR_XOR_MAPPED_ADDRESS,
            &xor_ipv4_value(),
            [1u8; TRANSACTION_ID_LEN],
        );
        assert!(
            parse_binding_response(&message, &TXID).is_err(),
            "a reply for another transaction is rejected"
        );
    }

    #[test]
    fn malformed_responses_are_rejected() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(parse_binding_response(&[], &TXID).is_err(), "empty");
        assert!(
            parse_binding_response(&[0u8; HEADER_LEN], &TXID).is_err(),
            "not a success response"
        );

        // Right shape, wrong cookie.
        let mut bad_cookie = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), TXID);
        bad_cookie[4] ^= 0xff;
        assert!(
            parse_binding_response(&bad_cookie, &TXID).is_err(),
            "cookie"
        );

        // A success response with no address attribute at all.
        let empty = response(0x8022, b"habilis-network", TXID);
        assert!(parse_binding_response(&empty, &TXID).is_err(), "no address");
    }

    #[test]
    fn a_truncated_body_is_rejected_not_panicked_on() {
        let _guard = ::habilis_network_test_tracing::init();
        let full = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), TXID);
        for len in 0..full.len() {
            // A hostile or damaged server must produce an error, never a panic.
            let _ = parse_binding_response(&full[..len], &TXID);
        }
    }

    /// A mock STUN server on loopback: answers every Binding Request with the
    /// canonical `203.0.113.7:41234`, echoing the request's transaction id.
    async fn mock_server() -> (SocketAddr, task::JoinHandle<()>) {
        let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
        let address = socket.local_addr().expect("local addr");
        let task = tokio::spawn(async move {
            let mut buffer = [0u8; 1500];
            while let Ok((len, from)) = socket.recv_from(&mut buffer).await {
                if len < HEADER_LEN {
                    continue;
                }
                let transaction_id: [u8; TRANSACTION_ID_LEN] =
                    buffer[8..HEADER_LEN].try_into().expect("12 bytes");
                let message = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), transaction_id);
                let _ = socket.send_to(&message, from).await;
            }
        });
        (address, task)
    }

    #[test]
    fn gather_probes_servers_concurrently() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // The silent server comes first: the old sequential gather burned its
            // whole per-server timeout on it before even asking the live one.
            let silent = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let silent_addr = silent.local_addr().expect("local addr");
            let (live_addr, server) = mock_server().await;

            let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let config = IceConfig {
                stun_servers: vec![silent_addr.to_string(), live_addr.to_string()],
                stun_timeout: Duration::from_secs(2),
                ..IceConfig::host_only()
            };
            let start = Instant::now();
            let reflexive = gather_reflexive(&client, &config).await;
            let elapsed = start.elapsed();
            server.abort();
            drop(silent);

            assert_eq!(
                reflexive,
                Some("203.0.113.7:41234".parse().expect("addr")),
                "the live server's answer wins"
            );
            assert!(
                elapsed < Duration::from_secs(1),
                "gather took {elapsed:?}, so the dead server was waited out sequentially"
            );
        });
    }

    #[test]
    fn a_hung_resolver_does_not_delay_a_live_answer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // One name hangs in resolution forever, the other resolves at once
            // and its server answers within a millisecond. The answer must be
            // read as it arrives: parking the receive loop behind the resolver
            // re-taxes the connect path this gather sits on.
            let (live_addr, server) = mock_server().await;
            let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let config = IceConfig {
                stun_servers: vec!["hung.invalid:3478".to_owned(), live_addr.to_string()],
                stun_timeout: Duration::from_secs(2),
                ..IceConfig::host_only()
            };
            let start = Instant::now();
            let reflexive =
                super::gather_with_resolver(&client, &config, |name: String| async move {
                    if name.starts_with("hung") {
                        return future::pending().await;
                    }
                    let parsed: Option<SocketAddr> = name.parse().ok();
                    Ok(parsed)
                })
                .await;
            let elapsed = start.elapsed();
            server.abort();

            assert_eq!(
                reflexive,
                Some("203.0.113.7:41234".parse().expect("addr")),
                "a hung resolver does not delay a live answer"
            );
            assert!(
                elapsed < Duration::from_millis(500),
                "gather took {elapsed:?}: the hung resolver parked the receive loop"
            );
        });
    }

    #[test]
    fn a_late_resolution_still_gets_probed_within_the_budget() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // The name resolves after half the budget — past the old drain
            // deadline. The probe must still go out: forfeiting with unused
            // budget left loses the reflexive candidate for nothing.
            let (live_addr, server) = mock_server().await;
            let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let config = IceConfig {
                stun_servers: vec![live_addr.to_string()],
                stun_timeout: Duration::from_secs(2),
                ..IceConfig::host_only()
            };
            let reflexive =
                super::gather_with_resolver(&client, &config, |name: String| async move {
                    time::sleep(Duration::from_millis(1200)).await;
                    let parsed: Option<SocketAddr> = name.parse().ok();
                    Ok(parsed)
                })
                .await;
            server.abort();

            assert_eq!(
                reflexive,
                Some("203.0.113.7:41234".parse().expect("addr")),
                "a resolution landing after half the budget must still be probed"
            );
        });
    }

    /// A fake socket whose `recv_from` fails `errors_left` times before it
    /// delivers a Binding Success for the first probe sent through it — the
    /// shape Windows produces when dead servers' ICMP port-unreachables
    /// surface as receive errors while a live server's answer is in flight.
    struct StormySocket {
        errors_left: cell::Cell<usize>,
        sent: cell::RefCell<Vec<(Vec<u8>, SocketAddr)>>,
    }

    impl super::ProbeSocket for StormySocket {
        fn send_to(
            &self,
            buffer: &[u8],
            target: SocketAddr,
        ) -> impl Future<Output = io::Result<usize>> {
            future::ready(Ok(self.send(buffer, target)))
        }

        fn recv_from(
            &self,
            buffer: &mut [u8],
        ) -> impl Future<Output = io::Result<(usize, SocketAddr)>> {
            // A socket that nothing was sent through has nothing to read yet, so the read waits, as
            // a real one does. Ready at once, it raced the resolver's probe in the `select!` of the
            // gather, and it could win before the probe went out.
            future::poll_fn(move |_| {
                if self.errors_left.get() == 0 && self.sent.borrow().is_empty() {
                    return Poll::Pending;
                }
                Poll::Ready(self.receive(buffer))
            })
        }
    }

    impl StormySocket {
        fn send(&self, buffer: &[u8], target: SocketAddr) -> usize {
            self.sent.borrow_mut().push((buffer.to_vec(), target));
            buffer.len()
        }

        fn receive(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
            if self.errors_left.get() > 0 {
                self.errors_left.set(self.errors_left.get() - 1);
                return Err(io::Error::from(ErrorKind::ConnectionReset));
            }
            let (request, from) = self
                .sent
                .borrow()
                .first()
                .cloned()
                .expect("a probe was sent before anything was received");
            let transaction_id: [u8; TRANSACTION_ID_LEN] =
                request[8..HEADER_LEN].try_into().expect("12 bytes");
            let message = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), transaction_id);
            buffer[..message.len()].copy_from_slice(&message);
            Ok((message.len(), from))
        }
    }

    #[test]
    fn an_error_burst_does_not_abort_a_gather_with_a_live_probe() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // A burst of receive errors must not discard a live server's pending
            // answer: the deadline already bounds the loop, so giving up early
            // buys nothing and costs the only NAT-crossing candidate.
            let socket = StormySocket {
                errors_left: cell::Cell::new(10),
                sent: cell::RefCell::new(Vec::new()),
            };
            let config = IceConfig {
                stun_servers: vec!["203.0.113.9:3478".to_owned()],
                stun_timeout: Duration::from_secs(2),
                ..IceConfig::host_only()
            };
            let reflexive =
                super::gather_with_resolver(&socket, &config, |name: String| async move {
                    let parsed: Option<SocketAddr> = name.parse().ok();
                    Ok(parsed)
                })
                .await;
            assert_eq!(
                reflexive,
                Some("203.0.113.7:41234".parse().expect("addr")),
                "receive errors ended the gather while the answer was still coming"
            );
        });
    }

    /// A resolver that answers after the error burst is over: the socket then has nothing to read
    /// until the probe goes out, and the gather must wait for the resolver rather than read first.
    #[test]
    fn a_resolver_slower_than_the_error_burst_still_gets_its_answer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let socket = StormySocket {
                errors_left: cell::Cell::new(10),
                sent: cell::RefCell::new(Vec::new()),
            };
            let config = IceConfig {
                stun_servers: vec!["203.0.113.9:3478".to_owned()],
                stun_timeout: Duration::from_secs(2),
                ..IceConfig::host_only()
            };
            let reflexive =
                super::gather_with_resolver(&socket, &config, |name: String| async move {
                    time::sleep(Duration::from_millis(300)).await;
                    let parsed: Option<SocketAddr> = name.parse().ok();
                    Ok(parsed)
                })
                .await;
            assert_eq!(
                reflexive,
                Some("203.0.113.7:41234".parse().expect("addr")),
                "the answer to a probe sent after the error burst was lost"
            );
        });
    }

    /// A mock server that listens on one socket but answers from another —
    /// the multi-homed / anycast / rewritten-return-path case. The reply
    /// carries the correct transaction id; only the source address differs
    /// from the one probed.
    async fn sideways_server() -> (SocketAddr, task::JoinHandle<()>) {
        let listen = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
        let address = listen.local_addr().expect("local addr");
        let task = tokio::spawn(async move {
            let reply_from = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let mut buffer = [0u8; 1500];
            while let Ok((len, from)) = listen.recv_from(&mut buffer).await {
                if len < HEADER_LEN {
                    continue;
                }
                let transaction_id: [u8; TRANSACTION_ID_LEN] =
                    buffer[8..HEADER_LEN].try_into().expect("12 bytes");
                let message = response(ATTR_XOR_MAPPED_ADDRESS, &xor_ipv4_value(), transaction_id);
                let _ = reply_from.send_to(&message, from).await;
            }
        });
        (address, task)
    }

    #[test]
    fn a_reply_from_a_rewritten_source_address_still_counts() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (address, server) = sideways_server().await;
            let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let config = IceConfig {
                stun_servers: vec![address.to_string()],
                stun_timeout: Duration::from_millis(500),
                ..IceConfig::host_only()
            };
            let reflexive = gather_reflexive(&client, &config).await;
            server.abort();
            assert_eq!(
                reflexive,
                Some("203.0.113.7:41234".parse().expect("addr")),
                "the echoed transaction id identifies the reply; the source address does not"
            );
        });
    }

    #[test]
    fn gather_returns_none_when_no_server_answers() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let silent = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let silent_addr = silent.local_addr().expect("local addr");
            let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
            let config = IceConfig {
                stun_servers: vec![silent_addr.to_string()],
                stun_timeout: Duration::from_millis(300),
                ..IceConfig::host_only()
            };
            let reflexive = gather_reflexive(&client, &config).await;
            drop(silent);
            assert_eq!(
                reflexive, None,
                "gathering gives no reflexive address when no server answers"
            );
        });
    }

    /// A message that is shorter than its header, or whose body is shorter than the header announces, is
    /// refused for that, whatever the length it announces.
    #[test]
    fn a_message_cut_short_is_refused_for_being_cut_short() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut message = [0u8; HEADER_LEN + 12];
        message[0..2].copy_from_slice(&0x0101u16.to_be_bytes());
        message[2..4].copy_from_slice(&40u16.to_be_bytes());
        message[4..8].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
        message[8..HEADER_LEN].copy_from_slice(&TXID);

        assert_eq!(
            parse_binding_response(&message[..HEADER_LEN - 1], &TXID),
            Err(Rejected::ShortHeader),
            "less than a header is short"
        );
        for given in [HEADER_LEN, HEADER_LEN + 5, HEADER_LEN + 12] {
            assert_eq!(
                parse_binding_response(&message[..given], &TXID),
                Err(Rejected::TruncatedBody),
                "a body shorter than the 40 bytes announced is truncated"
            );
        }
    }
}
