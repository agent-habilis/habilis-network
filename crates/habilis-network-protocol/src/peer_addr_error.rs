//! `PeerInfo` address wire codec.
//!
//! A `PeerInfo` message body carries the author's iroh `EndpointAddr`
//! as JSON so peers can dial each other directly. This is mesh-
//! formation plumbing, distinct from the mesh-id codec
//! (`protocol::meshes`) — kept in its own module so the two never get
//! conflated.

use std::collections::BTreeSet;
use std::net::{SocketAddr, SocketAddrV6};

use std::error::Error;
use std::fmt;

use iroh_base::{EndpointAddr, EndpointId, RelayUrl};

/// Serialize an `EndpointAddr` to a JSON value for `PeerInfo` messages.
///
/// # Examples
///
/// The JSON that this writes reads back to the same endpoint id.
///
/// ```
/// use habilis_network_protocol::iroh_base::{EndpointAddr, SecretKey};
/// use habilis_network_protocol::peer_addr_error::{endpoint_addr_from_json, endpoint_addr_to_json};
///
/// let id = SecretKey::from_bytes(&[5u8; 32]).public();
/// let json = endpoint_addr_to_json(&EndpointAddr::new(id));
/// let (back, _) = endpoint_addr_from_json(&json).expect("the JSON round trips");
/// assert_eq!(back, id);
/// ```
pub fn endpoint_addr_to_json(address: &EndpointAddr) -> serde_json::Value {
    // The text of a socket has no IPv6 flow label, and a reader sets it to 0. The sockets are written as a reader holds them (the label at 0,
    // each once, in its order), so the JSON reads back to the same JSON.
    let sockets: BTreeSet<SocketAddr> = address
        .ip_addrs()
        .map(|&socket| without_flow_label(socket))
        .collect();
    let ips: Vec<String> = sockets.iter().map(ToString::to_string).collect();
    let relay: Option<String> = address.relay_urls().next().map(ToString::to_string);
    serde_json::json!({
        "id": address.id.to_string(),
        "ips": ips,
        "relay": relay,
    })
}

/// The socket with the `IPv6` flow label at 0, as a reader of its text gets it.
fn without_flow_label(socket: SocketAddr) -> SocketAddr {
    match socket {
        SocketAddr::V6(v6) => {
            SocketAddr::V6(SocketAddrV6::new(*v6.ip(), v6.port(), 0, v6.scope_id()))
        }
        SocketAddr::V4(_) => socket,
    }
}

/// Why a JSON value does not decode to an endpoint address.
///
/// # Examples
///
/// JSON with no endpoint id returns this error.
///
/// ```
/// use habilis_network_protocol::peer_addr_error::{PeerAddrError, endpoint_addr_from_json};
///
/// let error = endpoint_addr_from_json(&serde_json::json!({})).unwrap_err();
/// assert!(matches!(error, PeerAddrError::Missing(_)));
/// ```
#[derive(Debug)]
#[non_exhaustive]
#[must_use]
pub enum PeerAddrError {
    /// The JSON has no endpoint id.
    Missing(&'static str),
    /// The endpoint id does not parse.
    Source {
        /// The step that failed.
        step: &'static str,
        /// The error of the id parser.
        source: Box<dyn Error + Send + Sync>,
    },
}

impl fmt::Display for PeerAddrError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing(message) => formatter.write_str(message),
            Self::Source { step, .. } => formatter.write_str(step),
        }
    }
}

impl Error for PeerAddrError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Source { source, .. } => Some(source.as_ref()),
            Self::Missing(_) => None,
        }
    }
}

/// Deserialize an `EndpointAddr` from a JSON value produced by `endpoint_addr_to_json`.
/// # Errors
/// # Errors
/// [`PeerAddrError::Missing`] when the JSON has no endpoint id, or
/// [`PeerAddrError::Source`] when the id does not parse.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::peer_addr_error::endpoint_addr_from_json;
///
/// let result = endpoint_addr_from_json(&serde_json::json!({}));
/// assert!(result.is_err());
/// ```
pub fn endpoint_addr_from_json(
    json: &serde_json::Value,
) -> Result<(EndpointId, EndpointAddr), PeerAddrError> {
    let id_str = json["id"]
        .as_str()
        .ok_or(PeerAddrError::Missing("missing id"))?;
    let endpoint_id: EndpointId = id_str.parse().map_err(|error| PeerAddrError::Source {
        step: "invalid EndpointId",
        source: Box::new(error),
    })?;
    let mut address = EndpointAddr::new(endpoint_id);
    if let Some(ips) = json["ips"].as_array() {
        for ip in ips {
            let socket: Option<SocketAddr> = ip.as_str().and_then(|text| text.parse().ok());
            if let Some(socket) = socket {
                address = address.with_ip_addr(socket);
            }
        }
    }
    let url: Option<RelayUrl> = json["relay"].as_str().and_then(|relay| relay.parse().ok());
    if let Some(url) = url {
        address = address.with_relay_url(url);
    }
    Ok((endpoint_id, address))
}

#[cfg(test)]
mod tests {
    use super::{PeerAddrError, endpoint_addr_from_json, endpoint_addr_to_json};
    use iroh_base::{EndpointAddr, SecretKey};
    use std::error::Error;
    use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};

    /// The JSON of an address is a fixed point of a read and a write: two sockets that differ only in the `IPv6` flow label, which the text of a
    /// socket does not carry, are written once, in the order that a reader writes them back.
    #[test]
    fn the_json_of_an_address_reads_back_to_the_same_json_when_two_sockets_differ_only_in_the_flow_label()
     {
        let id = SecretKey::from_bytes(&[7u8; 32]).public();
        let ip = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
        let address = EndpointAddr::new(id)
            .with_ip_addr(SocketAddr::V6(SocketAddrV6::new(ip, 4433, 0, 1)))
            .with_ip_addr(SocketAddr::V6(SocketAddrV6::new(ip, 4433, 1, 0)))
            .with_ip_addr(SocketAddr::V6(SocketAddrV6::new(ip, 4433, 2, 1)));

        let written = endpoint_addr_to_json(&address);
        let (_, read) = endpoint_addr_from_json(&written).expect("the JSON reads back");

        assert_eq!(
            endpoint_addr_to_json(&read),
            written,
            "read then write gives the same JSON"
        );
        assert_eq!(
            written["ips"].as_array().map(Vec::len),
            Some(2),
            "one text per socket text"
        );
    }

    /// An error with a failing step names its cause through `source`, and one that misses a field names none.
    #[test]
    fn a_peer_address_error_names_its_cause_when_it_has_one() {
        let caused = PeerAddrError::Source {
            step: "bad id",
            source: "not base32".into(),
        };
        let cause = Error::source(&caused).expect("a cause");
        assert_eq!(cause.to_string(), "not base32", "the cause of the step");

        let missing = PeerAddrError::Missing("no id");
        assert!(Error::source(&missing).is_none(), "no cause to name");
    }
}
