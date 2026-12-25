/// How a rung of the default list reaches its relay, and so whether the relay answers QUIC
/// address discovery.
///
/// # Examples
///
/// A tunnel rung has no port for QUIC address discovery.
///
/// ```
/// use habilis_network::RelayPath;
///
/// assert_eq!(RelayPath::Tunnel.qad_port(), None);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RelayPath {
    /// The relay faces the internet, and it answers QUIC address discovery on a UDP port.
    Direct {
        /// The UDP port of the QUIC address discovery of the relay.
        qad_port: u16,
    },
    /// The relay is behind an HTTP tunnel. The tunnel carries no UDP, so the relay answers no
    /// QUIC address discovery.
    Tunnel,
}

impl RelayPath {
    /// The UDP port of the QUIC address discovery of the relay, or `None` for a tunnel rung.
    #[must_use]
    pub fn qad_port(self) -> Option<u16> {
        match self {
            Self::Direct { qad_port } => Some(qad_port),
            Self::Tunnel => None,
        }
    }
}
