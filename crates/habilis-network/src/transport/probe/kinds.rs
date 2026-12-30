//! The kinds of path, and how they rank.

use super::path_kind::PathKind;
use crate::topology::{OpenPath, PathLabel};

use iroh::endpoint::Connection;

pub(crate) fn path_list(connection: &Connection) -> Vec<String> {
    connection
        .paths()
        .iter()
        .map(|path| {
            format!(
                "{:?}{}",
                path.remote_addr(),
                if path.is_selected() { " selected" } else { "" }
            )
        })
        .collect()
}

pub(crate) fn selected_kind(connection: &Connection) -> PathKind {
    connection
        .paths()
        .iter()
        .find(iroh::endpoint::Path::is_selected)
        .map_or(PathKind::None, |path| kind_of(&path))
}

/// The kind of one path.
fn kind_of(path: &iroh::endpoint::Path<'_>) -> PathKind {
    if path.is_ip() {
        PathKind::Ip
    } else if path.is_relay() {
        PathKind::Relay
    } else if let iroh::TransportAddr::Custom(address) = path.remote_addr() {
        custom_kind(address.id())
    } else {
        // A kind of address that iroh does not have today.
        PathKind::Multihop
    }
}

/// The open paths of `connection`, each with its round trip. A path with nothing received has none:
/// its round trip is then the first guess of QUIC and no measure.
pub(crate) fn open_paths(connection: &Connection) -> Vec<OpenPath> {
    let paths = connection.paths();
    paths
        .iter()
        .map(|path| {
            let stats = path.stats();
            OpenPath {
                label: PathLabel::from(kind_of(&path)),
                selected: path.is_selected(),
                rtt: (stats.udp_rx.datagrams > 0).then_some(stats.rtt),
            }
        })
        .collect()
}

/// Pure: the kind of a custom path by the id of its transport.
pub(crate) fn custom_kind(id: u64) -> PathKind {
    if id == habilis_network_iroh_webrtc_transport::WEBRTC_TRANSPORT_ID {
        PathKind::WebRtc
    } else {
        PathKind::Multihop
    }
}

/// Pure: the kind that stands for a peer whose connections read as `kinds`: the best of them, in
/// the order of the ladder (IP, a session, multihop, the relay), and `None` when no connection has
/// a selected path yet. iroh selects a path per connection, and a link that is still on the relay
/// can sit beside a connection that is already direct: the first reading must not speak for the
/// pair. The order is the ladder's: do not reorder it (`path_action` relies on `[WebRtc, Ip]`
/// reading IP).
pub(crate) fn best_kind(kinds: impl IntoIterator<Item = PathKind>) -> Option<PathKind> {
    let rank = |kind: &PathKind| match kind {
        PathKind::Ip => 0,
        PathKind::WebRtc => 1,
        PathKind::Multihop => 2,
        PathKind::Relay => 3,
        PathKind::None => 4,
    };
    kinds
        .into_iter()
        .filter(|kind| *kind != PathKind::None)
        .min_by_key(rank)
}

/// Pure: whether any connection with a selected path reads as something below IP. A session
/// that one connection rides is in use, whatever the others read: [`best_kind`] would read IP
/// for `[Ip, WebRtc]`, and the session must stay.
pub(crate) fn any_not_ip(kinds: impl IntoIterator<Item = PathKind>) -> bool {
    kinds
        .into_iter()
        .any(|kind| !matches!(kind, PathKind::Ip | PathKind::None))
}

/// Pure: the kind of a pair's selected path, from the watcher's last report if it
/// has one, else from any live connection of the admission table. A pair that only
/// gossips has no pooled connection and so no watcher, but its gossip connection
/// is in the table.
pub(crate) fn pair_kind(watched: Option<PathKind>, admitted: Option<PathKind>) -> Option<PathKind> {
    watched.filter(|kind| *kind != PathKind::None).or(admitted)
}
