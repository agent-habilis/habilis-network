use iroh::protocol::{DynProtocolHandler, ProtocolHandler};

use std::vec;
/// The ALPNs that a multihop handle serves beside its own, each with its handler.
///
/// Each handler is any [`ProtocolHandler`]. The set boxes it once, so a caller passes
/// handlers of different types one by one.
///
/// # Examples
///
/// A protocol set serves a handler on a live endpoint, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_transport_util::ProtocolSet;
/// use iroh::protocol::ProtocolHandler;
///
/// # fn demo<Handler: ProtocolHandler>(set: ProtocolSet, handler: Handler) -> ProtocolSet {
/// set.protocol(b"chat".to_vec(), handler)
/// # }
/// ```
#[derive(Debug, Default)]
pub struct ProtocolSet(pub(crate) Vec<(Vec<u8>, Box<dyn DynProtocolHandler>)>);

impl ProtocolSet {
    /// Serve `handler` on `alpn`, beside the multihop ALPNs.
    #[must_use]
    pub fn protocol<Handler: ProtocolHandler>(mut self, alpn: Vec<u8>, handler: Handler) -> Self {
        self.0.push((alpn, Box::new(handler)));
        self
    }
}

impl IntoIterator for ProtocolSet {
    type Item = (Vec<u8>, Box<dyn DynProtocolHandler>);
    type IntoIter = vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use iroh::endpoint::Connection;
    use iroh::protocol::{AcceptError, ProtocolHandler};

    use super::ProtocolSet;

    /// A handler that accepts nothing, for a set to hold.
    #[derive(Debug)]
    struct Idle;

    impl ProtocolHandler for Idle {
        fn accept(
            &self,
            _connection: Connection,
        ) -> impl Future<Output = Result<(), AcceptError>> + Send {
            future::ready(Ok(()))
        }
    }

    /// A set iterates the protocols that were added to it, each with its ALPN, in the order they were added.
    #[test]
    fn a_set_iterates_the_protocols_it_was_given_in_order() {
        let first = ProtocolSet::default().protocol(b"a/1".to_vec(), Idle);
        let set = first.protocol(b"b/1".to_vec(), Idle);
        let mut alpns: Vec<Vec<u8>> = Vec::new();
        for (alpn, _handler) in set {
            alpns.push(alpn);
        }
        assert_eq!(
            alpns,
            [b"a/1".to_vec(), b"b/1".to_vec()],
            "the set lost or reordered a protocol"
        );
    }
}
