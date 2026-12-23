//! The multihop cells: real multihop nodes on loopback, the application
//! endpoints sharing only the multihop transport, so the bytes cross the
//! underlay hop by hop.

use std::net::SocketAddr;

use habilis_network_iroh_multihop_transport::{
    AppId, HandleConfig, MultihopHandle, underlay_secret,
};
use habilis_network_iroh_webrtc_transport::bench::{BENCH_ALPN, Bench};
use habilis_network_iroh_webrtc_transport::iroh::endpoint::presets;
use habilis_network_iroh_webrtc_transport::iroh::protocol::Router;
use habilis_network_iroh_webrtc_transport::iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey,
};

use super::Args;
use super::native::ladder_measure;
use super::run::{Measured, Outcome};

/// Uniform link cost. With one route the value does not matter.
const COST: u32 = 10;

/// An application endpoint whose only transport is multihop, with its
/// routing handle.
struct Node {
    app: Endpoint,
    handle: MultihopHandle,
    id: EndpointId,
}

/// What a multihop cell has opened so far. The cell closes it all at its end, whatever the
/// outcome: a dropped endpoint makes iroh log an error and abort its connections, in a bench run
/// as in a test.
#[derive(Default)]
struct Open {
    routers: Vec<Router>,
    handles: Vec<MultihopHandle>,
    endpoints: Vec<Endpoint>,
}

impl Open {
    /// The router of the bench server first, which closes the endpoint that it serves on, then the
    /// multihop handles, then the application endpoints that are left.
    async fn close(self) {
        for router in self.routers {
            drop(router.shutdown().await);
        }
        for handle in &self.handles {
            handle.close().await;
        }
        for endpoint in &self.endpoints {
            endpoint.close().await;
        }
    }
}

/// The loopback underlay of a node, on the key derived from the node's own.
async fn underlay(secret: &SecretKey) -> Result<Endpoint, String> {
    let loopback: SocketAddr = "127.0.0.1:0".parse().expect("a literal loopback address");
    Endpoint::builder(presets::Minimal)
        .secret_key(underlay_secret(secret))
        .relay_mode(RelayMode::Disabled)
        .bind_addr(loopback)
        .map_err(|error| format!("bind address refused: {error:#}"))?
        .bind()
        .await
        .map_err(|error| format!("underlay bind failed: {error:#}"))
}

async fn node(open: &mut Open, secret: SecretKey) -> Result<Node, String> {
    let handle = hop(open, &secret).await?;
    let app = Endpoint::builder(presets::Minimal)
        .secret_key(secret.clone())
        .relay_mode(RelayMode::Disabled)
        .preset(handle.clone())
        .clear_ip_transports()
        .clear_relay_transports()
        .bind()
        .await
        .map_err(|error| format!("app bind failed: {error:#}"))?;
    open.endpoints.push(app.clone());
    Ok(Node {
        app,
        handle,
        id: secret.public(),
    })
}

/// A member that only forwards: an underlay and a routing handle, with no
/// application endpoint.
async fn hop(open: &mut Open, secret: &SecretKey) -> Result<MultihopHandle, String> {
    let underlay = underlay(secret).await?;
    match MultihopHandle::new(secret, underlay.clone(), HandleConfig::default()) {
        Ok(handle) => {
            open.handles.push(handle.clone());
            Ok(handle)
        }
        Err(error) => {
            underlay.close().await;
            Err(format!("multihop handle failed: {error:#}"))
        }
    }
}

fn secret(seed: u8) -> SecretKey {
    SecretKey::from_bytes(&[seed; 32])
}

fn require_forwarded(cells: u64) -> Result<(), String> {
    if cells == 0 {
        return Err(
            "the third member forwarded no cells: this is not a three-node path".to_owned(),
        );
    }
    Ok(())
}

/// Two nodes with a direct underlay link between them.
pub(crate) async fn ladder_multihop_direct(args: &Args) -> Outcome {
    let mut open = Open::default();
    let outcome = Box::pin(direct(args, &mut open)).await.into();
    open.close().await;
    outcome
}

async fn direct(args: &Args, open: &mut Open) -> Result<Measured, String> {
    let run = async {
        let alice = node(open, secret(1)).await?;
        let bob = node(open, secret(2)).await?;
        // Every member learns the vector of every other, as gossip does in a mesh: each node picks the next hop of
        // a cell from its own table, and the reply of bob needs the vector of alice in the table of bob.
        let vectors = [
            alice.handle.link_vector(vec![(AppId::new(bob.id), COST)]),
            bob.handle.link_vector(vec![(AppId::new(alice.id), COST)]),
        ];
        for handle in [&alice.handle, &bob.handle] {
            for vector in &vectors {
                let _ = handle.feed_topology(vector.clone());
            }
        }
        open.routers.push(
            Router::builder(bob.app.clone())
                .accept(BENCH_ALPN, Bench::new())
                .spawn(),
        );
        ladder_measure(&alice.app, EndpointAddr::from(bob.id), args, 0.0).await
    };
    run.await
}

/// Two nodes with a third member between them: every cell crosses the third.
pub(crate) async fn ladder_multihop_third(args: &Args) -> Outcome {
    let mut open = Open::default();
    let outcome = Box::pin(third(args, &mut open)).await.into();
    open.close().await;
    outcome
}

async fn third(args: &Args, open: &mut Open) -> Result<Measured, String> {
    let run = async {
        let alice = node(open, secret(11)).await?;
        let third = hop(open, &secret(12)).await?;
        let third_id = secret(12).public();
        let bob = node(open, secret(13)).await?;
        // Every member learns the vector of every other, as gossip does in a mesh: a hop resolves
        // the next hop's address from the vector that hop signed.
        let vectors = [
            alice.handle.link_vector(vec![(AppId::new(third_id), COST)]),
            third.link_vector(vec![
                (AppId::new(alice.id), COST),
                (AppId::new(bob.id), COST),
            ]),
            bob.handle.link_vector(vec![(AppId::new(third_id), COST)]),
        ];
        for handle in [&alice.handle, &third, &bob.handle] {
            for vector in &vectors {
                let _ = handle.feed_topology(vector.clone());
            }
        }
        open.routers.push(
            Router::builder(bob.app.clone())
                .accept(BENCH_ALPN, Bench::new())
                .spawn(),
        );
        let measured = ladder_measure(&alice.app, EndpointAddr::from(bob.id), args, 0.0).await?;
        require_forwarded(third.forwarded_cells())?;
        Ok(measured)
    };
    run.await
}

#[cfg(test)]
mod tests {
    use super::{Args, Outcome, ladder_multihop_direct, ladder_multihop_third, require_forwarded};
    use crate::bench::Direction;

    fn small_args() -> Args {
        Args {
            only: Vec::new(),
            skip: Vec::new(),
            shuffle: false,
            seed: None,
            max_load: None,
            bytes: 64 * 1024,
            rounds: 2,
            direction: Direction::Down,
            list: false,
            json: None,
        }
    }

    #[test]
    fn the_direct_multihop_cell_is_on_the_multihop_path_with_round_trips() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let Outcome::Ok(measured) = ladder_multihop_direct(&small_args()).await else {
                panic!("the direct multihop cell did not measure");
            };

            assert_eq!(measured.path, "multihop");
            assert!(measured.rtt.is_some());
        });
    }

    #[test]
    fn the_third_member_cell_is_on_the_multihop_path_through_the_third() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let Outcome::Ok(measured) = ladder_multihop_third(&small_args()).await else {
                panic!("the third-member multihop cell did not measure");
            };

            assert_eq!(measured.path, "multihop");
            assert!(measured.rtt.is_some());
        });
    }

    /// A "via a third member" number from a run where the third forwarded
    /// nothing would be a direct number with the wrong name.
    #[test]
    fn a_third_member_that_forwarded_nothing_is_an_error() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(require_forwarded(0).is_err());
        assert!(require_forwarded(1).is_ok());
    }
}
