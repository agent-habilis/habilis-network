use std::future;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use habilis_network::iroh::RelayUrl;
use iroh_relay::server::{Access, AccessControl, ClientRequest, RelayConfig, Server, ServerConfig};

/// The access rule of a relay that can be full: then it refuses each new client, and the clients
/// that it has stay.
#[derive(Debug)]
struct Gate {
    /// The test sets it and the relay reads it, so both own it.
    full: Arc<AtomicBool>,
}

impl AccessControl for Gate {
    fn on_connect(&self, _request: &ClientRequest) -> impl Future<Output = Access> + Send {
        future::ready(if self.full.load(Ordering::SeqCst) {
            Access::Deny {
                reason: Some("relay full".to_owned()),
            }
        } else {
            Access::Allow
        })
    }
}

/// A plain-HTTP relay on a loopback port, with the flag that makes it full.
pub(crate) async fn spawn_relay_that_fills() -> (RelayUrl, Server, Arc<AtomicBool>) {
    // The relay reads the flag that the test sets.
    let full = Arc::new(AtomicBool::new(false));
    let mut relay = RelayConfig::new((Ipv4Addr::LOCALHOST, 0));
    // The relay config takes a shared access rule.
    relay.access = Arc::new(Gate {
        full: Arc::clone(&full),
    });
    let mut config = ServerConfig::default();
    config.relay = Some(relay);
    config.quic = None;
    let server = Server::spawn(config).await.expect("local relay");
    let address = server.http_addr().expect("the relay serves HTTP");
    let url = format!("http://{address}/")
        .parse()
        .expect("a literal http URL parses");
    (url, server, full)
}
