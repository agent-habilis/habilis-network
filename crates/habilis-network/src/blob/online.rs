use iroh::Endpoint;

use tokio::time;

use crate::util::tuning::MINT_ONLINE_WAIT;

/// Best-effort wait (at most [`MINT_ONLINE_WAIT`]) for the endpoint to publish reachable
/// addresses, so a freshly-minted ticket resolves immediately. Never blocks forever.
pub(crate) async fn wait_online(endpoint: &Endpoint) {
    let _ = time::timeout(MINT_ONLINE_WAIT, endpoint.online()).await;
}
