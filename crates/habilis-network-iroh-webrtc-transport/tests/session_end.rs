//! A session ends one time on each side. This file holds one test: it reads the captured log of the
//! whole test program.

use std::time::Duration;

use habilis_network_iroh_webrtc_transport::{IceConfig, WebRtcTransport, answer_with, offer_with};
use iroh::SecretKey;
use tokio::time;

const JSEP_DEADLINE: Duration = Duration::from_secs(30);

#[test]
fn a_detach_ends_each_side_one_time() -> anyhow::Result<()> {
    let guard =
        habilis_network_test_tracing::init_capturing("habilis_network_iroh_webrtc_transport=debug");
    habilis_network_test_tracing::run(guard, async {
        let id_client = SecretKey::generate().public();
        let id_server = SecretKey::generate().public();
        let transport_client = WebRtcTransport::new(id_client);
        let transport_server = WebRtcTransport::new(id_server);

        let (pending_offer, offer_env) = offer_with(id_client, &IceConfig::host_only()).await?;
        let (pending_answer, answer_env) =
            answer_with(id_server, &offer_env, &IceConfig::host_only()).await?;
        let (client_session, server_session) = tokio::join!(
            pending_offer.complete(&answer_env, JSEP_DEADLINE),
            pending_answer.complete(JSEP_DEADLINE),
        );
        transport_client.attach(id_server, client_session?)?;
        transport_server.attach(id_client, server_session?)?;
        assert!(
            transport_client.detach(&id_server),
            "the client had a session"
        );

        // Long enough for a second end of one side to reach the log.
        time::sleep(Duration::from_secs(2)).await;
        let logs = habilis_network_test_tracing::captured_logs();
        let ends: Vec<&str> = logs
            .lines()
            .filter(|line| {
                line.contains("webrtc session closed") || line.contains("webrtc session failed")
            })
            .collect();
        assert_eq!(ends.len(), 2, "one end for each side: {ends:#?}");
        Ok(())
    })
}
