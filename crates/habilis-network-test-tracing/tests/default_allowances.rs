//! Three WARNs of iroh are allowed in every test, because no test can avoid them: two of the relay actor, which the design
//! of the beacon (an eventual single co-host) makes possible, and one of the router, which another process of the host makes
//! when it dials a port of the test. A test need not allow them, and a required expectation of the same message still fails
//! when the message does not come. Any other WARN of these targets still fails.

use std::panic::AssertUnwindSafe;

const RELAY_ACTOR: &str = "iroh::socket::transports::relay::actor";

fn panic_text(body: impl FnOnce() + Send) -> Option<String> {
    let err = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(body)).err()?;
    let text: Option<&String> = err.downcast_ref();
    text.cloned()
}

#[test]
fn the_relay_that_displaces_a_second_endpoint_with_the_same_id_is_allowed() {
    let _log = habilis_network_test_tracing::init();
    tracing::warn!(
        target: "iroh::socket::transports::relay::actor",
        "Relay server reports problem: Another endpoint connected with the same endpoint id. No more messages will be received."
    );
}

#[test]
fn the_relay_actor_that_winds_down_while_reconnecting_is_allowed() {
    let _log = habilis_network_test_tracing::init();
    tracing::warn!(
        target: "iroh::socket::transports::relay::actor",
        "Priority inbox closed, shutdown."
    );
}

#[test]
fn a_dial_of_another_process_with_an_unknown_protocol_is_allowed() {
    let _log = habilis_network_test_tracing::init();
    tracing::warn!(
        target: "iroh::protocol",
        "Ignoring connection: accepting failed: the cryptographic handshake failed: error 120: peer doesn't support any known protocol"
    );
}

#[test]
fn another_warn_of_the_router_still_fails() {
    let text = panic_text(|| {
        let _log = habilis_network_test_tracing::init();
        tracing::warn!(
            target: "iroh::protocol",
            "Ignoring connection: unsupported ALPN protocol"
        );
    });
    let text = text.expect("the guard must panic");
    assert!(text.contains("unexpected WARN"), "{text}");
    assert!(text.contains("iroh::protocol"), "{text}");
}

#[test]
fn another_warn_of_the_relay_actor_still_fails() {
    let text = panic_text(|| {
        let _log = habilis_network_test_tracing::init();
        tracing::warn!(
            target: "iroh::socket::transports::relay::actor",
            "relay connection lost for another reason"
        );
    });
    let text = text.expect("the guard must panic");
    assert!(text.contains("unexpected WARN"), "{text}");
    assert!(text.contains(RELAY_ACTOR), "{text}");
}

#[test]
fn a_required_expectation_of_an_allowed_message_still_fails_when_it_does_not_come() {
    let text = panic_text(|| {
        let log = habilis_network_test_tracing::init();
        log.expect_warn(RELAY_ACTOR, "Priority inbox closed, shutdown.");
    });
    let text = text.expect("the guard must panic");
    assert!(text.contains("expected WARN"), "{text}");
}

#[test]
fn a_required_expectation_of_an_allowed_message_passes_when_it_comes() {
    let log = habilis_network_test_tracing::init();
    log.expect_warn(RELAY_ACTOR, "Priority inbox closed, shutdown.");
    tracing::warn!(
        target: "iroh::socket::transports::relay::actor",
        "Priority inbox closed, shutdown."
    );
}
