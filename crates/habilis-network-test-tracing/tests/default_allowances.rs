//! Two WARNs of the relay actor of iroh are allowed in every test, because the design of the beacon (an eventual single
//! co-host) makes them possible and no test can avoid them. A test need not allow them, and a required expectation of the
//! same message still fails when the message does not come. Any other WARN of that target still fails.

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
