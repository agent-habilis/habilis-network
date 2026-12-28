//! An ERROR that a test expects must come, and it excuses that ERROR only. These cases build their own guard, so they use
//! the plain test attribute.

use std::panic::AssertUnwindSafe;

fn panic_text(body: impl FnOnce() + Send) -> Option<String> {
    let err = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(body)).err()?;
    let text: Option<&String> = err.downcast_ref();
    text.cloned()
}

#[test]
fn an_expected_error_that_occurs_passes() {
    let log = habilis_network_test_tracing::init();
    log.expect_error(module_path!(), "could not be synced");
    tracing::error!("the folder could not be synced");
}

#[test]
fn an_expected_error_that_does_not_occur_fails() {
    let text = panic_text(|| {
        let log = habilis_network_test_tracing::init();
        log.expect_error(module_path!(), "could not be synced");
    });
    let text = text.expect("the guard must panic");
    assert!(text.contains("expected ERROR"), "{text}");
}

#[test]
fn an_expected_error_does_not_excuse_a_warn_of_the_same_text() {
    let text = panic_text(|| {
        let log = habilis_network_test_tracing::init();
        log.expect_error(module_path!(), "could not be synced");
        tracing::warn!("could not be synced");
    });
    let text = text.expect("the guard must panic");
    assert!(text.contains("unexpected WARN"), "{text}");
}
