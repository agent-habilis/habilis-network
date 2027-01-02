//! The captured lines that a failure prints are the lines around the event, also when another thread logs between the
//! write of its line and the check of the event. The capture buffer is shared by the tests of a binary, so this test
//! has a binary of its own.

use std::cell::Cell;
use std::panic::AssertUnwindSafe;
use std::{fmt, thread};

mod support;

/// A field that is read 2 times: the first time for the line of the event, and the second time for the check of the
/// event. Another thread logs 250 lines during the second one.
struct Crowd(Cell<u32>);

impl fmt::Debug for Crowd {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.set(self.0.get() + 1);
        if self.0.get() == 2 {
            let log = || {
                for step in 0..250 {
                    tracing::info!(target: "capture_crowded", "other {step:03}");
                }
            };
            let other = thread::spawn(log);
            other.join().expect("the other thread logs");
        }
        formatter.write_str("crowd")
    }
}

#[test]
fn a_failure_prints_its_event_when_another_thread_logs_in_between() {
    support::without_rust_log(
        "a_failure_prints_its_event_when_another_thread_logs_in_between",
        || {
            let failure = habilis_network_test_tracing::catch_panic(AssertUnwindSafe(|| {
                let _log = habilis_network_test_tracing::init_capturing("capture_crowded=info");
                tracing::info!(target: "capture_crowded", "the line before");
                let crowd = Crowd(Cell::new(0));
                tracing::warn!(target: "capture_crowded", ?crowd, "link lost");
                assert_eq!(crowd.0.get(), 2, "the event is read 2 times");
            }))
            .expect_err("the guard must panic");
            let text: &String = failure.downcast_ref().expect("panic text");
            assert!(text.contains("the line before"), "{text}");
            assert!(text.contains("other 019"), "{text}");
            assert!(!text.contains("other 020"), "{text}");
        },
    );
}
