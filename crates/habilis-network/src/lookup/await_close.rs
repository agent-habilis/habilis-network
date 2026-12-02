use std::future::Future;
use std::time::Duration;

use n0_future::time;

/// Waits for `closing` for at most `bound`, and drops it, with the handles that it holds, when the
/// bound runs out. A relay that stopped answering must not hold the end of a run, so every close on
/// the way out has a bound. The bound that runs out is not silent: a WARN names the `role` that did
/// not end, so a hung close reads as a slow leave in the log and not as an endpoint that was dropped
/// open with no word.
pub(crate) async fn await_close<Closing: Future>(
    bound: Duration,
    role: &'static str,
    closing: Closing,
) {
    if time::timeout(bound, closing).await.is_err() {
        tracing::warn!(
            target: "habilis_network::lookup",
            role,
            bound_ms = u64::try_from(bound.as_millis()).unwrap_or(u64::MAX),
            "a close did not end in time; abandoning it"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::future;
    use std::time::Duration;

    use super::await_close;

    /// **A close that does not end is bounded, and the log says which one.**
    #[test]
    fn a_close_that_does_not_end_is_abandoned_at_the_bound_and_warns_with_its_role() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::lookup",
                "a close did not end in time",
            );
            let never: future::Pending<()> = future::pending();

            await_close(Duration::from_millis(50), "test close", never).await;

            assert!(
                ::habilis_network_test_tracing::saw_warn(
                    "habilis_network::lookup",
                    "a close did not end in time"
                ),
                "the bound ran out and no WARN named the close"
            );
        });
    }

    /// A close that ends in time logs nothing: the bound adds no WARN to a normal leave.
    #[test]
    fn a_close_that_ends_in_time_logs_no_warn() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ended: future::Ready<()> = future::ready(());

            await_close(Duration::from_secs(60), "test close", ended).await;

            assert_eq!(
                ::habilis_network_test_tracing::warn_count(
                    "habilis_network::lookup",
                    "a close did not end in time"
                ),
                0,
                "a close that ended in time logged the WARN of an expired bound"
            );
        });
    }
}
