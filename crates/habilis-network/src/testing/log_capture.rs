#[cfg(feature = "multihop")]
use std::io;
#[cfg(feature = "multihop")]
use std::sync;
#[cfg(feature = "multihop")]
use std::sync::Arc;
#[cfg(feature = "multihop")]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(feature = "multihop")]
use tracing::{Dispatch, Event, Level, Subscriber, dispatcher, subscriber};
#[cfg(feature = "multihop")]
use tracing_subscriber::Layer;
#[cfg(feature = "multihop")]
use tracing_subscriber::layer::Context;

/// The logs that a test captured from its own thread, see [`LogCapture::run`].
#[cfg(feature = "multihop")]
#[derive(Clone, Default)]
// the capture and its writer share one buffer, which the test reads
pub(crate) struct LogCapture(Arc<sync::Mutex<Vec<u8>>>);

#[cfg(feature = "multihop")]
impl LogCapture {
    /// Run `body` as `habilis_network_test_tracing::run` does, and capture every event up to `level` of its thread.
    ///
    /// The capture ends after the runtime. A task that the runtime drops can hold a span of the capture, and the
    /// close of that span panics once another subscriber is the default of the thread. The events that come after
    /// the body go to the guard of the test, so a WARN or an ERROR of that phase fails the test.
    pub(crate) fn run<Body: Future>(level: Level, body: impl FnOnce(Self) -> Body) -> Body::Output {
        let guard = ::habilis_network_test_tracing::init();
        // the body sets the flag, and the layer of the capture reads it
        let body_ended = Arc::new(AtomicBool::new(false));
        let (capture, capturing) = Self::start_until(level, Arc::clone(&body_ended));
        let body = body(capture);
        let output = ::habilis_network_test_tracing::run(guard, async move {
            let output = body.await;
            body_ended.store(true, Ordering::Relaxed);
            output
        });
        drop(capturing);
        output
    }

    /// Capture every event up to `level` that the calling thread logs, until the guard drops. A test takes
    /// [`Self::run`], which owns the order of the capture and the runtime.
    pub(super) fn start(level: Level) -> (Self, subscriber::DefaultGuard) {
        // no body ends here, so no event goes to the subscriber below
        Self::start_until(level, Arc::default())
    }

    // the flag is shared with the body, which sets it
    fn start_until(level: Level, body_ended: Arc<AtomicBool>) -> (Self, subscriber::DefaultGuard) {
        use tracing_subscriber::fmt::writer::MakeWriterExt as _;
        use tracing_subscriber::layer::SubscriberExt as _;

        // While one dispatcher is the only one registered, `tracing` answers the interest of a
        // callsite from the default of the thread that hits it first. A parallel test thread
        // with no default of its own then caches "never" on a callsite that this capture
        // needs, and the event is dropped. A second dispatcher, kept for the whole process,
        // makes `tracing` ask every registered dispatcher instead.
        static SECOND_DISPATCHER: sync::OnceLock<Dispatch> = sync::OnceLock::new();
        SECOND_DISPATCHER.get_or_init(|| Dispatch::new(subscriber::NoSubscriber::default()));
        let capture = Self::default();
        let writer = capture.clone();
        let make_writer = move || writer.clone();
        // A capture at ERROR takes a WARN too, for the guard. Its writer still shows only `level`.
        let shown = make_writer.with_max_level(level);
        let taken = level.max(Level::WARN);
        let builder = tracing_subscriber::fmt().with_max_level(taken);
        let after_body = AfterBody {
            below: dispatcher::get_default(Dispatch::clone),
            body_ended,
        };
        let builder = builder.with_writer(shown).with_ansi(false);
        let subscriber = builder.finish().with(after_body);
        let guard = subscriber::set_default(subscriber);
        (capture, guard)
    }

    /// Everything that was captured so far.
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().expect("log buffer")).into_owned()
    }
}

/// Gives each event that comes after the body to the subscriber below the capture, where the guard of the test is.
#[cfg(feature = "multihop")]
struct AfterBody {
    below: Dispatch,
    // the body holds the other handle and sets the flag
    body_ended: Arc<AtomicBool>,
}

#[cfg(feature = "multihop")]
impl<Sub: Subscriber> Layer<Sub> for AfterBody {
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, Sub>) {
        if self.body_ended.load(Ordering::Relaxed) && self.below.enabled(event.metadata()) {
            self.below.event(event);
        }
    }
}

#[cfg(feature = "multihop")]
impl io::Write for LogCapture {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(all(test, feature = "multihop"))]
mod tests {
    use super::LogCapture;

    use std::sync::mpsc;
    use std::{future, thread};

    use tokio::task;
    use tracing::{Level, Span};

    /// Gives `held` to a task that never ends, so that it drops when the runtime drops.
    async fn hold_until_the_runtime_drops(held: impl Send + 'static) {
        drop(task::spawn(async move {
            let _held = held;
            let () = future::pending().await;
        }));
        task::yield_now().await;
    }

    /// Says whether the thread panics when it drops. The runtime hides a panic in the drop of a task, so a value that
    /// drops after the one that can panic must report it.
    struct ReportsPanic(mpsc::Sender<bool>);

    impl Drop for ReportsPanic {
        fn drop(&mut self) {
            let _ = self.0.send(thread::panicking());
        }
    }

    /// A task that holds a span with a parent. The fields drop in their order, so the report comes after the close.
    struct HoldsSpan {
        _span: Span,
        _report: ReportsPanic,
    }

    /// The close of a span with a parent asks the default subscriber of the thread to close the parent.
    #[test]
    fn a_span_that_a_task_holds_closes_without_a_panic_when_the_runtime_drops() {
        let (panicked, outcome) = mpsc::channel();

        LogCapture::run(Level::DEBUG, |_logs| async move {
            let parent = tracing::info_span!("parent");
            let held = HoldsSpan {
                _span: tracing::info_span!(parent: &parent, "child"),
                _report: ReportsPanic(panicked),
            };
            drop(parent);
            hold_until_the_runtime_drops(held).await;
        });

        assert_eq!(
            outcome.recv(),
            Ok(false),
            "the capture must still be the default subscriber when the runtime drops its tasks"
        );
    }

    struct WarnsAtDrop;

    impl Drop for WarnsAtDrop {
        fn drop(&mut self) {
            tracing::warn!("a warning of the shutdown");
        }
    }

    /// The capture is at ERROR, so its text never shows the warning. The guard of the test must see it.
    #[test]
    #[should_panic(expected = "a warning of the shutdown")]
    fn a_warning_that_comes_when_the_runtime_drops_fails_the_test() {
        LogCapture::run(Level::ERROR, |_logs| async {
            hold_until_the_runtime_drops(WarnsAtDrop).await;
        });
    }

    /// A warning with a parent span that only the capture knows.
    struct WarnsInASpanAtDrop(Span);

    impl Drop for WarnsInASpanAtDrop {
        fn drop(&mut self) {
            tracing::warn!(parent: &self.0, "a warning in a span of the capture");
        }
    }

    /// The span of the event lives in the registry of the capture, and the subscriber below has never seen it.
    #[test]
    #[should_panic(expected = "a warning in a span of the capture")]
    fn a_shutdown_warning_with_a_span_of_the_capture_fails_the_test_with_its_text() {
        LogCapture::run(Level::DEBUG, |_logs| async {
            let span = tracing::info_span!("only the capture knows it");
            hold_until_the_runtime_drops(WarnsInASpanAtDrop(span)).await;
        });
    }
}
