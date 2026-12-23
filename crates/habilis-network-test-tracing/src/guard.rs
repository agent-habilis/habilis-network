#[cfg(not(target_arch = "wasm32"))]
use std::cell::RefCell;
use std::fmt::{self, Write as _};
#[cfg(not(target_arch = "wasm32"))]
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::{io, thread};

use parking_lot::Mutex;

use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::filter::{EnvFilter, LevelFilter};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::{Context, SubscriberExt as _};
use tracing_subscriber::{Layer, fmt as tracing_fmt};

#[cfg(not(target_arch = "wasm32"))]
use std::future;
use std::panic;
#[cfg(not(target_arch = "wasm32"))]
use std::sync;
#[cfg(not(target_arch = "wasm32"))]
use std::task::Poll;
#[cfg(not(target_arch = "wasm32"))]
use tokio::runtime;
static INSTALLED: OnceLock<Mode> = OnceLock::new();
// the live list holds a handle to each slot, and its guard holds the same handle
static LIVE: Mutex<Vec<Arc<Slot>>> = Mutex::new(Vec::new());
static LATE: Mutex<Late> = Mutex::new(Late {
    ended: None,
    events: Vec::new(),
});
static CAPTURED: Mutex<String> = Mutex::new(String::new());

#[cfg(not(target_arch = "wasm32"))]
type Cleanup = Pin<Box<dyn Future<Output = ()>>>;

#[cfg(not(target_arch = "wasm32"))]
thread_local! {
    static CLEANUPS: RefCell<Vec<Cleanup>> = const { RefCell::new(Vec::new()) };
}

/// The end of the name of a thread that a runtime of this crate starts for a test.
const WORKER: &str = "/worker";

/// The WARN messages that report the state of the host and not of the code under test: the target,
/// and the text that the message holds. The resolver of iroh warns about a line of the hosts file
/// that it cannot parse, such as the line of a CI runner, and no test can fix that line. The layer
/// drops these events: every other WARN and every ERROR still fails a test.
const HOST_MESSAGES: [(&str, &str); 1] = [(
    "hickory_resolver::hosts",
    "could not parse an IP from hosts file",
)];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Stderr,
    Capture,
    Writer,
}

/// Installs the subscriber on the first call and returns the guard of the
/// calling test.
///
/// The events print to stderr as they do with `tracing_subscriber::fmt()`, through the
/// capture of the test harness, and filtered by `RUST_LOG`. The guard sees every WARN and ERROR event, whatever
/// `RUST_LOG` says.
///
/// # Panics
///
/// Panics if another global subscriber is already installed, because the
/// guard would never see an event. Panics if an earlier call in this binary
/// was [`init_capturing`] or [`init_with_writer`].
#[must_use = "the guard fails the test when it drops; bind it to a local"]
pub fn init() -> Guard {
    install(Mode::Stderr, "", || CapturedStderr);
    build_guard()
}

/// Stderr through `eprint!`. The capture of the test harness holds what `eprint!` writes, so the
/// events of a passing test stay out of the suite output and a failing test shows them. A write
/// straight to `io::stderr` goes round that capture.
struct CapturedStderr;

impl io::Write for CapturedStderr {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        eprint!("{}", String::from_utf8_lossy(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Like [`init`], but the events go to a buffer that [`captured_logs`] returns,
/// for a test that asserts on a log line. `RUST_LOG` wins; without it the
/// filter is `default_directives`. The buffer is shared by the tests of the
/// binary.
///
/// # Panics
///
/// Panics under the same conditions as [`init`].
#[must_use = "the guard fails the test when it drops; bind it to a local"]
pub fn init_capturing(default_directives: &str) -> Guard {
    install(Mode::Capture, default_directives, Capture);
    build_guard()
}

/// Like [`init_capturing`], but the events go to `writer`, for a test that
/// keeps its log in a place of its own. Only the first call of the binary
/// installs `writer`.
///
/// # Panics
///
/// Panics under the same conditions as [`init`].
#[must_use = "the guard fails the test when it drops; bind it to a local"]
pub fn init_with_writer<Writer>(default_directives: &str, writer: Writer) -> Guard
where
    Writer: for<'writer> MakeWriter<'writer> + Send + Sync + 'static,
{
    install(Mode::Writer, default_directives, writer);
    build_guard()
}

/// The log text that [`init_capturing`] collected, for the whole binary. Empty
/// after the other entry points.
#[must_use]
pub fn captured_logs() -> String {
    CAPTURED.lock().clone()
}

/// Empties the text that [`captured_logs`] returns, for a test that reads the
/// log of its own run when the tests of the binary run one after the other.
pub fn clear_captured_logs() {
    CAPTURED.lock().clear();
}

/// Like [`Guard::expect_warn`], for the test of the calling thread, which the
/// `test` attribute guards: the guard is out of its reach.
///
/// # Panics
///
/// Panics if the calling thread is not the thread of a live guard.
pub fn expect_warn(target: &str, text: &str) {
    let current = thread::current();
    let name = current.name().unwrap_or_default();
    let live = LIVE.lock();
    let slot = live
        .iter()
        .find(|slot| slot.thread == name)
        .unwrap_or_else(|| panic!("expect_warn outside a guarded test (thread {name})"));
    slot.expected.lock().push(Expectation {
        target: target.to_owned(),
        text: text.to_owned(),
        level: Level::WARN,
        seen: false,
        optional: false,
    });
}

/// Like [`expect_warn`], but the WARN may also not come. For a scenario that can race, such as a
/// handover that two members claim at once: the relay then logs the replaced connection of one of
/// them. Allow a WARN only where the test is about that scenario and the code cannot avoid it.
///
/// # Panics
///
/// Panics if the calling thread is not the thread of a live guard.
pub fn allow_warn(target: &str, text: &str) {
    let current = thread::current();
    let name = current.name().unwrap_or_default();
    let live = LIVE.lock();
    let slot = live
        .iter()
        .find(|slot| slot.thread == name)
        .unwrap_or_else(|| panic!("allow_warn outside a guarded test (thread {name})"));
    slot.expected.lock().push(Expectation {
        target: target.to_owned(),
        text: text.to_owned(),
        level: Level::WARN,
        seen: false,
        optional: true,
    });
}

/// The target of the relay actor of iroh, which logs the WARNs of a relay connection that is replaced or wound down.
const RELAY_ACTOR_TARGET: &str = "iroh::socket::transports::relay::actor";

/// The WARNs that every test may log, and need not: they come from the design of the beacon, and no test can avoid them.
///
/// - The relay says "Another endpoint connected with the same endpoint id" to the connection that a second endpoint with the
///   same id displaced. The rendezvous of a mesh has one id, and the beacon is an eventual single co-host (see the header of
///   `beacon/mod.rs`): a rival probe under load reads the rendezvous free twice because the busy holder does not answer, claims
///   it, and binds a second endpoint with that id until the handover settles.
/// - The relay actor of iroh logs "Priority inbox closed, shutdown." when an endpoint that this node shed, or that was
///   displaced as above, winds down while it was reconnecting (the actor of the iroh fork, `actor.rs`).
///
/// A test that expects one of them with [`expect_warn`] still fails when it does not come: a required expectation wins over
/// these.
fn default_allowances() -> Vec<Expectation> {
    [
        "Another endpoint connected with the same endpoint id",
        "Priority inbox closed, shutdown.",
    ]
    .into_iter()
    .map(|text| Expectation {
        target: RELAY_ACTOR_TARGET.to_owned(),
        text: text.to_owned(),
        level: Level::WARN,
        seen: false,
        optional: true,
    })
    .collect()
}

/// The target of the multihop forwarder, the module that logs its refusals.
const FORWARDER_TARGET: &str = "habilis_network_iroh_multihop_transport::underlay";

/// Allow the WARN of the multihop forwarder for a cell that came over the relay, as
/// [`allow_warn`] does: it may come, or not. Call it in a test of a mesh whose transport list has
/// no `relay`: the policy then refuses payload on the relay, as it must, and the first cells of a hop
/// can reach the forwarder before the connection has its direct path, or a cut pair still has its
/// relay path. A mesh whose list has the `relay` accepts such cells and never says this. Only the
/// refusal for that reason is allowed: a refusal for another reason, and any other WARN, still
/// fail the test.
///
/// # Panics
///
/// Panics if the calling thread is not the thread of a live guard.
///
/// # Examples
///
/// ```no_run
/// let _guard = habilis_network_test_tracing::init();
/// habilis_network_test_tracing::allow_relay_cell_refusal();
/// ```
pub fn allow_relay_cell_refusal() {
    allow_warn(FORWARDER_TARGET, "reason=\"cell arrived over the relay\"");
}

/// Whether the test of the calling thread has logged a WARN from `target` (a
/// module path: the target itself or a module below it) whose message contains `text`. A test that expects the
/// WARN with [`Guard::expect_warn`] polls it to wait until the WARN came.
#[must_use]
pub fn saw_warn(target: &str, text: &str) -> bool {
    warn_count(target, text) > 0
}

/// How many WARN events the test of the calling thread has logged from `target` (a module path: the
/// target itself or a module below it) whose message contains `text`. A test that bounds the
/// output of a flood asserts on this count.
#[must_use]
pub fn warn_count(target: &str, text: &str) -> usize {
    let current = thread::current();
    let name = current.name().unwrap_or_default();
    LIVE.lock()
        .iter()
        .filter(|slot| slot.thread == name)
        .map(|slot| {
            slot.events
                .lock()
                .iter()
                .filter(|logged| {
                    logged.level == Level::WARN
                        && target_is_within(&logged.target, target)
                        && logged.text.contains(text)
                })
                .count()
        })
        .sum()
}

/// Registers what the test must close, for example `at_end(async move { endpoint.close().await })`.
/// [`run`] and [`run_multi_thread`] await every registration, at the same time, after the body and
/// before the runtime drops, so that a value the test closes does not log as dropped open. They
/// do it when the body panics too: the registration holds a handle of the value, and a handle that
/// outlives the guard would log from a thread that no test owns. A registration that never ends
/// holds the test, whether the body panicked or not.
/// Call it from the body of the test, not from a spawned task.
#[cfg(not(target_arch = "wasm32"))]
pub fn at_end(cleanup: impl Future<Output = ()> + 'static) {
    CLEANUPS.with(|cleanups| cleanups.borrow_mut().push(Box::pin(cleanup)));
}

#[cfg(not(target_arch = "wasm32"))]
async fn finish() {
    let mut pending: Vec<Cleanup> =
        CLEANUPS.with(|cleanups| cleanups.borrow_mut().drain(..).collect());
    future::poll_fn(|context| {
        pending.retain_mut(|cleanup| cleanup.as_mut().poll(context).is_pending());
        if pending.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

/// Awaits what the body registered with [`at_end`] when it drops, on the runtime of the body. It
/// drops when the body ends and when the body panics, so the panic goes on unwinding and no
/// code of ours catches it: the guard of the test drops in the unwind and stays silent.
#[cfg(not(target_arch = "wasm32"))]
struct Closing<'runtime>(&'runtime runtime::Runtime);

#[cfg(not(target_arch = "wasm32"))]
impl Drop for Closing<'_> {
    fn drop(&mut self) {
        self.0.block_on(finish());
    }
}

/// Runs `future` to its end on `runtime`, awaits what the body registered with [`at_end`], and
/// drops the runtime.
#[cfg(not(target_arch = "wasm32"))]
fn block_on_and_close<F: Future>(runtime: runtime::Runtime, future: F) -> F::Output {
    let closing = Closing(&runtime);
    let output = runtime.block_on(future);
    drop(closing);
    drop(runtime);
    output
}

/// Runs `future` to its end on a current-thread runtime, drops the runtime,
/// then drops `guard`. Use it in place of `#[tokio::test]`.
///
/// # Panics
///
/// Panics if the runtime cannot be built, and with the panic of `future`, after the
/// registrations of [`at_end`] ran.
#[cfg(not(target_arch = "wasm32"))]
pub fn run<F: Future>(guard: Guard, future: F) -> F::Output {
    let mut builder = runtime::Builder::new_current_thread();
    builder.thread_name(worker_name()).enable_all();
    let runtime = builder.build().expect("runtime");
    let output = block_on_and_close(runtime, future);
    drop(guard);
    output
}

/// Like [`run`], on a multi-thread runtime with `worker_threads` workers. Use it
/// in place of `#[tokio::test(flavor = "multi_thread", worker_threads = N)]`.
///
/// # Panics
///
/// Panics if the runtime cannot be built, and with the panic of `future`, after the
/// registrations of [`at_end`] ran.
#[cfg(not(target_arch = "wasm32"))]
pub fn run_multi_thread<F: Future>(guard: Guard, worker_threads: usize, future: F) -> F::Output {
    let mut builder = runtime::Builder::new_multi_thread();
    builder
        .worker_threads(worker_threads)
        .thread_name(worker_name())
        .enable_all();
    let runtime: runtime::Runtime = builder.build().expect("runtime");
    let output = block_on_and_close(runtime, future);
    drop(guard);
    output
}

/// The name of the threads of a runtime that a test starts: its own name and `WORKER`.
#[cfg(not(target_arch = "wasm32"))]
fn worker_name() -> String {
    format!("{}{WORKER}", thread::current().name().unwrap_or_default())
}

#[cfg(not(target_arch = "wasm32"))]
#[expect(unsafe_code, reason = "libc::atexit and libc::_exit are FFI calls")]
fn fail_the_binary_on_a_late_event_at_exit() {
    static REGISTERED: sync::Once = sync::Once::new();
    extern "C" fn at_exit() {
        let Some(late) = LATE.try_lock() else { return };
        if late.events.is_empty() {
            return;
        }
        for logged in &late.events {
            eprintln!("{}", late_line(logged));
        }
        // SAFETY: `_exit` ends the process at once and runs no Rust code.
        unsafe { libc::_exit(101) }
    }
    REGISTERED.call_once(|| {
        // SAFETY: `at_exit` is an `extern "C" fn` that takes no argument.
        unsafe {
            libc::atexit(at_exit);
        }
    });
}

fn install<Writer>(mode: Mode, default_directives: &str, writer: Writer)
where
    Writer: for<'writer> MakeWriter<'writer> + Send + Sync + 'static,
{
    use tracing_subscriber::util::SubscriberInitExt as _;
    #[cfg(not(target_arch = "wasm32"))]
    fail_the_binary_on_a_late_event_at_exit();
    let installed = *INSTALLED.get_or_init(|| {
        let filter = EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| EnvFilter::new(default_directives));
        let print = tracing_fmt::layer()
            .with_ansi(mode == Mode::Stderr)
            .with_writer(writer)
            .with_filter(filter);
        let layers = tracing_subscriber::registry()
            .with(print)
            .with(Catch.with_filter(LevelFilter::WARN));
        layers
            .try_init()
            .expect("another global tracing subscriber is installed");
        mode
    });
    assert_eq!(
        installed, mode,
        "two of init, init_capturing and init_with_writer in the same test binary"
    );
}

fn build_guard() -> Guard {
    let thread = thread::current().name().unwrap_or_default().to_owned();
    assert!(
        thread.is_empty() || !LIVE.lock().iter().any(|slot| slot.thread == thread),
        "init() twice in one test (thread {thread}): a test has one guard"
    );
    // the live list and the guard share the slot
    let slot = Arc::new(Slot {
        thread,
        events: Mutex::new(Vec::new()),
        expected: Mutex::new(default_allowances()),
    });
    let mut live = LIVE.lock();
    slot.events.lock().append(&mut LATE.lock().events);
    live.push(Arc::clone(&slot));
    Guard { slot }
}

struct Capture;

impl<'writer> MakeWriter<'writer> for Capture {
    type Writer = CaptureWriter;

    fn make_writer(&'writer self) -> CaptureWriter {
        CaptureWriter
    }
}

struct CaptureWriter;

impl io::Write for CaptureWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        CAPTURED.lock().push_str(&String::from_utf8_lossy(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Fails the test, when it drops, if the test logged a WARN or ERROR event
/// that it did not expect, or did not log a WARN event that it expected.
#[derive(Debug, Clone)]
#[must_use]
pub struct Guard {
    // the guard shares the slot with the live list
    slot: Arc<Slot>,
}

impl Guard {
    /// Asserts that the test logs a WARN event from `target` (a module path: the target itself or a
    /// module below it) whose message contains `text`. Use it only where the warning is the subject
    /// of the test; fix the code for every other warning.
    pub fn expect_warn(&self, target: &str, text: &str) {
        self.slot.expected.lock().push(Expectation {
            target: target.to_owned(),
            text: text.to_owned(),
            level: Level::WARN,
            seen: false,
            optional: false,
        });
    }

    /// Like [`Self::expect_warn`], but the WARN may also not come, see [`allow_warn`].
    pub fn allow_warn(&self, target: &str, text: &str) {
        self.slot.expected.lock().push(Expectation {
            target: target.to_owned(),
            text: text.to_owned(),
            level: Level::WARN,
            seen: false,
            optional: true,
        });
    }

    /// Like [`Self::allow_warn`], for an ERROR event of a dependency that the test cannot avoid.
    /// The ERROR may also not come. Any other ERROR, and any WARN, still fails the test.
    pub fn allow_error(&self, target: &str, text: &str) {
        self.slot.expected.lock().push(Expectation {
            target: target.to_owned(),
            text: text.to_owned(),
            level: Level::ERROR,
            seen: false,
            optional: true,
        });
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        {
            let mut live = LIVE.lock();
            live.retain(|slot| !Arc::ptr_eq(slot, &self.slot));
            LATE.lock().ended = Some(self.slot.thread.clone());
        }
        if thread::panicking() {
            return;
        }
        let problems = self.slot.problems();
        assert!(
            problems.is_empty(),
            "the test logged:\n{}{}",
            problems.join("\n"),
            captured_context()
        );
    }
}

/// The number of captured lines that a failure prints.
const CONTEXT_LINES: usize = 200;

/// The last lines of the capture buffer, for a failure of a test that [`init_capturing`] set up.
/// That buffer reaches no output, so without this text a failure shows only the offending line.
fn captured_context() -> String {
    if INSTALLED.get() != Some(&Mode::Capture) {
        return String::new();
    }
    let captured = CAPTURED.lock();
    let lines: Vec<&str> = captured.lines().collect();
    let tail = &lines[lines.len().saturating_sub(CONTEXT_LINES)..];
    format!(
        "\nthe last {} captured lines:\n{}",
        tail.len(),
        tail.join("\n")
    )
}

#[derive(Debug)]
struct Slot {
    thread: String,
    events: Mutex<Vec<Logged>>,
    expected: Mutex<Vec<Expectation>>,
}

impl Slot {
    fn problems(&self) -> Vec<String> {
        let mut expected = self.expected.lock();
        let mut problems = Vec::new();
        for logged in self.events.lock().iter() {
            // A required expectation takes the event before an optional one that matches it too, so that the default allowances
            // never hide that a test's own WARN did not come.
            let required: Option<usize> = expected
                .iter()
                .position(|want| !want.optional && want.matches(logged));
            let place: Option<usize> =
                required.or_else(|| expected.iter().position(|want| want.matches(logged)));
            let hit = place.and_then(|place| expected.get_mut(place));
            match hit {
                Some(want) if logged.after.is_none() => want.seen = true,
                _ if logged.after.is_some() => problems.push(late_line(logged)),
                Some(_) => {}
                None if permitted(logged) => {}
                None => problems.push(format!(
                    "  unexpected {} {}: {} (thread {}{})",
                    logged.level,
                    logged.target,
                    logged.text,
                    logged.thread,
                    worker_note(logged)
                )),
            }
        }
        for want in expected.iter() {
            if want.seen || want.optional {
                continue;
            }
            problems.push(format!(
                "  expected WARN {} containing {:?}, and it was not logged",
                want.target, want.text
            ));
        }
        problems
    }
}

/// TODO(pure): lines that upstream writes in a run that is not at fault: level, target and text.
/// The 2 relay ERROR lines come at the close of an endpoint, but the guard does not see when a
/// close starts, so they also hide a relay actor that dies in mid life.
const PERMITTED: [(Level, &str, &str); 5] = [
    (
        Level::ERROR,
        "noq::endpoint",
        "All transports failed to receive",
    ),
    (Level::WARN, "iroh_gossip::net", "dial failed"),
    (
        Level::WARN,
        "iroh_relay::server::client",
        "actor errored Stream terminated, exiting",
    ),
    (
        Level::ERROR,
        "iroh::socket::transports",
        "relay_recv_channel closed",
    ),
    (
        Level::WARN,
        "iroh::socket::transports",
        "All transports failed to receive",
    ),
];

fn permitted(logged: &Logged) -> bool {
    PERMITTED.iter().any(|&(level, target, text)| {
        logged.level == level
            && target_is_within(&logged.target, target)
            && logged.text.contains(text)
    })
}

/// Whether `logged` is `wanted` or a module below it, so that `net::peer` does not match `net::peer_extra`.
fn target_is_within(logged: &str, wanted: &str) -> bool {
    logged
        .strip_prefix(wanted)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
}

#[derive(Debug)]
struct Expectation {
    target: String,
    text: String,
    level: Level,
    seen: bool,
    /// The WARN may come or not: a test that allows it does not fail when it is absent.
    optional: bool,
}

impl Expectation {
    fn matches(&self, logged: &Logged) -> bool {
        logged.level == self.level
            && target_is_within(&logged.target, &self.target)
            && logged.text.contains(&self.text)
    }
}

#[derive(Debug)]
struct Logged {
    level: Level,
    target: String,
    text: String,
    thread: String,
    shared: bool,
    /// The live tests that the event is filed under, when there is more than one.
    shared_with: Vec<String>,
    after: Option<String>,
}

fn worker_note(logged: &Logged) -> String {
    if !logged.shared {
        String::new()
    } else if logged.shared_with.is_empty() {
        ", from a worker thread".to_owned()
    } else {
        format!(
            ", from a worker thread, while these tests ran: {}",
            logged.shared_with.join(", ")
        )
    }
}

fn late_line(logged: &Logged) -> String {
    format!(
        "  logged after test {} ended: {} {}: {} (thread {})",
        logged.after.as_deref().unwrap_or_default(),
        logged.level,
        logged.target,
        logged.text,
        logged.thread
    )
}

#[derive(Debug)]
struct Late {
    ended: Option<String>,
    events: Vec<Logged>,
}

/// An event of the thread of a live test, or of a worker of its runtime, is filed
/// under that test. An event of a worker of a test that ended is kept as late.
/// Any other thread (a thread of iroh) is filed under every live test, because
/// the layer cannot tell which test the thread works for.
struct Catch;

impl<S: Subscriber> Layer<S> for Catch {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let current = thread::current();
        let thread = current.name().unwrap_or("unnamed");
        let test = thread.strip_suffix(WORKER).unwrap_or(thread);
        let live = LIVE.lock();
        let own: Vec<_> = live.iter().filter(|slot| slot.thread == test).collect();
        let shared = own.is_empty();
        let metadata = event.metadata();
        let level = *metadata.level();
        let target = metadata.target().to_owned();
        let of_the_host = HOST_MESSAGES
            .iter()
            .any(|(from, text)| target_is_within(&target, from) && fields.text.contains(text));
        if level == Level::WARN && of_the_host {
            return;
        }
        let logged = || Logged {
            level,
            target: target.clone(),
            text: fields.text.clone(),
            thread: thread.to_owned(),
            shared,
            shared_with: Vec::new(),
            after: None,
        };
        let ended_worker = shared && test != thread;
        if live.is_empty() || ended_worker {
            let mut late = LATE.lock();
            let ended = if ended_worker {
                Some(test.to_owned())
            } else {
                late.ended.clone()
            };
            if let Some(ended) = ended {
                late.events.push(Logged {
                    after: Some(ended),
                    ..logged()
                });
            }
            return;
        }
        if !shared {
            for slot in own {
                slot.events.lock().push(logged());
            }
            return;
        }
        let mut shared_with: Vec<String> = if live.len() > 1 {
            live.iter().map(|slot| slot.thread.clone()).collect()
        } else {
            Vec::new()
        };
        shared_with.sort();
        for slot in live.iter() {
            slot.events.lock().push(Logged {
                shared_with: shared_with.clone(),
                ..logged()
            });
        }
    }
}

#[derive(Default)]
struct Fields {
    text: String,
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if !self.text.is_empty() {
            self.text.push(' ');
        }
        let _ = if field.name() == "message" {
            write!(self.text, "{value:?}")
        } else {
            write!(self.text, "{}={value:?}", field.name())
        };
    }
}

/// Runs `body` and returns the panic it raises, so that a test can check the panic.
///
/// # Errors
///
/// Returns the panic payload when `body` panics.
///
/// # Panics
/// Panics if the thread that runs `body` cannot be spawned.
pub fn catch_panic<F: FnOnce() -> R + Send, R: Send>(
    body: panic::AssertUnwindSafe<F>,
) -> thread::Result<R> {
    // The guard files events by thread name, so the body runs on a thread of the same name.
    let name = thread::current().name().unwrap_or_default().to_owned();
    thread::scope(|scope| {
        thread::Builder::new()
            .name(name)
            .spawn_scoped(scope, body.0)
            .expect("spawn the thread that runs the body")
            .join()
    })
}
