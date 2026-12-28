//! `cargo task e2e --suite mesh` — the native↔browser matrix.
//!
//! One local plain-HTTP relay both sides can reach, one in-process native
//! peer (`habilis_network::membership`), one real browser on the harness page
//! (`packages/habilis-network-wasm/harness`), driven cell by cell:
//!
//! - **policy** — the mesh's `relay_transport`, on or off;
//! - **native transports** — everything / `WebRTC` only / relay only, to force
//!   the punch, the data channel, and the refusal in turn;
//! - **join mode** — both derive from a topic, the browser joins the id the
//!   native side minted, or the browser opens the topic first.
//!
//! Every linked cell must move payload **both ways** on every lane —
//! broadcast, directed, state merge — and agree on the roster. The one
//! non-linking cell (policy off × native relay-only) must *never* link, and
//! must say why in the engine's own words (`relay-only path refused`).
//!
//! One more case follows the cells, in Chrome: a tab that is frozen until the
//! native side drops it, then thawed (`freeze`). `MESH_CELL=frozen` runs it alone.

use std::{env, fs, io, mem};
use tokio::time;
mod bun_server;
mod freeze;
mod goodbye_tally;
mod native;

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use crate::TaskOutcome;
use crate::util::page::{rand_token, wait_ready};
use crate::util::{cdp, output, repo_root, target_dir, wait_for, webdriver};

use habilis_network::membership;
use habilis_network::protocol::{Lookup, Transport};

use super::page::{Page, call_page, urlencode};
use super::{Args, Skip, build};

use habilis_network::net::test_relay;
use habilis_network::runtime::BROWSER_HAS_NO_PATH;
use tokio::runtime::{Builder, Runtime};
use tokio::time::{Instant, Instant as tokio_Instant};

pub(super) use bun_server::BunServer;
use goodbye_tally::GoodbyeTally;
pub(super) use native::Native;
/// A linked pair has to survive the beacon claim (~8 s), a `WebRTC`
/// negotiation or a hole punch, and one alive-tick retry.
pub(super) const LINK_TIMEOUT: Duration = Duration::from_mins(4);
pub(super) const PAYLOAD_TIMEOUT: Duration = Duration::from_secs(20);
/// How long after a reload the native side may take to hear the goodbye of the old tab.
const GOODBYE_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Policy {
    LookupOnly,
    RelayTransport,
}

/// The direct paths in the mesh's transport list. Mesh-wide, so the browser
/// and the native side run the same ones.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Paths {
    UdpAndWebRtc,
    WebRtcOnly,
    /// No data channel: a browser has no path of its own.
    UdpOnly,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinMode {
    /// Native first, browser second, both deriving one topic.
    Topic,
    /// Native mints a mesh; the browser joins the printed id.
    IdFromNative,
    /// The browser opens the topic first and briefly runs the mesh alone.
    TopicBrowserFirst,
}

struct Cell {
    policy: Policy,
    paths: Paths,
    join: JoinMode,
}

impl Cell {
    /// The one cell with no mesh to link in: the browser has no direct path
    /// and the relay may not carry payload, so the tab refuses the mesh.
    fn expects_link(&self) -> bool {
        !(self.policy == Policy::LookupOnly && self.paths == Paths::UdpOnly)
    }

    fn transports(&self) -> Vec<Transport> {
        let mut transports = match self.paths {
            Paths::UdpAndWebRtc => vec![Transport::Udp, Transport::WebRtc],
            Paths::WebRtcOnly => vec![Transport::WebRtc],
            Paths::UdpOnly => vec![Transport::Udp],
        };
        if self.policy == Policy::RelayTransport {
            transports.push(Transport::Relay);
        }
        transports
    }

    fn label(&self) -> String {
        format!(
            "{} / {} / {}",
            match self.policy {
                Policy::LookupOnly => "lookup-only",
                Policy::RelayTransport => "relay-transport",
            },
            match self.paths {
                Paths::UdpAndWebRtc => "udp+webrtc",
                Paths::WebRtcOnly => "webrtc",
                Paths::UdpOnly => "udp",
            },
            match self.join {
                JoinMode::Topic => "topic",
                JoinMode::IdFromNative => "id",
                JoinMode::TopicBrowserFirst => "browser-first",
            },
        )
    }
}

fn cells(quick: bool) -> Vec<Cell> {
    let mut cells = Vec::new();
    for policy in [Policy::LookupOnly, Policy::RelayTransport] {
        for paths in [Paths::UdpAndWebRtc, Paths::WebRtcOnly, Paths::UdpOnly] {
            for join in [
                JoinMode::Topic,
                JoinMode::IdFromNative,
                JoinMode::TopicBrowserFirst,
            ] {
                cells.push(Cell {
                    policy,
                    paths,
                    join,
                });
            }
        }
    }
    if quick {
        // The four cells that cover every mechanism once: both policies on
        // the default transports, the WebRTC-only mesh, and the refusal.
        cells.retain(|cell| {
            cell.join == JoinMode::Topic
                && (cell.paths == Paths::UdpAndWebRtc || cell.policy == Policy::LookupOnly)
        });
    }
    cells
}

// ── the captured engine log ─────────────────────────────────────────────

/// Every tracing line the in-process native peer emits, for grep-shaped
/// assertions (`relay-only path refused`, the census). One global buffer:
/// the subscriber is process-wide, and cells run serially.
fn log_buffer() -> &'static Mutex<String> {
    static BUFFER: OnceLock<Mutex<String>> = OnceLock::new();
    BUFFER.get_or_init(|| Mutex::new(String::new()))
}

struct BufferWriter;

impl io::Write for BufferWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Ok(mut buffer) = log_buffer().lock() {
            buffer.push_str(&String::from_utf8_lossy(buf));
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn init_logging() {
    use tracing_subscriber::fmt::MakeWriter;
    struct Make;
    impl<'a> MakeWriter<'a> for Make {
        type Writer = BufferWriter;
        fn make_writer(&'a self) -> Self::Writer {
            BufferWriter
        }
    }
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "habilis_network=info,habilis_network::lifecycle=debug".into()),
        )
        .with_ansi(false)
        .with_writer(Make)
        .try_init();
}

/// Peek without draining — for waiting on a native-side line mid-cell.
pub(super) fn logs_contain(needle: &str) -> bool {
    log_buffer()
        .lock()
        .is_ok_and(|buffer| buffer.contains(needle))
}

pub(super) fn drain_logs() -> String {
    log_buffer()
        .lock()
        .map(|mut buffer| mem::take(&mut *buffer))
        .unwrap_or_default()
}

// ── the native peer ─────────────────────────────────────────────────────

/// Every payload lane, both directions: broadcast, directed, state merge.
/// Send from the native side, retrying inside the payload window. The first
/// directed frame to a fresh peer can race the very path it needs — a dial
/// cooldown burned by a pre-link probe, a punch still landing — and a cell
/// measures the mesh's steady state, not that race. The receipt checks below
/// keep their own deadline, so a send that only succeeds at the end of the
/// window still fails the cell if the frame never lands.
pub(super) async fn native_send_with_retry(
    native: &Native,
    to: Option<&str>,
    text: &str,
) -> Result<(), String> {
    let deadline = tokio_Instant::now() + PAYLOAD_TIMEOUT;
    loop {
        let Err(error) = native.send(to, text).await else {
            return Ok(());
        };
        if tokio_Instant::now() >= deadline {
            return Err(error);
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

pub(super) async fn native_send_to_key_with_retry(
    native: &Native,
    key: &str,
    text: &str,
) -> Result<(), String> {
    let deadline = tokio_Instant::now() + PAYLOAD_TIMEOUT;
    loop {
        let Err(error) = native.send_to_key(key, text).await else {
            return Ok(());
        };
        if tokio_Instant::now() >= deadline {
            return Err(error);
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

/// `round` marks the texts and state keys, so a second check cannot pass on what the first one
/// delivered.
/// Who the native side addresses in the directed check. After a reload the old tab is still
/// rostered until the alive timeout, so two live members use one nickname and only a key names
/// the new tab.
#[derive(Clone, Copy)]
enum Addressee<'key> {
    Nickname,
    Key(&'key str),
}

async fn check_payload_lanes(
    page: &Page,
    native: &mut Native,
    round: &str,
    addressee: Addressee<'_>,
) -> Result<(), CellFailure> {
    let fail = |message: String| CellFailure(message);
    let messages_text =
        || page.evaluate("(document.getElementById('messages')||{}).textContent||''");

    // ── broadcast both ways ─────────────────────────────────────────
    native_send_with_retry(native, None, &format!("{round}native-broadcast"))
        .await
        .map_err(|error| fail(format!("native broadcast refused: {error}")))?;
    call_page(
        page,
        "harness",
        &format!("send(null, '{round}browser-broadcast')"),
    )
    .map_err(&fail)?;
    let broadcast_both = wait_for(PAYLOAD_TIMEOUT, Duration::from_millis(500), || {
        (messages_text().contains(&format!("{round}native-broadcast"))
            && native.saw_msg(&format!("{round}browser-broadcast"), false))
        .then_some(())
    });
    if broadcast_both.is_none() {
        return Err(fail(format!(
            "a broadcast did not arrive on both sides (browser got native's: {}, native got browser's: {})",
            messages_text().contains(&format!("{round}native-broadcast")),
            native.saw_msg(&format!("{round}browser-broadcast"), false),
        )));
    }

    // ── directed both ways ──────────────────────────────────────────
    let directed = format!("{round}native-directed");
    match addressee {
        Addressee::Nickname => native_send_with_retry(native, Some("browser"), &directed).await,
        Addressee::Key(key) => native_send_to_key_with_retry(native, key, &directed).await,
    }
    .map_err(|error| fail(format!("native directed send refused: {error}")))?;
    call_page(
        page,
        "harness",
        &format!("send('native', '{round}browser-directed')"),
    )
    .map_err(&fail)?;
    let directed_both = wait_for(PAYLOAD_TIMEOUT, Duration::from_millis(500), || {
        (messages_text().contains(&format!("{round}native-directed"))
            && native.saw_msg(&format!("{round}browser-directed"), true))
        .then_some(())
    });
    if directed_both.is_none() {
        return Err(fail(
            "a directed message did not arrive on both sides".to_owned(),
        ));
    }

    // ── state merge both ways ───────────────────────────────────────
    native
        .state_merge(serde_json::json!({ format!("{round}fromNative"): 1 }))
        .await
        .map_err(|error| fail(format!("native state merge refused: {error}")))?;
    call_page(
        page,
        "harness",
        &format!("stateMerge('{{\"{round}fromBrowser\":2}}')"),
    )
    .map_err(&fail)?;
    let converged = wait_for(PAYLOAD_TIMEOUT, Duration::from_millis(500), || {
        let browser_state = page.evaluate("(document.getElementById('state')||{}).textContent||''");
        (browser_state.contains(&format!("{round}fromNative"))
            && browser_state.contains(&format!("{round}fromBrowser")))
        .then_some(())
    });
    if converged.is_none() {
        return Err(fail("the state documents never converged".to_owned()));
    }
    let deadline = tokio_Instant::now() + PAYLOAD_TIMEOUT;
    loop {
        let state = native.state_json().await;
        if state.contains(&format!("{round}fromNative"))
            && state.contains(&format!("{round}fromBrowser"))
        {
            return Ok(());
        }
        if tokio_Instant::now() >= deadline {
            return Err(fail(format!(
                "the native state never converged with the browser's: {state}"
            )));
        }
        time::sleep(Duration::from_millis(500)).await;
    }
}

// ── the served page ─────────────────────────────────────────────────────

pub(super) use crate::util::webdriver::free_port;

// ── one cell ────────────────────────────────────────────────────────────

struct CellFailure(String);

/// A Rust panic of the page fails its cell, whatever the checks saw: after a
/// panic a tab can still pass them, as broadcasts did over a dead executor.
fn unless_the_page_panicked(
    page: &Page,
    outcome: Result<String, CellFailure>,
) -> Result<String, CellFailure> {
    // A word for "no panic": an empty answer is a page that did not answer, which proves nothing.
    let panic = page
        .evaluate("(window.harnessLog||[]).find(line=>line.includes('panicked at'))||'no panic'");
    let found = match panic.lines().next() {
        Some("no panic") => return outcome,
        Some(first) => format!("the page panicked: {first}"),
        None => "the page did not answer the check for a panic".to_owned(),
    };
    let also = outcome
        .err()
        .map_or_else(String::new, |failure| format!(" (and: {failure})"));
    Err(CellFailure(format!("{found}{also}")))
}

impl fmt::Display for CellFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Waits for the `left` of the old tab, which its `pagehide` handler sent with `mesh.goodbye()`.
/// `None` when it did not come in time: the page can end before the first packet leaves.
fn wait_for_goodbye(native: &mut Native, old_key: &str) -> Option<Duration> {
    let started = Instant::now();
    wait_for(GOODBYE_TIMEOUT, Duration::from_millis(50), || {
        native.saw_left_key(old_key).then_some(())
    })
    .map(|()| started.elapsed())
}

/// Counts the `left` of one reload and says how it went. A miss is a line, not a failure of the
/// cell: see `GoodbyeTally`.
fn report_goodbye(cell: &Cell, waited: Option<Duration>, goodbyes: &mut GoodbyeTally) {
    goodbyes.record(waited.is_some());
    match waited {
        Some(waited) => output::detail(&format!(
            "goodbye: left seen after {} ms",
            waited.as_millis()
        )),
        None => output::caution(
            "goodbye",
            &format!(
                "{}  MISSED: no `left` of the old tab within {GOODBYE_TIMEOUT:?}",
                cell.label()
            ),
        ),
    }
}

/// The key of the reloaded tab: the first roster key under the nickname `browser` that is not one
/// of `old_keys`.
async fn wait_for_new_key(native: &Native, old_keys: &[String]) -> Result<String, CellFailure> {
    let deadline = tokio_Instant::now() + LINK_TIMEOUT;
    loop {
        let fresh = native
            .keys_of("browser")
            .await
            .into_iter()
            .find(|key| !old_keys.contains(key));
        if let Some(key) = fresh {
            return Ok(key);
        }
        if tokio_Instant::now() >= deadline {
            return Err(CellFailure(
                "the reloaded tab never joined the native roster under a new key".to_owned(),
            ));
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

fn native_opts(
    cell: &Cell,
    relay_url: &str,
    selector: NativeSelector<'_>,
) -> membership::JoinOptions {
    let mut opts = membership::JoinOptions::default();
    match selector {
        NativeSelector::Topic(topic) => opts.topic = Some(topic.to_owned()),
        // A topic always uses every lookup; a create names its own, and the
        // relay list below needs `relay` among them.
        NativeSelector::Create => opts.lookup = vec![Lookup::Relay],
    }
    opts.nick = Some("native".to_owned());
    opts.relay_urls = vec![relay_url.to_owned()];
    opts.transport = cell.transports();
    opts
}

#[derive(Clone, Copy)]
enum NativeSelector<'topic> {
    Topic(&'topic str),
    Create,
}

fn page_url(base: &str, cell: &Cell, relay_url: &str, selector: &str) -> String {
    format!(
        "{base}/?{selector}&nick=browser&relay={}&transport={}&log=habilis_network=debug,iroh_gossip=debug",
        urlencode(relay_url),
        cell.transports()
            .into_iter()
            .map(Transport::as_str)
            .collect::<Vec<_>>()
            .join(","),
    )
}

/// The refusal cell: the tab must refuse a mesh it could carry no payload in,
/// and say why, rather than join and sit unlinked.
fn refused_by_the_tab(
    cell: &Cell,
    relay_url: &str,
    harness: &BunServer,
    page: &Page,
    topic: &str,
) -> Result<String, CellFailure> {
    page.navigate(&page_url(
        &harness.url,
        cell,
        relay_url,
        &format!("topic={topic}"),
    ));
    let failed = wait_for(Duration::from_secs(30), Duration::from_millis(500), || {
        let failed = page.evaluate("(document.getElementById('failed')||{}).textContent||''");
        (!failed.is_empty()).then_some(failed)
    })
    .ok_or_else(|| CellFailure("the tab opened a mesh it has no path in".to_owned()))?;
    if !failed.contains(BROWSER_HAS_NO_PATH) {
        return Err(CellFailure(format!(
            "the tab failed for another reason: {failed}"
        )));
    }
    Ok("refused by the tab".to_owned())
}

async fn run_cell(
    cell: &Cell,
    relay_url: &str,
    harness: &BunServer,
    page: &Page,
    goodbyes: &mut GoodbyeTally,
) -> Result<String, CellFailure> {
    let fail = |message: String| CellFailure(message);
    let topic = format!("mesh-matrix-{}", rand_token());
    drain_logs();

    if !cell.expects_link() {
        return refused_by_the_tab(cell, relay_url, harness, page, &topic);
    }

    // Stand the two sides up in the cell's order.
    let (native, selector) = match cell.join {
        JoinMode::Topic | JoinMode::TopicBrowserFirst => {
            let selector = format!("topic={topic}");
            if cell.join == JoinMode::TopicBrowserFirst {
                page.navigate(&page_url(&harness.url, cell, relay_url, &selector));
                // "Browser first" means the tab *holds the beacon* when the
                // native side arrives — and a claim takes two 5s probes plus
                // tick cadence, so the fixed 12s nap this replaced raced the
                // claim and the native side usually won it anyway. The tab's
                // console mirrors INFO lines into `#log`; wait for its word.
                let claimed = wait_for(Duration::from_mins(1), Duration::from_millis(500), || {
                    page.evaluate("(document.getElementById('log')||{}).textContent||''")
                        .contains("beacon role active")
                        .then_some(())
                });
                if claimed.is_none() {
                    return Err(fail("the tab never claimed the beacon".to_owned()));
                }
            }
            let native = Native::open(&native_opts(cell, relay_url, NativeSelector::Topic(&topic)))
                .await
                .map_err(|Skip(reason)| fail(reason))?;
            (native, selector)
        }
        JoinMode::IdFromNative => {
            let native = Native::open(&native_opts(cell, relay_url, NativeSelector::Create))
                .await
                .map_err(|Skip(reason)| fail(reason))?;
            let id = native.membership.node.mesh_id().to_string();
            (
                native,
                format!("mesh={urlencoded}", urlencoded = urlencode(&id)),
            )
        }
    };
    let mut native = native;
    if cell.join != JoinMode::TopicBrowserFirst {
        // Wait for the native side's beacon before the tab starts: a joiner
        // probing while the claim is still in flight reads the rendezvous as
        // free, claims a second copy, and the two shed each other for the
        // whole cell. Real joins land on a live beacon; so does the cell.
        let claimed = wait_for(Duration::from_secs(25), Duration::from_millis(500), || {
            logs_contain("beacon role active").then_some(())
        });
        if claimed.is_none() {
            return Err(fail("the native side never claimed the beacon".to_owned()));
        }
        page.navigate(&page_url(&harness.url, cell, relay_url, &selector));
    }

    let ready = wait_ready(page, Duration::from_secs(30), Duration::from_millis(500))
        .ok_or_else(|| fail("the harness page never became ready".to_owned()))?;
    ready.map_err(|error| fail(format!("the harness page failed to open the mesh: {error}")))?;

    // ── link expectation ────────────────────────────────────────────
    let browser_sees_native = || {
        page.evaluate("(document.getElementById('peers')||{}).textContent||''")
            .contains("\"native\"")
    };
    let linked = wait_for(LINK_TIMEOUT, Duration::from_secs(1), || {
        (native.saw_event("joined", "browser") && browser_sees_native()).then_some(())
    });
    if linked.is_none() {
        return Err(fail(format!(
            "the pair never linked (native saw browser: {}, browser saw native: {})",
            native.saw_event("joined", "browser"),
            browser_sees_native(),
        )));
    }

    // ── lanes: wait for the pair's own direct session ───────────────
    // Rostered is not direct: the two meet through the beacon's overlay
    // first (`reach: "gossip"`), and their own JSEP round and graft follow
    // on the retry ticks. On a lookup-only mesh a directed frame is *held*
    // until then, so the payload checks below need the `unicast` lane.
    let deadline = tokio_Instant::now() + LINK_TIMEOUT;
    loop {
        let native_roster = native.roster_json().await;
        if !native_roster.contains("\"browser\"") {
            return Err(fail(format!(
                "the native roster lost the browser peer: {native_roster}"
            )));
        }
        if native_roster.contains("\"transport\":\"unicast\"") {
            break;
        }
        if Instant::now() >= deadline {
            return Err(fail(format!(
                "the pair rostered but never went direct: {native_roster}"
            )));
        }
        time::sleep(Duration::from_secs(1)).await;
    }

    check_payload_lanes(page, &mut native, "", Addressee::Nickname).await?;

    // ── reload: the old tab says goodbye in `pagehide`, and the new tab comes back ──
    // The page calls `mesh.goodbye()` in `pagehide`, so the native side hears `left` of the old
    // key at once. The reloaded tab has a new key.
    let old_keys = native.keys_of("browser").await;
    let old_key = old_keys
        .first()
        .ok_or_else(|| fail("the native roster has no browser key before the reload".to_owned()))?;
    page.navigate(&page_url(&harness.url, cell, relay_url, &selector));
    report_goodbye(cell, wait_for_goodbye(&mut native, old_key), goodbyes);
    wait_ready(page, Duration::from_secs(30), Duration::from_millis(500))
        .ok_or_else(|| fail("the reloaded page never became ready".to_owned()))?
        .map_err(|error| {
            fail(format!(
                "the reloaded page failed to open the mesh: {error}"
            ))
        })?;
    if wait_for(LINK_TIMEOUT, Duration::from_secs(1), || {
        browser_sees_native().then_some(())
    })
    .is_none()
    {
        return Err(fail(
            "the reloaded tab never saw the native peer".to_owned(),
        ));
    }
    let new_key = wait_for_new_key(&native, &old_keys).await?;
    check_payload_lanes(page, &mut native, "reload-", Addressee::Key(&new_key))
        .await
        .map_err(|failure| fail(format!("after a reload: {failure}")))?;

    // ── leave: the browser departs, the native side hears it ────────
    call_page(page, "harness", "close()").map_err(&fail)?;
    let left = wait_for(PAYLOAD_TIMEOUT, Duration::from_secs(1), || {
        native.saw_left_key(&new_key).then_some(())
    });
    if left.is_none() {
        return Err(fail(
            "the reloaded tab left but the native side never surfaced it".to_owned(),
        ));
    }

    Ok("linked, all lanes both ways".to_owned())
}

// ── the sweep ───────────────────────────────────────────────────────────

/// What a run does with the frozen tab case: `None` when the run does not select it, and the
/// reason to skip it when the run selects only a browser that it cannot use. `--list` and the run
/// both ask here.
fn freeze_plan(args: &Args, cell_filter: Option<&str>) -> Option<Result<(), &'static str>> {
    let selected = cell_filter.map_or(!args.quick, |filter| freeze::LABEL.contains(filter));
    // Only Chrome can freeze a page from outside.
    let chrome = args
        .only
        .as_deref()
        .is_none_or(|only| "cft".contains(only) || only.contains("cft"));
    selected.then_some(if chrome {
        Ok(())
    } else {
        Err("needs Chrome, and --only selects another browser")
    })
}

pub(super) fn run(args: &Args) -> TaskOutcome {
    let cells = cells(args.quick);
    // `MESH_CELL=<substring>` narrows the sweep to matching cell labels —
    // for iterating on one failing cell without paying for the rest.
    let cell_filter = env::var("MESH_CELL").ok();
    let freeze = freeze_plan(args, cell_filter.as_deref());
    if args.list {
        for cell in &cells {
            output::verbatim(&format!("{}  would run", cell.label()));
        }
        match freeze {
            Some(Ok(())) => output::verbatim(&format!("{}  would run", freeze::LABEL)),
            Some(Err(reason)) => {
                output::verbatim(&format!("{}  would skip: {reason}", freeze::LABEL));
            }
            None => {}
        }
        return Ok(());
    }

    let target = target_dir()?;
    build::ensure_bun("the mesh suite serves its harness with bun")?;

    // The suite owns its wasm: a stale glue silently tests the previous
    // engine, which is how two of this suite's own findings hid at first.
    build::build_browser_peer()?;

    init_logging();
    let runtime = Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("no tokio runtime: {error}"))?;

    // One relay and one harness server for the whole sweep; topics are
    // random, so cells never meet each other.
    let (relay_url, _relay_server) = runtime
        .block_on(test_relay::spawn_plain())
        .map_err(|error| format!("no local relay: {error:#}"))?;
    let harness = BunServer::serve(
        &repo_root().join("packages/habilis-network-wasm"),
        "harness/serve.ts",
        "the harness",
    )
    .map_err(|Skip(reason)| reason)?;
    output::status(
        "Serving",
        &format!("relay {relay_url} · harness {}", harness.url),
    );

    let only = args.page_browser().to_owned();
    let mut failures = 0usize;
    let mut passed = 0usize;
    let mut goodbyes = GoodbyeTally::default();
    for cell in &cells {
        if let Some(filter) = &cell_filter
            && !cell.label().contains(filter.as_str())
        {
            continue;
        }
        output::status("Running", &cell.label());
        // A fresh browser per cell: harness state is per-page, and a leave
        // must not bleed into the next cell.
        // A cell without its browser did not pass. A skip here would leave the CI job of this
        // suite green on a runner with no Chrome.
        let page = match launch_page(&only) {
            Ok(page) => page,
            Err(Skip(reason)) => {
                failures += 1;
                output::failure("FAILED", &format!("{}  no browser: {reason}", cell.label()));
                continue;
            }
        };
        let outcome = runtime.block_on(run_cell(
            cell,
            relay_url.as_str(),
            &harness,
            &page,
            &mut goodbyes,
        ));
        let outcome = unless_the_page_panicked(&page, outcome);
        match outcome {
            Ok(detail) => {
                passed += 1;
                output::status("ok", &format!("{}  {detail}", cell.label()));
            }
            Err(CellFailure(reason)) => {
                failures += 1;
                output::failure("FAILED", &format!("{}  {reason}", cell.label()));
                keep_the_logs(cell, &page, &target);
            }
        }
        output::detail(&page.version());
    }

    output::status("Goodbye", &goodbyes.to_string());
    if let Some(plan) = freeze {
        failures += run_freeze(plan, &runtime, relay_url.as_str(), &harness);
    }

    if failures > 0 {
        return Err(format!("{failures} mesh cell(s) failed").into());
    }
    if goodbyes.too_many_missed() {
        return Err(format!("{goodbyes}: 2 in 5 or more missed").into());
    }
    // A skipped cell must not leave the run green. `MESH_CELL` narrows the run on purpose, but
    // a filter that matches nothing is still an empty run.
    let expected = if cell_filter.is_some() {
        1
    } else {
        cells.len()
    };
    if passed < expected {
        return Err(format!("{passed} mesh cell(s) passed, {expected} expected").into());
    }
    Ok(())
}

/// The logs of a failed cell, in a file under `target`.
fn keep_the_logs(cell: &Cell, page: &Page, target: &Path) {
    // The whole native log plus the browser's DOM state, to a
    // file — twenty lines of tail answered nothing twice.
    let logs = drain_logs();
    let browser = [
        (
            "failed",
            "(document.getElementById('failed')||{}).textContent||''",
        ),
        (
            "peers",
            "(document.getElementById('peers')||{}).textContent||''",
        ),
        (
            "events",
            "(document.getElementById('events')||{}).textContent||''",
        ),
        (
            "messages",
            "(document.getElementById('messages')||{}).textContent||''",
        ),
        ("console", "(window.harnessLog||[]).join('\\n')"),
    ]
    .map(|(name, expr)| {
        format!(
            "\u{2500}\u{2500} browser {name} \u{2500}\u{2500}\n{}\n",
            page.evaluate(expr)
        )
    });
    let dump = target.join(format!(
        "mesh-cell-{}.log",
        cell.label().replace([' ', '/'], "_")
    ));
    let _ = fs::write(&dump, format!("{}\n{logs}", browser.join("\n")));
    output::detail(&format!("full log: {}", dump.display()));
}

/// The freeze cell, after the matrix. Returns how many cells it failed.
fn run_freeze(
    plan: Result<(), &'static str>,
    runtime: &Runtime,
    relay_url: &str,
    harness: &BunServer,
) -> usize {
    if let Err(reason) = plan {
        output::caution("skip", &format!("{}  {reason}", freeze::LABEL));
        return 0;
    }
    output::status("Running", freeze::LABEL);
    match freeze::run(runtime, relay_url, harness) {
        Ok(detail) => {
            output::status("ok", &format!("{}  {detail}", freeze::LABEL));
            0
        }
        Err(CellFailure(reason)) => {
            output::failure("FAILED", &format!("{}  {reason}", freeze::LABEL));
            1
        }
    }
}

pub(super) fn launch_page(only: &str) -> Result<Page, Skip> {
    if "cft".contains(only) || only.contains("cft") {
        return Ok(Page::Cdp(Box::new(cdp::Browser::launch()?)));
    }
    for browser in super::browsers() {
        if !browser.name.contains(only) {
            continue;
        }
        if browser.binary.is_empty() {
            return Err(Skip(format!(
                "{}: set $CHROME_BIN and $CHROMEDRIVER to run it",
                browser.name
            )));
        }
        if !PathBuf::from(&browser.binary).exists() {
            return Err(Skip(format!("not installed: {}", browser.binary)));
        }
        return match browser.backend {
            super::Backend::Cdp => Ok(Page::Cdp(Box::new(cdp::Browser::launch()?))),
            super::Backend::WebDriver => Ok(Page::WebDriver(webdriver::Session::open(
                browser.name,
                &browser.binary,
            )?)),
        };
    }
    Err(Skip(format!("no browser matches --only {only}")))
}

#[cfg(test)]
mod tests {
    use super::cells;

    #[test]
    fn the_full_sweep_has_18_cells() {
        assert_eq!(cells(false).len(), 18);
    }
}
