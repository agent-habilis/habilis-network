//! A tab that the browser froze: Chrome over CDP freezes the page until the
//! native peer counts itself alone, then thaws it, and the case times the way
//! back.
//!
//! A tab in the background can lose every link with no event of its own. What
//! a user sees is the time from the return to the tab until messages flow
//! again. No listener tells the engine of the return: the overdue timers of
//! the thawed page run the heal at once, and this case holds that to a bound.
//! A broadcast takes up to about 4 s after the thaw: the tab waits for a new
//! `WebRTC` session before it rejoins. The case does not send directed
//! messages: after a freeze some from the tab are lost for much longer.
//! A freeze over CDP stops the page only, not the browser's network stack, so
//! it says nothing of a device that sleeps or changes its network.

use std::time::Duration;

use tokio::runtime::Runtime;
use tokio::time;

use habilis_network::membership;
use tokio::time::Instant;

use super::{
    BunServer, Cell, CellFailure, JoinMode, Native, NativeSelector, Paths, Policy, drain_logs,
    logs_contain, native_opts, page_url, unless_the_page_panicked,
};
use crate::e2e::page::{Page, call_page, urlencode};
use crate::util::page::wait_ready;
use crate::util::{cdp, output, wait_for};

pub(super) const LABEL: &str = "frozen tab";

/// The native peer drops a silent member after 90 s, and checks every 10 s.
const FREEZE_LIMIT: Duration = Duration::from_secs(150);
/// Past this, the tab did not repair. A repair takes up to about 4 s; the next
/// heal tick is 15 s away, so a thaw that waits for a tick can fail here.
const REPAIR_LIMIT: Duration = Duration::from_secs(12);

/// How long the native roster and each direction of a message took after the
/// thaw. The tab's own roster is not timed: a frozen page sweeps nobody, so it
/// still holds the native peer at the thaw.
#[derive(Default)]
struct Repair {
    native_roster: Option<Duration>,
    to_tab: Option<Duration>,
    from_tab: Option<Duration>,
}

impl Repair {
    fn is_done(&self) -> bool {
        self.native_roster.is_some() && self.to_tab.is_some() && self.from_tab.is_some()
    }

    /// Whether all 3 were seen, and none past [`REPAIR_LIMIT`].
    fn is_in_time(&self) -> bool {
        [self.native_roster, self.to_tab, self.from_tab]
            .iter()
            .all(|taken| taken.is_some_and(|taken| taken <= REPAIR_LIMIT))
    }

    fn report(&self) -> String {
        let seconds = |taken: Option<Duration>| {
            taken.map_or_else(
                || "never".to_owned(),
                |taken| format!("{:.1} s", taken.as_secs_f64()),
            )
        };
        format!(
            "native roster {}, native to tab {}, tab to native {}",
            seconds(self.native_roster),
            seconds(self.to_tab),
            seconds(self.from_tab),
        )
    }
}

/// `None` when the node did not answer: that is no count.
async fn native_count(native: &Native) -> Option<usize> {
    native
        .request(|reply| membership::Request::Inspect(membership::Inspect::PeerCount { reply }))
        .await
        .ok()
}

fn tab_count(page: &Page) -> String {
    page.evaluate("(document.getElementById('peers')||{dataset:{}}).dataset.count||'0'")
}

/// The ticks of a 1 s page timer: the proof that the freeze stopped the page.
fn tab_ticks(page: &Page) -> Option<u64> {
    page.evaluate("window.freezeTicks").parse().ok()
}

pub(super) fn run(
    runtime: &Runtime,
    relay_url: &str,
    harness: &BunServer,
) -> Result<String, CellFailure> {
    let browser = cdp::Browser::launch().map_err(|skip| CellFailure(skip.0))?;
    let page = Page::Cdp(Box::new(browser));
    let outcome = runtime.block_on(freeze_and_thaw(relay_url, harness, &page));
    unless_the_page_panicked(&page, outcome)
}

async fn freeze_and_thaw(
    relay_url: &str,
    harness: &BunServer,
    page: &Page,
) -> Result<String, CellFailure> {
    let fail = |message: &str| CellFailure(message.to_owned());
    let Page::Cdp(browser) = page else {
        return Err(fail("only CDP can freeze a page"));
    };
    // A mesh by id with the relay lookup only: nothing leaves this machine.
    let cell = Cell {
        policy: Policy::LookupOnly,
        paths: Paths::UdpAndWebRtc,
        join: JoinMode::IdFromNative,
    };
    drain_logs();
    let mut native = Native::open(&native_opts(&cell, relay_url, NativeSelector::Create))
        .await
        .map_err(|skip| CellFailure(skip.0))?;
    if wait_for(Duration::from_secs(25), Duration::from_millis(500), || {
        logs_contain("beacon role active").then_some(())
    })
    .is_none()
    {
        return Err(fail("the native side never claimed the beacon"));
    }
    let id = native.membership.node.mesh_id().to_string();
    let selector = format!("mesh={}", urlencode(&id));
    page.navigate(&page_url(&harness.url, &cell, relay_url, &selector));
    wait_ready(page, Duration::from_secs(30), Duration::from_millis(500))
        .ok_or_else(|| fail("the harness page never became ready"))?
        .map_err(|error| CellFailure(format!("the tab failed to open the mesh: {error}")))?;
    let deadline = Instant::now() + super::LINK_TIMEOUT;
    while !(tab_count(page) == "1"
        && native
            .roster_json()
            .await
            .contains("\"transport\":\"unicast\""))
    {
        if Instant::now() >= deadline {
            return Err(fail("the pair never linked"));
        }
        time::sleep(Duration::from_millis(500)).await;
    }

    page.evaluate("window.freezeTicks=0; setInterval(()=>window.freezeTicks++, 1000); 1");
    time::sleep(Duration::from_secs(3)).await;
    let ticks_before =
        tab_ticks(page).ok_or_else(|| fail("the page gave no timer count before the freeze"))?;
    if !browser.set_lifecycle("frozen") {
        return Err(fail("Chrome refused to freeze the page"));
    }
    let frozen_at = Instant::now();
    while !native_count(&native).await.is_some_and(|count| count <= 1) {
        if frozen_at.elapsed() >= FREEZE_LIMIT {
            return Err(fail("the native side never dropped the frozen tab"));
        }
        time::sleep(Duration::from_secs(1)).await;
    }
    let frozen_for = frozen_at.elapsed();
    if !browser.set_lifecycle("active") {
        return Err(fail("Chrome refused to thaw the page"));
    }
    let thawed_at = Instant::now();
    let ticks_at_thaw =
        tab_ticks(page).ok_or_else(|| fail("the page gave no timer count at the thaw"))?;
    let roster_at_thaw = tab_count(page);
    if ticks_at_thaw > ticks_before + 5 {
        return Err(CellFailure(format!(
            "the page was not frozen: its timer ran {} times",
            ticks_at_thaw - ticks_before
        )));
    }

    let mut repair = Repair::default();
    let mut round = 0u32;
    let mut sent: Vec<String> = Vec::new();
    while !repair.is_done() && thawed_at.elapsed() < REPAIR_LIMIT {
        // One message each way per second.
        if round.is_multiple_of(4) {
            let number = round / 4;
            let text = format!("from-tab-{number}");
            call_page(
                page,
                "harness",
                &format!("send(null, '{text}').catch(()=>{{}})"),
            )
            .map_err(CellFailure)?;
            sent.push(text);
            // A send with no link is what the thaw looks like: not a failure.
            let _ = native.send(None, &format!("from-native-{number}")).await;
        }
        round += 1;
        time::sleep(Duration::from_millis(250)).await;
        // Each time is taken after its read, which can be slow.
        if repair.native_roster.is_none()
            && native_count(&native).await.is_some_and(|count| count > 1)
        {
            repair.native_roster = Some(thawed_at.elapsed());
        }
        if repair.to_tab.is_none()
            && page
                .evaluate("(document.getElementById('messages')||{}).textContent||''")
                .contains("from-native-")
        {
            repair.to_tab = Some(thawed_at.elapsed());
        }
        if repair.from_tab.is_none() && sent.iter().any(|text| native.saw_msg(text, false)) {
            repair.from_tab = Some(thawed_at.elapsed());
        }
    }
    let detail = format!(
        "frozen {:.0} s, tab roster at thaw {roster_at_thaw}; {}",
        frozen_for.as_secs_f64(),
        repair.report()
    );
    output::detail(&detail);
    if !repair.is_in_time() {
        return Err(CellFailure(format!(
            "the tab did not repair in {REPAIR_LIMIT:?}: {detail}"
        )));
    }
    Ok(detail)
}
