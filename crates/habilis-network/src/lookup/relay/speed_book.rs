use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use iroh::RelayUrl;
use n0_future::task;
use n0_future::time::Instant;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::rung_speed::RungSpeed;
use super::{is_stopped, rung_speeds};

/// What one measurement read, rung by rung in the order of its list.
type Speeds = Vec<RungSpeed<RelayUrl>>;

/// The book of the process.
static SPEED_BOOK: LazyLock<SpeedBook> = LazyLock::new(SpeedBook::default);

/// The speeds of each relay list, measured once for every endpoint of the process. The member, the
/// blob endpoint and the endpoint of each blob fetch have the same list, and each probe is a
/// connection to a relay.
#[derive(Debug, Default)]
pub(super) struct SpeedBook {
    lists: Mutex<HashMap<Vec<RelayUrl>, Page>>,
}

/// What the book holds for one list.
#[derive(Debug, Default)]
struct Page {
    /// The last measurement in which a relay answered, and when it started.
    kept: Option<(Instant, Speeds)>,
    running: Option<Running>,
}

/// A measurement in a task of its own, so that no waiter ends it for the others.
#[derive(Debug)]
struct Running {
    started: Instant,
    /// Held by each waiter. The task stops, and closes its probes, once the last one drops it.
    interest: Weak<watch::Sender<()>>,
    done: watch::Receiver<Option<Speeds>>,
}

/// How a caller gets the speeds.
enum Lookup {
    Kept(Speeds),
    Wait {
        interest: Arc<watch::Sender<()>>, // The waiters of one measurement share it.
        done: watch::Receiver<Option<Speeds>>,
    },
}

/// The speeds of `list` from a measurement that started at `not_before` or later (`None`: from any
/// kept one). A kept result or a running measurement serves; else one starts, with `probe` for each
/// relay. `None` once `ended` resolves: the measurement goes on while another caller waits for it,
/// and else it has closed its probes when this returns.
pub(super) async fn speeds(
    list: &[RelayUrl],
    probe: Duration,
    not_before: Option<Instant>,
    ended: impl Future<Output = ()>,
) -> Option<Speeds> {
    let (interest, mut done) = match SPEED_BOOK.look_up(list, probe, not_before) {
        Lookup::Kept(speeds) => return Some(speeds),
        Lookup::Wait { interest, done } => (interest, done),
    };
    tokio::select! {
        speeds = measured(&mut done) => speeds,
        () = ended => {
            if let Some(last) = Arc::into_inner(interest) {
                drop(last);
                measured(&mut done).await;
            }
            None
        }
    }
}

/// Drop every kept and running measurement of the process.
#[cfg(any(test, feature = "iroh-test-utils"))]
pub(in crate::lookup) fn forget() {
    SPEED_BOOK.lists.lock().clear();
}

/// The result of a measurement, once it ends. `None` when its task was dropped with its runtime.
async fn measured(done: &mut watch::Receiver<Option<Speeds>>) -> Option<Speeds> {
    done.wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|speeds| speeds.clone())
}

impl SpeedBook {
    fn look_up(
        &'static self,
        list: &[RelayUrl],
        probe: Duration,
        not_before: Option<Instant>,
    ) -> Lookup {
        let mut lists = self.lists.lock();
        let page = lists.entry(list.to_vec()).or_default();
        if let Some((started, speeds)) = &page.kept
            && Some(*started) >= not_before
        {
            return Lookup::Kept(speeds.clone());
        }
        if let Some(running) = &page.running
            && Some(running.started) >= not_before
            && running.done.has_changed().is_ok()
            && let Some(interest) = running.interest.upgrade()
        {
            return Lookup::Wait {
                interest,
                done: running.done.clone(),
            };
        }
        let (interest, stop) = watch::channel(());
        let interest = Arc::new(interest); // The waiters of this measurement share it.
        let (result, done) = watch::channel(None);
        let started = Instant::now();
        page.running = Some(Running {
            started,
            interest: Arc::downgrade(&interest),
            done: done.clone(),
        });
        let list = list.to_vec();
        drop(task::spawn(async move {
            let speeds = rung_speeds(&list, probe, &stop).await;
            // A stopped measurement is cut short, and one with no answer says nothing of the
            // relays: neither is kept.
            if !is_stopped(&stop) && speeds.iter().any(|speed| speed.took.is_some()) {
                self.keep(list, started, speeds.clone());
            }
            result.send_replace(Some(speeds));
        }));
        Lookup::Wait { interest, done }
    }

    /// Keep `speeds`, unless a measurement that started later is kept.
    fn keep(&self, list: Vec<RelayUrl>, started: Instant, speeds: Speeds) {
        let mut lists = self.lists.lock();
        let page = lists.entry(list).or_default();
        if page.kept.as_ref().is_none_or(|(kept, _)| *kept < started) {
            page.kept = Some((started, speeds));
        }
    }
}
