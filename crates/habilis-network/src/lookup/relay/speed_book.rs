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
use crate::util::tuning::RELAY_SPEED_MAX_AGE;

/// What one measurement read, rung by rung in the order of its list.
type Speeds = Vec<RungSpeed<RelayUrl>>;

/// The book of the process.
static SPEED_BOOK: LazyLock<SpeedBook> = LazyLock::new(|| SpeedBook::new(RELAY_SPEED_MAX_AGE));

/// The speeds of each relay list, measured once for every endpoint of the process. The member, the
/// blob endpoint and the endpoint of each blob fetch have the same list, and each probe is a
/// connection to a relay.
#[derive(Debug)]
pub(super) struct SpeedBook {
    lists: Mutex<HashMap<Vec<RelayUrl>, Page>>,
    /// The page of a result older than this goes, once nothing runs for its list.
    max_age: Duration,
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

/// [`SpeedBook::speeds`] of the book of the process, with a probe of `probe` for each relay.
pub(super) async fn speeds(
    list: &[RelayUrl],
    probe: Duration,
    not_before: Option<Instant>,
    ended: impl Future<Output = ()>,
) -> Option<Speeds> {
    let measure =
        move |urls: Vec<RelayUrl>, stop| async move { rung_speeds(&urls, probe, &stop).await };
    SPEED_BOOK.speeds(list, not_before, ended, measure).await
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
    fn new(max_age: Duration) -> Self {
        Self {
            lists: Mutex::default(),
            max_age,
        }
    }

    /// The speeds of `list` from a measurement that started at `not_before` or later (`None`: from
    /// any kept one). A kept result or a running measurement serves; else `measure` starts one, in
    /// a task of its own. It must end soon after the sender of its receiver is dropped. `None`
    /// once `ended` resolves: the measurement goes on while another caller waits for it, and else
    /// it has ended when this returns.
    async fn speeds<Measure, Measuring>(
        &'static self,
        list: &[RelayUrl],
        not_before: Option<Instant>,
        ended: impl Future<Output = ()>,
        measure: Measure,
    ) -> Option<Speeds>
    where
        Measure: FnOnce(Vec<RelayUrl>, watch::Receiver<()>) -> Measuring,
        Measuring: Future<Output = Speeds> + Send + 'static,
    {
        let (interest, mut done) = match self.look_up(list, not_before, measure) {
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

    fn look_up<Measure, Measuring>(
        &'static self,
        list: &[RelayUrl],
        not_before: Option<Instant>,
        measure: Measure,
    ) -> Lookup
    where
        Measure: FnOnce(Vec<RelayUrl>, watch::Receiver<()>) -> Measuring,
        Measuring: Future<Output = Speeds> + Send + 'static,
    {
        let mut lists = self.lists.lock();
        lists.retain(|_, page| page.is_of_use(self.max_age));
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
        let measuring = measure(list.clone(), stop.clone());
        drop(task::spawn(async move {
            let speeds = measuring.await;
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

impl Page {
    /// Whether a measurement runs for the list, or the kept result is no older than `max_age`.
    fn is_of_use(&self, max_age: Duration) -> bool {
        let runs: bool = self.running.as_ref().is_some_and(|running| {
            running.interest.strong_count() > 0 && running.done.borrow().is_none()
        });
        let fresh = self
            .kept
            .as_ref()
            .is_some_and(|(started, _)| started.elapsed() <= max_age);
        runs || fresh
    }
}

#[cfg(test)]
mod tests {
    use std::future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use iroh::RelayUrl;
    use n0_future::time::Instant;
    use tokio::sync::{oneshot, watch};
    use tokio::time;

    use super::{SpeedBook, Speeds};
    use crate::lookup::relay;
    use crate::lookup::relay::rung_speed::RungSpeed;

    fn list() -> Vec<RelayUrl> {
        vec!["https://a.example/".parse().expect("a relay URL")]
    }

    /// The speeds of [`list`] in which its relay took `millis`, or did not answer.
    fn answer(millis: Option<u64>) -> Speeds {
        let paired = list().into_iter();
        paired
            .map(|rung| RungSpeed {
                rung,
                tunnel: false,
                took: millis.map(Duration::from_millis),
            })
            .collect()
    }

    fn book(max_age: Duration) -> &'static SpeedBook {
        Box::leak(Box::new(SpeedBook::new(max_age)))
    }

    /// A measurement that says `millis` at once, and counts its starts.
    async fn ask(
        book: &'static SpeedBook,
        not_before: Option<Instant>,
        millis: Option<u64>,
        starts: &AtomicUsize,
    ) -> Option<Speeds> {
        let measure = |_list, _stop| {
            starts.fetch_add(1, Ordering::SeqCst);
            future::ready(answer(millis))
        };
        book.speeds(&list(), not_before, future::pending(), measure)
            .await
    }

    /// A measurement that ends when `release` says so, or when it is stopped. A stopped one sets
    /// `closed`, as a probe closes its endpoint, a moment after the stop.
    async fn held(
        release: oneshot::Receiver<()>,
        stop: watch::Receiver<()>,
        closed: Arc<AtomicBool>, // Shared with the test, which reads it.
    ) -> Speeds {
        tokio::select! {
            _ = release => answer(Some(10)),
            () = relay::stopped(Some(stop)) => {
                time::sleep(Duration::from_millis(100)).await;
                closed.store(true, Ordering::SeqCst);
                answer(None)
            }
        }
    }

    #[tokio::test]
    async fn a_waiter_that_ends_leaves_the_measurement_to_the_others() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let (release, released) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false)); // Shared with the measurement.
        let of_measure = Arc::clone(&closed);
        let list = list();
        let (end, ended): (oneshot::Sender<()>, _) = oneshot::channel();
        let first = book.speeds(&list, None, async { drop(ended.await) }, |_list, stop| {
            held(released, stop, of_measure)
        });
        let second = book.speeds(&list, None, future::pending(), |_list, _stop| async {
            panic!("a second measurement started")
        });
        let ends = async {
            time::sleep(Duration::from_millis(50)).await;
            drop(end);
            time::sleep(Duration::from_millis(50)).await;
            release.send(()).expect("the measurement waits");
        };

        let (first, second, ()) = tokio::join!(first, second, ends);

        assert_eq!(first, None, "the waiter that ended gets nothing");
        assert_eq!(second, Some(answer(Some(10))), "the other gets the result");
        assert!(
            !closed.load(Ordering::SeqCst),
            "the measurement was stopped"
        );
    }

    #[tokio::test]
    async fn the_probes_close_before_the_last_waiter_returns() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let (_release, released) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false)); // Shared with the measurement.
        let of_measure = Arc::clone(&closed);

        let got = book
            .speeds(
                &list(),
                None,
                time::sleep(Duration::from_millis(50)),
                |_list, stop| held(released, stop, of_measure),
            )
            .await;

        assert_eq!(got, None, "the waiter ended");
        assert!(
            closed.load(Ordering::SeqCst),
            "it returned with probes open"
        );
    }

    #[tokio::test]
    async fn a_caller_after_the_last_one_dropped_measures_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let (_release, released) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false)); // Shared with the measurement.
        let list = list();
        let dropped = book.speeds(&list, None, future::pending(), |_list, stop| {
            held(released, stop, closed)
        });
        assert!(
            time::timeout(Duration::from_millis(50), dropped)
                .await
                .is_err(),
            "the measurement does not end by itself"
        );
        let starts = AtomicUsize::new(0);

        let got = ask(book, None, Some(20), &starts).await;

        assert_eq!(got, Some(answer(Some(20))), "the new result");
        assert_eq!(starts.load(Ordering::SeqCst), 1, "a new measurement");
    }

    #[tokio::test]
    async fn a_kept_result_older_than_not_before_does_not_serve() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let starts = AtomicUsize::new(0);
        ask(book, None, Some(10), &starts).await;
        let kept = ask(book, None, Some(20), &starts).await;
        time::sleep(Duration::from_millis(5)).await;

        let newer = ask(book, Some(Instant::now()), Some(30), &starts).await;

        assert_eq!(kept, Some(answer(Some(10))), "the kept result serves");
        assert_eq!(
            newer,
            Some(answer(Some(30))),
            "it is too old for this caller"
        );
        assert_eq!(starts.load(Ordering::SeqCst), 2, "1 measurement each");
    }

    #[tokio::test]
    async fn an_older_measurement_does_not_replace_a_newer_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let older = Instant::now();
        time::sleep(Duration::from_millis(5)).await;
        book.keep(list(), Instant::now(), answer(Some(10)));
        book.keep(list(), older, answer(Some(20)));
        let starts = AtomicUsize::new(0);

        let got = ask(book, None, Some(30), &starts).await;

        assert_eq!(got, Some(answer(Some(10))), "the newer result");
    }

    #[tokio::test]
    async fn a_result_with_no_answer_is_not_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let starts = AtomicUsize::new(0);
        ask(book, None, None, &starts).await;

        ask(book, None, None, &starts).await;

        assert_eq!(starts.load(Ordering::SeqCst), 2, "each caller measures");
    }

    #[tokio::test]
    async fn the_page_of_an_old_result_goes() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_millis(20));
        book.keep(list(), Instant::now(), answer(Some(10)));
        time::sleep(Duration::from_millis(50)).await;
        let other = vec!["https://b.example/".parse().expect("a relay URL")];

        book.speeds(&other, None, future::pending(), |_list, _stop| {
            future::ready(answer(None))
        })
        .await;

        assert!(
            !book.lists.lock().contains_key(&list()),
            "the old page stays"
        );
    }
}
