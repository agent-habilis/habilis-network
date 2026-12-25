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

/// How long a measurement waits for the relays of its list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Window {
    /// [`RELAY_SPEED_GRACE`](crate::util::tuning::RELAY_SPEED_GRACE) after the first answer: a
    /// member that waits for a home takes the first one soon.
    Short,
    /// The whole probe for each relay, so that a slow one has a time too.
    Full,
    /// Whether the relay accepts at all, for a list of one kept home: the probe ends at its first
    /// connection error, so that a relay that refuses says so at once.
    Accepts,
}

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

/// What the book holds for one list, window by window: a measurement of one window neither
/// replaces nor discards one of another.
#[derive(Debug, Default)]
struct Page {
    /// Indexed by [`Window`].
    slots: [Slot; 3],
}

/// What a page holds for one window.
#[derive(Debug, Default)]
struct Slot {
    /// The last measurement in which a relay answered.
    kept: Option<Kept>,
    running: Option<Running>,
}

/// A measurement that the book keeps.
#[derive(Debug)]
struct Kept {
    started: Instant,
    /// A short one has no time for a slow relay, so it does not serve a full caller.
    window: Window,
    speeds: Speeds,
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
    window: Window,
    ended: impl Future<Output = ()>,
) -> Option<Speeds> {
    let measure = move |urls: Vec<RelayUrl>, stop| async move {
        rung_speeds(&urls, probe, window, &stop).await
    };
    SPEED_BOOK
        .speeds(list, not_before, window, ended, measure)
        .await
}

/// Whether the book of the process keeps a result of `list` that started at `not_before` or later.
pub(super) fn has_kept(list: &[RelayUrl], not_before: Option<Instant>) -> bool {
    SPEED_BOOK.has_kept(list, not_before)
}

/// Drop the kept result of `list` in the book of the process, if it started before `before`.
pub(super) fn distrust(list: &[RelayUrl], before: Instant) {
    SPEED_BOOK.distrust(list, before);
}

/// Drop every kept and running measurement of the process.
#[cfg(feature = "iroh-test-utils")]
pub(in crate::lookup) fn forget() {
    SPEED_BOOK.forget();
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

    #[cfg(any(test, feature = "iroh-test-utils"))]
    fn forget(&self) {
        self.lists.lock().clear();
    }

    fn has_kept(&self, list: &[RelayUrl], not_before: Option<Instant>) -> bool {
        let lists = self.lists.lock();
        lists.get(list).is_some_and(|page| {
            let mut kept = page.slots.iter().filter_map(|slot| slot.kept.as_ref());
            kept.any(|kept| Some(kept.started) >= not_before)
        })
    }

    /// Drop what `list` has from before `before`, kept or running. The waiters of a running one
    /// still get its result.
    fn distrust(&self, list: &[RelayUrl], before: Instant) {
        if let Some(page) = self.lists.lock().get_mut(list) {
            for slot in &mut page.slots {
                slot.kept = slot.kept.take().filter(|kept| kept.started >= before);
                slot.running = slot.running.take().filter(|run| run.started >= before);
            }
        }
    }

    /// The speeds of `list` from a measurement that started at `not_before` or later (`None`: from
    /// any kept one). A kept result or a running measurement serves; else `measure` starts one, in
    /// a task of its own. A [`Window::Full`] caller is served by full
    /// measurements only, and a [`Window::Short`] caller does not join a running full one. It must end soon after the sender of its receiver is dropped. `None`
    /// once `ended` resolves: the measurement goes on while another caller waits for it, and else
    /// it has ended when this returns.
    async fn speeds<Measure, Measuring>(
        &'static self,
        list: &[RelayUrl],
        not_before: Option<Instant>,
        window: Window,
        ended: impl Future<Output = ()>,
        measure: Measure,
    ) -> Option<Speeds>
    where
        Measure: FnOnce(Vec<RelayUrl>, watch::Receiver<()>) -> Measuring,
        Measuring: Future<Output = Speeds> + Send + 'static,
    {
        let (interest, mut done) = match self.look_up(list, not_before, window, measure) {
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
        window: Window,
        measure: Measure,
    ) -> Lookup
    where
        Measure: FnOnce(Vec<RelayUrl>, watch::Receiver<()>) -> Measuring,
        Measuring: Future<Output = Speeds> + Send + 'static,
    {
        let mut lists = self.lists.lock();
        lists.retain(|_, page| page.is_of_use(self.max_age));
        let page = lists.entry(list.to_vec()).or_default();
        // A full caller asks for the time of each relay, which only a full measurement has.
        let enough = |made: Window| window != Window::Full || made == Window::Full;
        let eligible = page.slots.iter().filter_map(|slot| slot.kept.as_ref());
        let newest = eligible
            .filter(|kept| Some(kept.started) >= not_before && enough(kept.window))
            .max_by_key(|kept| kept.started);
        if let Some(kept) = newest {
            return Lookup::Kept(kept.speeds.clone());
        }
        // A caller that waits for a home does not wait out a full window, and a full caller has
        // no use for a short one: each joins its own window only.
        let slot = &mut page.slots[window as usize];
        if let Some(running) = &slot.running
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
        slot.running = Some(Running {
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
                self.keep(&list, window, &result, speeds.clone());
            }
            result.send_replace(Some(speeds));
        }));
        Lookup::Wait { interest, done }
    }

    /// Keep `speeds` of the measurement that sends to `result`, if the page still holds it as
    /// the running one of its window: not one that a later start, [`Self::distrust`] or a forget
    /// took out.
    fn keep(
        &self,
        list: &[RelayUrl],
        window: Window,
        result: &watch::Sender<Option<Speeds>>,
        speeds: Speeds,
    ) {
        let mut lists = self.lists.lock();
        let Some(page) = lists.get_mut(list) else {
            return;
        };
        let slot = &mut page.slots[window as usize];
        let held = slot.running.as_ref();
        if let Some(running) = held.filter(|run| run.done.same_channel(&result.subscribe())) {
            slot.kept = Some(Kept {
                started: running.started,
                window,
                speeds,
            });
        }
    }
}

impl Page {
    /// Drop the kept results older than `max_age`. Whether a measurement runs for the list, or a
    /// result is left.
    fn is_of_use(&mut self, max_age: Duration) -> bool {
        self.slots.iter_mut().fold(false, |of_use, slot| {
            let runs: bool = slot.running.as_ref().is_some_and(|running| {
                running.interest.strong_count() > 0 && running.done.borrow().is_none()
            });
            slot.kept = slot
                .kept
                .take()
                .filter(|kept| kept.started.elapsed() <= max_age);
            of_use || runs || slot.kept.is_some()
        })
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

    use super::{SpeedBook, Speeds, Window};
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
        book.speeds(
            &list(),
            not_before,
            Window::Short,
            future::pending(),
            measure,
        )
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

    /// A result that proved wrong serves nobody, also when the measurement after it has no answer
    /// to take its place. One that started later stays.
    #[tokio::test]
    async fn a_distrusted_result_serves_nobody() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_mins(5));
        let starts = AtomicUsize::new(0);
        ask(book, None, Some(10), &starts).await;

        book.distrust(&list(), Instant::now() - Duration::from_secs(60));
        ask(book, None, Some(10), &starts).await;
        let kept_served = starts.load(Ordering::SeqCst);
        book.distrust(&list(), Instant::now());
        ask(book, None, None, &starts).await;
        ask(book, None, None, &starts).await;

        assert_eq!(kept_served, 1, "a result that started later stays");
        assert_eq!(
            starts.load(Ordering::SeqCst),
            3,
            "the distrusted one is gone"
        );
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
        let first = book.speeds(
            &list,
            None,
            Window::Short,
            async { drop(ended.await) },
            |_list, stop| held(released, stop, of_measure),
        );
        let second = book.speeds(
            &list,
            None,
            Window::Short,
            future::pending(),
            |_list, _stop| async { panic!("a second measurement started") },
        );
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
                Window::Short,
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
        let dropped = book.speeds(
            &list,
            None,
            Window::Short,
            future::pending(),
            |_list, stop| held(released, stop, closed),
        );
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
        let (release, released) = oneshot::channel();
        let older = held_caller(book, Window::Short, released);
        let starts = AtomicUsize::new(0);
        let newer = async {
            settle().await;
            ask(book, Some(Instant::now()), Some(20), &starts).await;
            release.send(()).expect("the measurement waits");
        };
        tokio::join!(older, newer);

        let got = ask(book, None, Some(30), &starts).await;

        assert_eq!(got, Some(answer(Some(20))), "the newer result");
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
    async fn a_short_measurement_does_not_wait_for_a_running_full_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let (_release, released) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false)); // Shared with the measurement.
        let list = list();
        let full = book.speeds(
            &list,
            None,
            Window::Full,
            future::pending(),
            |_list, stop| held(released, stop, closed),
        );
        let starts = AtomicUsize::new(0);
        let short = async {
            time::sleep(Duration::from_millis(20)).await;
            ask(book, None, Some(20), &starts).await
        };
        let got = tokio::select! {
            got = short => got,
            _ = full => panic!("the full measurement never ends"),
            () = time::sleep(Duration::from_secs(5)) => panic!("it waited for the full one"),
        };

        assert_eq!(got, Some(answer(Some(20))), "its own result");
        assert_eq!(starts.load(Ordering::SeqCst), 1, "its own measurement");
    }

    #[tokio::test(start_paused = true)]
    async fn a_measurement_that_never_ends_gives_no_speeds_after_3_probe_windows() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let list = list();
        let hangs = book.speeds(
            &list,
            None,
            Window::Short,
            future::pending(),
            |_list, _stop| future::pending(),
        );
        let started = Instant::now();

        let got = time::timeout(
            Duration::from_hours(1),
            relay::bounded(Duration::from_secs(10), hangs),
        )
        .await
        .expect("it ends");

        assert_eq!(got, None, "no speeds");
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(30),
            "3 probe windows"
        );
    }

    #[tokio::test]
    async fn a_running_measurement_keeps_its_page_and_takes_a_second_caller() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_millis(1));
        let (release, released) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false)); // Shared with the measurement.
        let list = list();
        let first = book.speeds(
            &list,
            None,
            Window::Short,
            future::pending(),
            |_list, stop| held(released, stop, closed),
        );
        let other = vec!["https://b.example/".parse().expect("a relay URL")];
        let starts = AtomicUsize::new(0);
        let rest = async {
            time::sleep(Duration::from_millis(20)).await;
            book.speeds(
                &other,
                None,
                Window::Short,
                future::pending(),
                |_list, _stop| future::ready(answer(None)),
            )
            .await;
            assert!(
                book.lists.lock().contains_key(&list),
                "a look-up of another list dropped the running page"
            );
            let second = ask(book, None, Some(20), &starts);
            let ends = async {
                time::sleep(Duration::from_millis(20)).await;
                release.send(()).expect("the measurement waits");
            };
            tokio::join!(second, ends).0
        };

        let (first, second) = tokio::join!(first, rest);

        assert_eq!(first, Some(answer(Some(10))), "the result");
        assert_eq!(second, Some(answer(Some(10))), "the same result");
        assert_eq!(starts.load(Ordering::SeqCst), 0, "no second measurement");
    }

    #[tokio::test]
    async fn a_waiter_gets_its_result_after_the_book_forgot() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let (release, released) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false)); // Shared with the measurement.
        let list = list();
        let waits = book.speeds(
            &list,
            None,
            Window::Short,
            future::pending(),
            |_list, stop| held(released, stop, closed),
        );
        let forgets = async {
            time::sleep(Duration::from_millis(20)).await;
            book.forget();
            release.send(()).expect("the measurement waits");
        };

        let (got, ()) = tokio::join!(waits, forgets);

        assert_eq!(got, Some(answer(Some(10))), "the result");
    }

    #[tokio::test]
    async fn a_kept_short_result_serves_a_short_caller_only() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let starts = AtomicUsize::new(0);
        ask(book, None, Some(10), &starts).await;

        let short = ask(book, None, Some(20), &starts).await;
        let full = book
            .speeds(
                &list(),
                None,
                Window::Full,
                future::pending(),
                |_list, _stop| future::ready(answer(Some(30))),
            )
            .await;
        let after = ask(book, None, Some(40), &starts).await;

        assert_eq!(short, Some(answer(Some(10))), "a short caller takes it");
        assert_eq!(full, Some(answer(Some(30))), "a full caller measures");
        assert_eq!(
            after,
            Some(answer(Some(30))),
            "a short one takes a full one"
        );
    }

    /// A held measurement of `window` for a caller of `book`.
    async fn held_caller(
        book: &'static SpeedBook,
        window: Window,
        release: oneshot::Receiver<()>,
    ) -> Option<Speeds> {
        let closed = Arc::new(AtomicBool::new(false)); // The measurement wants one.
        book.speeds(&list(), None, window, future::pending(), |_list, stop| {
            held(release, stop, closed)
        })
        .await
    }

    /// A caller of `window` whose own measurement says `millis` at once.
    async fn at_once(book: &'static SpeedBook, window: Window, millis: u64) -> Option<Speeds> {
        book.speeds(&list(), None, window, future::pending(), |_list, _stop| {
            future::ready(answer(Some(millis)))
        })
        .await
    }

    async fn settle() {
        time::sleep(Duration::from_millis(20)).await;
    }

    #[tokio::test]
    async fn a_short_start_leaves_a_running_full_one_to_be_shared() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let (release, released) = oneshot::channel();
        let (_short_release, short_released) = oneshot::channel();
        let first = held_caller(book, Window::Full, released);
        let short = held_caller(book, Window::Short, short_released);
        let rest = async {
            settle().await;
            let second = at_once(book, Window::Full, 30);
            let ends = async {
                settle().await;
                release.send(()).expect("the measurement waits");
            };
            tokio::join!(second, ends).0
        };

        let (first, second) = tokio::select! {
            got = async { tokio::join!(first, rest) } => got,
            _ = short => panic!("the short measurement never ends"),
        };

        assert_eq!(first, Some(answer(Some(10))), "the full result");
        assert_eq!(second, Some(answer(Some(10))), "the same one");
    }

    #[tokio::test]
    async fn a_full_result_that_ends_after_a_newer_short_one_serves_a_full_caller() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let (release, released) = oneshot::channel();
        let full = held_caller(book, Window::Full, released);
        let short = async {
            settle().await;
            at_once(book, Window::Short, 20).await;
            release.send(()).expect("the measurement waits");
        };
        tokio::join!(full, short);

        let of_full = at_once(book, Window::Full, 30).await;
        let of_short = at_once(book, Window::Short, 40).await;

        assert_eq!(of_full, Some(answer(Some(10))), "the full one is kept");
        assert_eq!(
            of_short,
            Some(answer(Some(20))),
            "a short caller takes the newest"
        );
    }

    /// Run a measurement, do `meanwhile` while it runs, and say what its waiter got and what
    /// the next caller gets.
    async fn across(
        book: &'static SpeedBook,
        meanwhile: impl FnOnce(),
    ) -> (Option<Speeds>, Option<Speeds>) {
        let (release, released) = oneshot::channel();
        let waits = held_caller(book, Window::Short, released);
        let does = async {
            settle().await;
            meanwhile();
            release.send(()).expect("the measurement waits");
        };
        let (got, ()) = tokio::join!(waits, does);
        (got, at_once(book, Window::Short, 30).await)
    }

    #[tokio::test]
    async fn a_measurement_that_runs_across_a_distrust_is_not_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));

        let (got, next) = across(book, || book.distrust(&list(), Instant::now())).await;

        assert_eq!(got, Some(answer(Some(10))), "its waiter gets it");
        assert_eq!(next, Some(answer(Some(30))), "the next one measures");
    }

    #[tokio::test]
    async fn a_measurement_that_runs_across_a_forget_is_not_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));

        let (got, next) = across(book, || book.forget()).await;

        assert_eq!(got, Some(answer(Some(10))), "its waiter gets it");
        assert_eq!(next, Some(answer(Some(30))), "the next one measures");
    }

    #[tokio::test]
    async fn a_measurement_that_starts_after_the_cutoff_is_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_hours(1));
        let cutoff = Instant::now();
        settle().await;

        let (_, next) = across(book, || book.distrust(&list(), cutoff)).await;

        assert_eq!(next, Some(answer(Some(10))), "the kept one");
    }

    #[tokio::test]
    async fn the_page_of_an_old_result_goes() {
        let _guard = ::habilis_network_test_tracing::init();
        let book = book(Duration::from_millis(20));
        at_once(book, Window::Short, 10).await;
        time::sleep(Duration::from_millis(50)).await;
        let other = vec!["https://b.example/".parse().expect("a relay URL")];

        book.speeds(
            &other,
            None,
            Window::Short,
            future::pending(),
            |_list, _stop| future::ready(answer(None)),
        )
        .await;

        assert!(
            !book.lists.lock().contains_key(&list()),
            "the old page stays"
        );
    }
}
