//! The joiner side of the doors: a knock on every door at once, off the event loop.

use std::sync::{Arc, Weak};
use std::time::Duration;

use iroh::{Endpoint, EndpointAddr, EndpointId};
use n0_future::task::JoinSet;
use n0_future::time;

use crate::transport::ANSWER_HOLDS;
use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_ANSWER, DOOR_KNOCK_MAX_SPACING, DOOR_KNOCK_SPACING, HEAL_INTERVAL};

use super::DoorSite;
use super::knock::{DOOR_ALPN, DoorAnswer, Lane};

// A member that stays alone says why from the answers of the last `ANSWER_HOLDS`, and the doors can
// be its only ones. So the next answer must come first: the longest wait, then the heal tick that
// starts the round, then a door that answers at the last moment.
const _: () = assert!(
    DOOR_KNOCK_MAX_SPACING.as_secs() + HEAL_INTERVAL.as_secs() + DOOR_ANSWER.as_secs()
        < ANSWER_HOLDS.as_secs(),
    "the next answer of a door must come before the last one stops counting"
);

/// The rounds of knocks of a member with no link to another one.
#[derive(Debug, Default)]
pub(crate) struct Knocker {
    /// The knocks that run. Dropped, it ends them.
    round: JoinSet<Option<DoorAnswer>>,
    /// The doors with an open request, each with the mark that its request holds to its end.
    open: Vec<(EndpointId, Weak<()>)>,
    last: Option<Instant>,
    /// How long the next round waits after the last one.
    spacing: Duration,
    /// The wait that the last round set, which the next one doubles. None starts short.
    backoff: Option<Duration>,
}

impl Knocker {
    /// Knock on the doors of `sites` from `endpoint`, if a round is due: the last one is old
    /// enough, and none runs. A member that stays alone knocks less and less often, but while the
    /// answer of a door holds its claim (`held`) the rounds stay [`DOOR_KNOCK_SPACING`] apart: the
    /// holder may have no room for it yet. A held round does not wait for the earlier ones, since a
    /// silent door would delay the next ask of the one that answered. It passes over each door with
    /// an open request.
    pub(crate) fn knock(
        &mut self,
        endpoint: &Endpoint,
        sites: &[DoorSite],
        lane: Lane,
        held: bool,
    ) {
        if !held && !self.round.is_empty() {
            return;
        }
        self.open.retain(|(_, mark)| mark.strong_count() > 0);
        let free: Vec<&DoorSite> = sites
            .iter()
            .filter(|site| {
                let door = site.secret.public();
                self.open.iter().all(|(asked, _)| *asked != door)
            })
            .collect();
        // A round with no door to ask would only put off the next one.
        if free.is_empty() || !self.start_round(Instant::now(), held) {
            return;
        }
        for site in free {
            let mark = Arc::new(()); // Its task holds it, and `open` sees when the task ends.
            self.open
                .push((site.secret.public(), Arc::downgrade(&mark)));
            // The address is given to the dial and not added to the book: a door is no peer.
            let door = EndpointAddr::new(site.secret.public()).with_relay_url(site.relay.clone());
            let endpoint = endpoint.clone();
            self.round.spawn(async move {
                let answer = ask(&endpoint, door, lane, DOOR_ANSWER).await;
                drop(mark);
                answer
            });
        }
    }

    /// Whether a round may start at `now`. If so, it counts from `now`.
    fn start_round(&mut self, now: Instant, held: bool) -> bool {
        let wait = if held {
            self.spacing.min(DOOR_KNOCK_SPACING)
        } else {
            self.spacing
        };
        let spaced = self
            .last
            .is_none_or(|at| now.saturating_duration_since(at) >= wait);
        if !spaced {
            return false;
        }
        if held {
            // The backoff stands still, and goes on from here after the hold.
            self.spacing = DOOR_KNOCK_SPACING;
        } else {
            self.spacing = next_spacing(self.backoff);
            self.backoff = Some(self.spacing);
        }
        self.last = Some(now);
        true
    }

    /// End the knocks that run. The waits start short again, and the next round is still
    /// [`DOOR_KNOCK_SPACING`] after the last one, so a link that comes and goes gives no burst.
    pub(crate) fn stop(&mut self) {
        if !self.round.is_empty() {
            self.round = JoinSet::new();
        }
        // An aborted task may hold its mark for a moment yet.
        self.open.clear();
        self.spacing = self.spacing.min(DOOR_KNOCK_SPACING);
        self.backoff = None;
    }

    /// Whether an answer is still to come.
    pub(crate) fn is_waiting(&self) -> bool {
        !self.round.is_empty()
    }

    /// The next knock that ends: what its door answered, or `None` for no whole answer.
    pub(crate) async fn answer(&mut self) -> Option<DoorAnswer> {
        self.round.join_next().await?.ok().flatten()
    }
}

/// The wait after a round, from the one before it: none for the first round.
fn next_spacing(previous: Option<Duration>) -> Duration {
    previous.map_or(DOOR_KNOCK_SPACING, |spacing| {
        spacing.saturating_mul(2).min(DOOR_KNOCK_MAX_SPACING)
    })
}

/// 1 knock: the lane byte out, the answer back, all within `within`.
async fn ask(
    endpoint: &Endpoint,
    door: EndpointAddr,
    lane: Lane,
    within: Duration,
) -> Option<DoorAnswer> {
    let knock = async {
        let connection = endpoint.connect(door, DOOR_ALPN).await.ok()?;
        let (mut send, mut recv) = connection.open_bi().await.ok()?;
        send.write_all(&lane.frame()).await.ok()?;
        send.finish().ok()?;
        // A longer answer is an error of the read.
        let frame = recv.read_to_end(DoorAnswer::FRAME_LEN).await.ok()?;
        connection.close(0u32.into(), b"knocked");
        DoorAnswer::of_frame(&frame)
    };
    time::timeout(within, knock).await.ok().flatten()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use iroh::SecretKey;
    use n0_future::time;
    use tokio::sync::mpsc;

    use super::Knocker;
    use crate::beacon::door_tests::{OPENS, client, holder_with_plan, knock, mesh_with, relays};
    use crate::beacon::knock::Lane;
    use crate::beacon::{DoorPlan, DoorSite};
    use crate::transport::ANSWER_HOLDS;
    use crate::util::clock::Instant;
    use crate::util::tuning::{DOOR_ANSWER, HEAL_INTERVAL};

    #[test]
    fn a_lone_member_hears_a_door_again_before_the_last_answer_stops_counting() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let mut knocker = Knocker::default();
        // Its rounds start on the heal tick, for 20 minutes.
        let ticks = (0..80).map(|tick| HEAL_INTERVAL * tick);
        let rounds: Vec<Duration> = ticks
            .filter(|at| knocker.start_round(start + *at, false))
            .collect();

        // The answer of 1 round comes at once, that of the next one as late as it can.
        let longest: Option<Duration> = rounds
            .windows(2)
            .map(|pair| pair[1].saturating_sub(pair[0]))
            .max();

        assert!(
            longest.is_some_and(|gap| gap + DOOR_ANSWER < ANSWER_HOLDS),
            "{longest:?} between 2 rounds: a joiner would read that nobody answered"
        );
    }

    #[test]
    fn a_link_that_comes_and_goes_gives_no_round_at_each_loss() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut knocker = Knocker::default();
        assert!(knocker.start_round(at(0), false), "the first round");
        assert!(knocker.start_round(at(3), false), "3 s later");
        assert!(knocker.start_round(at(9), false), "6 s later");

        knocker.stop();

        assert!(
            !knocker.start_round(at(10), false),
            "1 s after the last round"
        );
        assert!(knocker.start_round(at(12), false), "3 s after it");
        assert!(
            knocker.start_round(at(15), false),
            "the waits start short again"
        );
    }

    #[test]
    fn a_member_that_stays_alone_knocks_up_to_1_round_in_40_s() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut spacing = None;
        let waits: Vec<u64> = (0..7)
            .map(|_| {
                let next = super::next_spacing(spacing);
                spacing = Some(next);
                next.as_secs()
            })
            .collect();

        assert_eq!(waits, [3, 6, 12, 24, 40, 40, 40], "the waits in seconds");
        assert_eq!(
            super::next_spacing(None),
            Duration::from_secs(3),
            "a new loss starts short"
        );
    }

    #[test]
    fn a_silent_door_does_not_hold_back_the_retry_of_the_one_that_answered() {
        let guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::run_multi_thread(guard, 4, async {
            let (urls, _servers) = relays(2).await;
            let mesh = mesh_with(&urls);
            let holder = SecretKey::generate().public();
            let (knocks, _queue) = mpsc::channel(8);
            let plan = DoorPlan::of(&mesh, knocks);
            let beacon = holder_with_plan(&plan, holder).await;
            let joiner = client(&urls[0], &urls).await;
            let open = plan.sites()[0].clone();
            // No endpoint has this identity, so a knock on it gets no answer.
            let silent = DoorSite {
                relay: urls[1].clone(),
                secret: SecretKey::generate(),
            };
            let door =
                iroh::EndpointAddr::new(open.secret.public()).with_relay_url(open.relay.clone());
            assert_eq!(
                knock(&joiner, door, OPENS).await,
                Some(holder),
                "the door is up"
            );
            let sites = [open, silent];
            let mut knocker = Knocker::default();
            knocker.knock(&joiner, &sites, Lane::AsItIs, true);
            let first = time::timeout(OPENS, knocker.answer())
                .await
                .expect("1 knock ends");
            assert_eq!(
                first.map(|answer| answer.holder),
                Some(holder),
                "the first answer is the one of the holder"
            );

            // 3 s later, with the request of the silent door still open.
            knocker.last = knocker
                .last
                .and_then(|at| at.checked_sub(Duration::from_secs(3)));
            knocker.knock(&joiner, &sites, Lane::AsItIs, true);

            assert_eq!(
                knocker.round.len(),
                2,
                "1 new request to the door that answered, and still 1 to the silent one"
            );
            let again = time::timeout(OPENS, knocker.answer())
                .await
                .expect("1 knock ends");
            assert_eq!(
                again.map(|answer| answer.holder),
                Some(holder),
                "asked again"
            );
            knocker.stop();
            joiner.close().await;
            beacon.shed_and_wait().await;
        });
    }

    #[test]
    fn a_held_claim_gets_a_round_each_3_s() {
        let _guard = ::habilis_network_test_tracing::init();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut knocker = Knocker::default();
        assert!(knocker.start_round(at(0), false), "the first round");

        for second in [3, 6, 9, 12, 15] {
            assert!(
                knocker.start_round(at(second), true),
                "no round at {second} s of the hold"
            );
        }

        assert!(knocker.start_round(at(18), false), "3 s after the hold");
        assert!(!knocker.start_round(at(21), false), "the waits grow again");
        assert!(knocker.start_round(at(24), false), "from where they were");
    }
}
