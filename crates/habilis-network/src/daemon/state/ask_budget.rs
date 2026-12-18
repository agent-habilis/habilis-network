//! The budget of the proof requests: how many asks go to one endpoint, how many go in all, and the reserve of the
//! claims of bound nicknames, each inside a window. The rules take their tables and their clock as parameters, so
//! that a proof runs them on small arrays and a count of seconds, and a node runs them on maps and `Instant`.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::time::Duration;

use crate::util::moment::Moment;
use crate::util::table::Table;
#[cfg(kani)]
use crate::util::table::vec_table::VecTable;

/// The proof requests that one endpoint gets, for each `ASK_BUDGET_WINDOW`. A peer that makes fresh session keys
/// (they are free) sets off one ask for each key to its own endpoint: each ask is a signature and a task that
/// holds a frame. The budget is checked before the request is signed.
pub(super) const ASKS_PER_ENDPOINT: usize = 8;
/// The proof requests that this node sends, for each `ASK_BUDGET_WINDOW`, in all: the asks after the first of an
/// endpoint need room in it. The first ask of each endpoint is guaranteed (it counts in it, and it needs none),
/// up to `FIRST_ASKS_IN_ALL` of them, so a window holds at most that many first asks plus the asks after them.
pub(super) const ASKS_IN_ALL: usize = 64;
/// The guaranteed first asks that this node sends, for each `ASK_BUDGET_WINDOW`, in all. Without it, the map of
/// counts (it drops its oldest endpoint) lets an endpoint whose count was dropped be first again, and the asks
/// follow the rate of an attacker that has many endpoints with a path. A window holds at most this number of
/// first asks, and `ASKS_IN_ALL` asks after them.
pub(super) const FIRST_ASKS_IN_ALL: usize = 256;
/// The first asks for sessions that claim a bound nickname (a restart of the member that holds the name, or an
/// intruder), for each window, outside the shared `FIRST_ASKS_IN_ALL`: an attacker that keeps many endpoints with a
/// path asking cannot starve the restart of a member that holds a name. The asks of the reserve count in the work in
/// all. At most `ASKS_PER_BOUND_NICKNAME` for each nickname, and at most `ASKS_PER_ENDPOINT` for each endpoint: an
/// attacker that claims 16 bound nicknames with 4 fresh sessions each uses the whole reserve, and the restart of
/// another bound nickname waits one window.
pub(super) const FIRST_ASKS_BOUND: usize = 64;
pub(super) const ASKS_PER_BOUND_NICKNAME: usize = 4;
/// The endpoints that the reserve counts. A window gives `FIRST_ASKS_BOUND` asks, so it adds that many endpoints
/// at most, and a new window keeps the ones that are still inside their own window: twice that number bounds the
/// map. Over it, the entries with the oldest first ask go.
const RESERVE_ENDPOINTS_MAX: usize = 2 * FIRST_ASKS_BOUND;
/// The window of the budget of the proof requests.
pub(super) const ASK_BUDGET_WINDOW: Duration = Duration::from_secs(10);
/// The endpoints that have a count in the budget: 256 at most. A count outside its window is dropped first, the
/// oldest one; a count inside its window is never dropped, and an endpoint that the full map does not track waits
/// in the deferred map until a window has moved.
pub(super) const ASK_BUDGET_ENDPOINTS_MAX: usize = 256;

/// The caps of the budget. A node runs [`Caps::NODE`]; a proof runs small caps, so that the tables stay small.
#[derive(Debug, Clone, Copy)]
pub(super) struct Caps {
    /// The asks that one endpoint gets in a window.
    pub(super) per_endpoint: usize,
    /// The asks after the first of an endpoint, in all, in a window.
    pub(super) in_all: usize,
    /// The first asks of endpoints, in all, in a window.
    pub(super) first_in_all: usize,
    /// The asks of the reserve of the bound nicknames, in a window.
    pub(super) first_bound: usize,
    /// The asks of the reserve for one nickname, in a window.
    pub(super) per_nickname: usize,
    /// The endpoints that have a count.
    pub(super) endpoints_max: usize,
    /// The endpoints that the reserve counts.
    pub(super) reserve_endpoints_max: usize,
    /// The window of every count.
    pub(super) window: Duration,
}

impl Caps {
    /// The caps of a node.
    pub(super) const NODE: Self = Self {
        per_endpoint: ASKS_PER_ENDPOINT,
        in_all: ASKS_IN_ALL,
        first_in_all: FIRST_ASKS_IN_ALL,
        first_bound: FIRST_ASKS_BOUND,
        per_nickname: ASKS_PER_BOUND_NICKNAME,
        endpoints_max: ASK_BUDGET_ENDPOINTS_MAX,
        reserve_endpoints_max: RESERVE_ENDPOINTS_MAX,
        window: ASK_BUDGET_WINDOW,
    };
}

/// The asks in all in one window: when it started, how many, and how many of them were the guaranteed first ask
/// of an endpoint.
#[derive(Debug, Clone, Copy)]
struct InAll<Time> {
    start: Time,
    asks: usize,
    firsts: usize,
}

/// The reserve of the asks of the claims of bound nicknames, in one window. Each table holds at most `first_bound`
/// entries from its own window, as many as the asks that one window allows.
#[derive(Debug)]
struct BoundReserve<Time, Counts, Names> {
    /// When the window started.
    start: Time,
    /// The asks that the reserve gave in it.
    total: usize,
    /// How many of them went for each nickname.
    by_nickname: Names,
    /// The first ask of each endpoint that the reserve served, and how many it got. The window of an endpoint is
    /// its own, so a reserve that starts a new window keeps the entries that are inside theirs. A window gives
    /// `first_bound` asks, so it adds that many entries at most, and a new window holds the ones it kept besides:
    /// `reserve_endpoints_max` in all.
    by_endpoint: Counts,
}

/// The count of the asks that went to each endpoint, the asks in all, and the reserve of the bound nicknames.
#[derive(Debug)]
pub(super) struct AskBudget<
    Peer,
    Name,
    Time,
    Counts = HashMap<Peer, (Time, usize)>,
    Names = HashMap<Name, usize>,
> {
    caps: Caps,
    // the proof requests sent to each endpoint in the window: when it started, and how many; `endpoints_max`
    // endpoints at most
    counts: Counts,
    bound: Option<BoundReserve<Time, Counts, Names>>,
    all: Option<InAll<Time>>,
    keys: PhantomData<(Peer, Name)>,
}

impl<Peer, Name, Time, Counts, Names> AskBudget<Peer, Name, Time, Counts, Names>
where
    Peer: Clone,
    Name: Clone,
    Time: Moment,
    Counts: Table<Peer, (Time, usize)> + Default,
    Names: Table<Name, usize> + Default,
{
    /// A budget with `caps` and no ask yet.
    pub(super) fn new(caps: Caps) -> Self {
        Self {
            caps,
            counts: Counts::default(),
            bound: None,
            all: None,
            keys: PhantomData,
        }
    }

    /// How many endpoints have a count.
    #[cfg(any(test, kani))]
    pub(super) fn endpoints(&self) -> usize {
        self.counts.len()
    }

    fn in_window(&self, start: Time, now: Time) -> bool {
        now.since(start) < self.caps.window
    }

    /// Whether one more proof request may go to `peer` at `now`, and the request is counted when it may. A
    /// session that claims a bound nickname (`claim`) has a reserve of its own, outside the shared budgets, while its
    /// endpoint is under its cap, and a full table of live counts does not refuse it: the ask goes out untracked.
    pub(super) fn ask(&mut self, peer: &Peer, claim: Option<&Name>, now: Time) -> bool {
        let caps = self.caps;
        let all = match self.all {
            Some(all) if self.in_window(all.start, now) => all,
            _ => InAll {
                start: now,
                asks: 0,
                firsts: 0,
            },
        };
        // An endpoint that the full table did not track has its asks in the reserve only. They count here as well,
        // or the endpoint starts again at 0 as soon as the table drops a count and has room for it, and it signs
        // twice its cap inside one window of the reserve.
        let (start, count) = match self.counts.get(peer) {
            Some(&(start, count)) if self.in_window(start, now) => (start, count),
            _ => self.reserve_count_of(peer, now).unwrap_or((now, 0)),
        };
        // A count that is inside its window is never dropped to make room: an endpoint that used its asks would
        // get a second budget. A full table of live counts defers an endpoint that it does not track.
        let tracked = self.counts.contains_key(peer);
        let has_room = self.has_room(now);
        // The reserve is for the SESSION that claims a bound nickname: any ask of it, while its endpoint is under
        // its own cap (an embedder keeps one endpoint across starts, so a restart can come on an endpoint with a
        // count). A full table of live counts leaves the ask untracked: it counts in the reserve and in the work
        // in all.
        if count < caps.per_endpoint
            && let Some(name) = claim
            && self.take_bound_reserve(peer, name, now)
        {
            self.all = Some(InAll {
                asks: all.asks + 1,
                ..all
            });
            if tracked || has_room {
                self.track(peer, (start, count + 1), now);
            }
            return true;
        }
        if !tracked && !has_room {
            return false;
        }
        // The first ask of an endpoint in the window is guaranteed: it needs no room in the budget in all (it counts
        // in it). The budget in all would otherwise be the vector of a starvation: one peer with a few endpoints
        // that have a path to us uses all of it, and every honest endpoint is deferred. Only the asks after the
        // first need both budgets. The first asks have a budget in all of their own.
        let first = count == 0;
        let over_all = if first {
            all.firsts >= caps.first_in_all
        } else {
            all.asks >= caps.in_all
        };
        if over_all || count >= caps.per_endpoint {
            self.all = Some(all);
            return false;
        }
        self.all = Some(InAll {
            start: all.start,
            asks: all.asks + 1,
            firsts: all.firsts + usize::from(first),
        });
        self.track(peer, (start, count + 1), now);
        true
    }

    /// Whether the table can take a count it does not track: it is not full, or it holds a count outside its window.
    fn has_room(&self, now: Time) -> bool {
        let mut counted = self.counts.iter();
        self.counts.len() < self.caps.endpoints_max
            || counted.any(|(_, &(counted_at, _))| !self.in_window(counted_at, now))
    }

    /// Set the count of `peer`. A full table drops its oldest count that is outside its window first (there is one
    /// when the caller found room).
    fn track(&mut self, peer: &Peer, count: (Time, usize), now: Time) {
        if !self.counts.contains_key(peer) && self.counts.len() >= self.caps.endpoints_max {
            let outside = |counted_at: Time| !self.in_window(counted_at, now);
            let oldest: Option<Peer> = oldest_where(&self.counts, now, outside);
            if let Some(oldest) = oldest {
                self.counts.remove(&oldest);
            }
        }
        self.counts.insert(peer.clone(), count);
    }

    /// The asks that the reserve gave to `peer` inside the window of that endpoint, with its first ask. `None` when
    /// the reserve gave it none, or when its own window has passed.
    fn reserve_count_of(&self, peer: &Peer, now: Time) -> Option<(Time, usize)> {
        let reserve = self.bound.as_ref()?;
        let &(first_ask, count) = reserve.by_endpoint.get(peer)?;
        self.in_window(first_ask, now).then_some((first_ask, count))
    }

    /// Take one ask out of the reserve of the claims of bound nicknames, if there is room for `name` and for `peer`.
    /// The reserve has its own window.
    ///
    /// The count of the endpoint is kept here as well as in `counts`, because a full table of live counts leaves
    /// the ask untracked there: an endpoint that claims several bound nicknames would otherwise get
    /// `per_nickname` asks for each of them, over the cap that every endpoint has.
    fn take_bound_reserve(&mut self, peer: &Peer, name: &Name, now: Time) -> bool {
        let caps = self.caps;
        let mut reserve = match self.bound.take() {
            Some(reserve) if now.since(reserve.start) < caps.window => reserve,
            // A new window of the reserve keeps the count of every endpoint that is inside its own window: the
            // window of an endpoint starts at its first ask, and it must not end with the window of the reserve.
            Some(mut passed) => {
                keep_live(&mut passed.by_endpoint, now, caps);
                BoundReserve {
                    start: now,
                    total: 0,
                    by_nickname: Names::default(),
                    by_endpoint: passed.by_endpoint,
                }
            }
            None => BoundReserve {
                start: now,
                total: 0,
                by_nickname: Names::default(),
                by_endpoint: Counts::default(),
            },
        };
        let used = reserve.by_nickname.get(name).copied().unwrap_or(0);
        let (first_ask, from_endpoint) = match reserve.by_endpoint.get(peer).copied() {
            Some((first_ask, count)) if now.since(first_ask) < caps.window => (first_ask, count),
            _ => (now, 0),
        };
        let allowed = reserve.total < caps.first_bound
            && used < caps.per_nickname
            && from_endpoint < caps.per_endpoint;
        if allowed {
            reserve.total += 1;
            reserve.by_nickname.insert(name.clone(), used + 1);
            reserve
                .by_endpoint
                .insert(peer.clone(), (first_ask, from_endpoint + 1));
        }
        self.bound = Some(reserve);
        allowed
    }
}

/// Keep the counts of the endpoints that are still inside their own window at `now`, at most
/// `reserve_endpoints_max` of them, the oldest first ask dropped first.
fn keep_live<Peer, Time, Counts>(counts: &mut Counts, now: Time, caps: Caps)
where
    Peer: Clone,
    Time: Moment,
    Counts: Table<Peer, (Time, usize)>,
{
    counts.retain(|_, &mut (first_ask, _)| now.since(first_ask) < caps.window);
    while counts.len() > caps.reserve_endpoints_max {
        // The newest first asks stay: they hold their cap for the longest, and the oldest ones end soonest anyway.
        let oldest: Option<Peer> = oldest_where(counts, now, |_| true);
        match oldest {
            Some(peer) => counts.remove(&peer),
            None => break,
        };
    }
}

/// The endpoint with the oldest first ask among those that `eligible` says yes to.
fn oldest_where<Peer, Time, Counts>(
    counts: &Counts,
    now: Time,
    eligible: impl Fn(Time) -> bool,
) -> Option<Peer>
where
    Peer: Clone,
    Time: Moment,
    Counts: Table<Peer, (Time, usize)>,
{
    let candidates = counts
        .iter()
        .filter(|(_, (first_ask, _))| eligible(*first_ask));
    let oldest = candidates.max_by_key(|(_, (first_ask, _))| now.since(*first_ask));
    oldest.map(|(peer, _)| peer.clone())
}

#[cfg(any(test, kani))]
mod second;

#[cfg(test)]
mod exhaustive;

#[cfg(kani)]
mod proofs;

/// The caps of a proof or an exhaustive test: small, and a window of 3 seconds.
#[cfg(any(test, kani))]
const SMALL_CAPS: Caps = Caps {
    per_endpoint: 2,
    in_all: 2,
    first_in_all: 2,
    first_bound: 2,
    per_nickname: 1,
    endpoints_max: 2,
    reserve_endpoints_max: 2,
    window: Duration::from_secs(3),
};

/// The tables of a proof are vectors, which Kani unrolls, and the tables of a test are the maps of production.
#[cfg(kani)]
type Tabled<Key, Value> = VecTable<Key, Value>;
#[cfg(all(test, not(kani)))]
type Tabled<Key, Value> = HashMap<Key, Value>;

/// The budget of a proof or an exhaustive test: endpoints and nicknames are bytes, the clock is a count of seconds.
#[cfg(any(test, kani))]
type SmallBudget =
    AskBudget<u8, u8, second::Second, Tabled<u8, (second::Second, usize)>, Tabled<u8, usize>>;
