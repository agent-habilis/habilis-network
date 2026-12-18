use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::marker::PhantomData;
use std::time::Duration;

use crate::table::Table;
use crate::util::clock::Instant;

/// The answers this node sends per minute. A request is cheap to send; an answer is one proof, so
/// a flood of requests must not turn this node into a sender of proofs.
pub(crate) const ANSWERS_PER_MINUTE: usize = 30;
/// The most answers per minute at any roster size. It bounds the list of answer times in memory.
pub(crate) const ANSWERS_PER_MINUTE_MAX: usize = 1024;
const ANSWER_WINDOW: Duration = Duration::from_secs(60);

/// The answers per minute for a roster of `cap` peers: `cap`, kept between [`ANSWERS_PER_MINUTE`] and
/// [`ANSWERS_PER_MINUTE_MAX`]. The list of askers answered holds as many, so it is never smaller than the floor.
fn answer_cap(cap: usize) -> usize {
    cap.clamp(ANSWERS_PER_MINUTE, ANSWERS_PER_MINUTE_MAX)
}

#[derive(Debug)]
pub(crate) struct ProofBook<K, V, Held = HashMap<K, V>, Askers = HashMap<K, Instant>> {
    cap: usize,
    held: Held,
    kinds: PhantomData<V>,
    // the sessions in the order their proofs came, oldest first; as long as `held`, so bounded by the cap
    order: VecDeque<K>,
    refused: u64,
    answers: Vec<Instant>,
    // the askers answered in the last window, as many as the cap at most; as long as `answers` is bounded by the rate
    askers: Askers,
    answers_refused: u64,
}

impl<K, V, Held, Askers> ProofBook<K, V, Held, Askers>
where
    K: Eq + Hash + Clone,
    Held: Table<K, V> + Default,
    Askers: Table<K, Instant> + Default,
{
    pub(crate) fn with_cap(cap: usize) -> Self {
        Self {
            cap,
            held: Held::default(),
            kinds: PhantomData,
            order: VecDeque::new(),
            refused: 0,
            answers: Vec::new(),
            askers: Askers::default(),
            answers_refused: 0,
        }
    }

    pub(crate) fn insert(&mut self, key: K, value: V) {
        if self.held.contains_key(&key) || self.held.len() < self.cap {
            if self.held.insert(key.clone(), value).is_none() {
                self.order.push_back(key);
            }
        } else {
            self.refused += 1;
        }
    }

    /// Hold the proof of a session. At the cap, the oldest session that `is_live` denies goes first.
    /// If every held session is live, the proof is refused and counted.
    pub(crate) fn insert_evicting(&mut self, key: K, value: V, is_live: impl Fn(&K, &V) -> bool) {
        let full = !self.held.contains_key(&key) && self.held.len() >= self.cap;
        let held = &self.held;
        let is_dead = |session: &&K| {
            held.get(*session)
                .is_some_and(|proof| !is_live(session, proof))
        };
        let mut dead_ones = self.order.iter().filter(is_dead);
        if full && let Some(oldest_dead) = dead_ones.next().cloned() {
            self.remove(&oldest_dead);
        }
        self.insert(key, value);
    }

    /// Forget the proof of a session that left or that a newer run replaced.
    pub(crate) fn remove(&mut self, key: &K) {
        if self.held.remove(key).is_some() {
            self.order.retain(|held| held != key);
        }
    }

    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        self.held.get(key)
    }

    pub(crate) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.held.get_mut(key)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.held.iter()
    }

    /// The keys whose value `matches`, the oldest first.
    pub(crate) fn keys_where(&self, matches: impl Fn(&V) -> bool) -> Vec<K> {
        let held = &self.held;
        let wanted = |key: &&K| held.get(*key).is_some_and(&matches);
        self.order.iter().filter(wanted).cloned().collect()
    }

    pub(crate) fn len(&self) -> usize {
        self.held.len()
    }

    pub(crate) fn refused(&self) -> u64 {
        self.refused
    }

    /// Whether an answer may go out at `now`, within the per-minute cap. A refused answer is counted.
    pub(crate) fn allow_answer(&mut self, now: Instant, cap: usize) -> bool {
        self.answers
            .retain(|sent| now.saturating_duration_since(*sent) < ANSWER_WINDOW);
        if self.answers.len() < answer_cap(cap) {
            self.answers.push(now);
            true
        } else {
            self.answers_refused += 1;
            false
        }
    }

    /// Whether an answer to `asker` may go out at `now`: one answer per asker in each window, and
    /// the node-wide cap as the outer bound. The node-wide cap is `cap`, kept between 30 and 1024 a
    /// minute: a mesh of N peers asks N times when a node joins. A refused answer is counted.
    pub(crate) fn allow_answer_to(&mut self, asker: &K, now: Instant, cap: usize) -> bool {
        self.askers
            .retain(|_, sent| now.saturating_duration_since(*sent) < ANSWER_WINDOW);
        if self.askers.contains_key(asker) || self.askers.len() >= answer_cap(cap) {
            self.answers_refused += 1;
            return false;
        }
        if !self.allow_answer(now, cap) {
            return false;
        }
        self.askers.insert(asker.clone(), now);
        true
    }

    pub(crate) fn answers_refused(&self) -> u64 {
        self.answers_refused
    }
}

#[cfg(test)]
mod tests {
    use super::ProofBook;
    use crate::util::clock::Instant;
    use std::time::Duration;

    /// The node-wide cap of answers has a floor of 30 a minute, and the list of askers answered holds as many: a book
    /// that was made small must not throttle the askers below that floor.
    #[test]
    fn a_small_book_still_answers_thirty_askers_a_minute() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut book: ProofBook<u8, u8> = ProofBook::with_cap(4);
        let now = Instant::now();
        let answered = (0..40u8)
            .filter(|asker| book.allow_answer_to(asker, now, 30))
            .count();
        assert_eq!(
            answered, 30,
            "the floor of the node-wide cap, not the cap of the book"
        );
    }

    /// The book holds at most its cap of proofs: a proof past the cap is refused and counted, and a
    /// proof already held is never evicted.
    #[test]
    fn the_proof_book_refuses_past_its_cap_and_counts_it() {
        let mut book: ProofBook<u8, u8> = ProofBook::with_cap(4);
        for index in 0..40u8 {
            book.insert(index, index);
        }
        assert_eq!(book.len(), 4, "the book holds its cap");
        assert_eq!(book.refused(), 36, "every proof past the cap is counted");
        assert_eq!(book.get(&0), Some(&0), "a held proof is never evicted");
    }

    /// Each run of a peer is a new session. A session that a newer run replaced is removed, so the
    /// book keeps the newest session however many runs went by.
    #[test]
    fn a_replaced_session_is_removed_and_the_newest_always_verifies() {
        let mut book: ProofBook<u8, u8> = ProofBook::with_cap(4);
        for run in 0..40u8 {
            if let Some(older) = run.checked_sub(1) {
                book.remove(&older);
            }
            book.insert(run, run);
        }
        assert_eq!(book.get(&39), Some(&39), "the newest session verifies");
        assert_eq!(book.len(), 1, "only the newest session stays");
        assert_eq!(book.refused(), 0, "no proof was refused");
    }

    /// 40 members that each come once and never return must not fill the book: the oldest dead
    /// session goes, so the newest always verifies.
    #[test]
    fn dead_sessions_go_first_when_the_book_is_full() {
        let mut book: ProofBook<u8, u8> = ProofBook::with_cap(4);
        for member in 0..40u8 {
            book.insert_evicting(member, member, |_, _| false);
        }
        assert_eq!(book.get(&39), Some(&39), "the newest session verifies");
        assert_eq!(book.len(), 4, "the book holds its cap");
        assert_eq!(book.refused(), 0, "no proof was refused");
    }

    /// A live session is never evicted: if all are live and the book is full, the new proof is
    /// refused and counted.
    #[test]
    fn a_live_session_is_never_evicted() {
        let mut book: ProofBook<u8, u8> = ProofBook::with_cap(4);
        for member in 0..40u8 {
            book.insert_evicting(member, member, |_, _| true);
        }
        assert_eq!(book.get(&0), Some(&0), "the oldest live session stays");
        assert_eq!(book.len(), 4, "the book holds its cap");
        assert_eq!(book.refused(), 36, "every proof past the cap is counted");
    }

    /// One asker gets one answer per window, so a single asker cannot take the node-wide cap and
    /// starve the others.
    #[test]
    fn one_asker_gets_one_answer_per_window() {
        let mut book: ProofBook<u8, u8> = ProofBook::with_cap(4);
        let now = Instant::now();
        assert!(
            book.allow_answer_to(&1, now, 0),
            "the first request of an asker is answered"
        );
        assert!(
            !book.allow_answer_to(&1, now, 0),
            "its second request in the window is not"
        );
        assert!(
            book.allow_answer_to(&2, now, 0),
            "another asker is still answered"
        );
        let later = now + Duration::from_secs(61);
        assert!(
            book.allow_answer_to(&1, later, 0),
            "the next window answers the asker again"
        );
    }

    /// Answers to requests are capped per minute; the answers past the cap are refused and counted.
    #[test]
    fn answers_are_capped_per_window() {
        let mut book: ProofBook<u8, u8> = ProofBook::with_cap(4);
        let now = Instant::now();
        let allowed = (0..100).filter(|_| book.allow_answer(now, 0)).count();
        assert_eq!(
            allowed,
            super::ANSWERS_PER_MINUTE,
            "answers stop at the cap"
        );
        assert_eq!(
            book.answers_refused(),
            100 - super::ANSWERS_PER_MINUTE as u64,
            "every answer past the cap is counted"
        );
    }
}

#[cfg(kani)]
mod proofs;
