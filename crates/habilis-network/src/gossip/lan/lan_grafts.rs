use std::collections::{BTreeSet, HashMap, VecDeque};
use std::mem;
use std::time::Duration;

use iroh::{EndpointAddr, EndpointId, TransportAddr};

use super::lan_contact::{LanContact, Sight};
use crate::util::clock::Instant;

/// How many members one node asks to be its neighbor in one minute. A LAN with many members
/// announces them all at once, and the overlay needs a few links, not one to each at the same moment.
/// A member that finds no place in the minute is asked in a later one: the order of arrival must not
/// decide who is asked, because the first ones can be stale.
pub(super) const MAX_LAN_GRAFTS_PER_MINUTE: usize = 8;

pub(super) const GRAFT_WINDOW: Duration = Duration::from_mins(1);

/// How many requests of the window one member can take. A member whose record alternates between two
/// addresses is a changed record at each sighting and is asked at once each time, so without this cap
/// it takes every request of the window and no other member of the LAN is asked. The cap bounds one flapper, not
/// the window: four members that flap take all eight requests, and the window cap still holds.
pub(super) const MAX_ASKS_PER_MEMBER: usize = 2;

/// A member that the LAN showed.
#[derive(Debug, Clone)]
pub(super) struct Record {
    address: EndpointAddr,
    /// The addresses of the member that a request wrote into the book, and that the book did not hold before.
    /// An address that another source names after that request stays in this set, so it goes with the record too.
    written: BTreeSet<TransportAddr>,
    /// When the LAN showed it first.
    seen: Instant,
    contact: LanContact,
}

/// Whether the window has room for one more request to `member`. `recent` holds the requests that were
/// made, each with its age and its member. The window holds at most [`MAX_LAN_GRAFTS_PER_MINUTE`]
/// requests, and at most [`MAX_ASKS_PER_MEMBER`] of one member. An entry as old as the window is gone.
pub(super) fn window_has_room<Member: Eq>(
    recent: impl IntoIterator<Item = (Duration, Member)>,
    member: &Member,
) -> bool {
    let mut all = 0usize;
    let mut own = 0usize;
    for (age, asked) in recent {
        if age < GRAFT_WINDOW {
            all += 1;
            if asked == *member {
                own += 1;
            }
        }
    }
    all < MAX_LAN_GRAFTS_PER_MINUTE && own < MAX_ASKS_PER_MEMBER
}

/// The members that this node heard on the LAN, and what it asked of them.
#[derive(Debug, Default, Clone)]
pub(crate) struct LanGrafts {
    /// The members that the LAN shows now, each with the address that it announced. There is no bound of its
    /// own: the lookup holds the same members, and a record goes when the LAN reports the member gone. The same
    /// address is asked again only after its wait, and only while the member is not a neighbor; a changed one is
    /// asked at once: the first request can fail on an address that was not complete yet.
    pub(super) records: HashMap<EndpointId, Record>,
    recent: VecDeque<(Instant, EndpointId)>,
}

impl LanGrafts {
    /// Whether to ask the member at `addr` to be a neighbor now. `linked` is whether it already is
    /// one. A `true` counts against the cap.
    pub(crate) fn plan(&mut self, address: &EndpointAddr, linked: bool, now: Instant) -> bool {
        while self
            .recent
            .front()
            .is_some_and(|(at, _)| now.saturating_duration_since(*at) >= GRAFT_WINDOW)
        {
            self.recent.pop_front();
        }
        let ages = self
            .recent
            .iter()
            .map(|(at, member)| (now.saturating_duration_since(*at), *member));
        let sight = if linked {
            Sight::Neighbor
        } else if window_has_room(ages, &address.id) {
            Sight::Room
        } else {
            Sight::NoRoom
        };
        let contact = self
            .records
            .get(&address.id)
            .filter(|record| record.address == *address)
            .map(|record| record.contact);
        let step = LanContact::step(contact, sight, now, |at| now.saturating_duration_since(at));
        self.keep(address, step.next, now);
        if step.asks {
            self.recent.push_back((now, address.id));
        }
        step.asks
    }

    fn keep(&mut self, address: &EndpointAddr, contact: LanContact, now: Instant) {
        let record = self.records.entry(address.id).or_insert_with(|| Record {
            address: address.clone(),
            written: BTreeSet::new(),
            seen: now,
            contact,
        });
        record.address.clone_from(address);
        record.contact = contact;
    }

    /// The members that the LAN showed, for the tick that asks the ones with no link. The members that
    /// were never asked come first, and then the ones whose last contact is the oldest, so that no
    /// member takes the places of a minute from the others again and again. Members with the same contact and the
    /// same first sighting have no order among them. The sort is small: the heal tick
    /// runs it, and there is 1 record for each member that the LAN shows.
    pub(crate) fn records(&self) -> Vec<EndpointAddr> {
        let mut records: Vec<&Record> = self.records.values().collect();
        records.sort_unstable_by_key(|record| (record.contact.at(), record.seen));
        records
            .into_iter()
            .map(|record| record.address.clone())
            .collect()
    }

    /// Tests only: the first request that was made to `id` is `age` older.
    #[cfg(test)]
    pub(super) fn age_contact(&mut self, id: &EndpointId, age: Duration) {
        let record = self.records.get_mut(id).expect("a record of the member");
        let asked = record.contact.at().expect("the member was asked");
        assert_eq!(
            record.contact,
            LanContact::asked_first(asked),
            "only the first request can be made older"
        );
        let earlier = asked.checked_sub(age).expect("an instant that is earlier");
        record.contact = LanContact::asked_first(earlier);
    }

    /// A request wrote `addresses` of the member `id` into the book, which did not hold them before.
    pub(super) fn note_written(
        &mut self,
        id: &EndpointId,
        addresses: impl IntoIterator<Item = TransportAddr>,
    ) {
        if let Some(record) = self.records.get_mut(id) {
            record.written.extend(addresses);
        }
    }

    /// The member said goodbye, or the LAN says it is gone: a later announcement is news again. It
    /// gives the addresses that the requests to the member wrote.
    pub(crate) fn forget(&mut self, id: &EndpointId) -> BTreeSet<TransportAddr> {
        self.records
            .remove(id)
            .map_or_default(|record| record.written)
    }

    /// Takes the written addresses that `address`, the new announcement of the member, does not name out of its record:
    /// each announcement names all of them.
    pub(super) fn take_withdrawn(&mut self, address: &EndpointAddr) -> BTreeSet<TransportAddr> {
        let Some(record) = self.records.get_mut(&address.id) else {
            return BTreeSet::new();
        };
        let (kept, withdrawn) = mem::take(&mut record.written)
            .into_iter()
            .partition(|written| address.addrs.contains(written));
        record.written = kept;
        withdrawn
    }
}

#[cfg(kani)]
mod proofs;
