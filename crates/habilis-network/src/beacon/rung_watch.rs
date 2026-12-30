use std::collections::{BTreeMap, BTreeSet};

use iroh::EndpointId;
use n0_future::task::JoinHandle;
use tokio::sync::mpsc;

use crate::lookup::{ProbeAnswer, TransportHandles, await_close, build_endpoint};
use crate::protocol::meshes::LookupOpts;
use crate::util::clock::Instant;
use crate::util::tuning::{RECLAIM_WINDOW, RENDEZVOUS_CLOSE, RENDEZVOUS_PROBE, heal_interval};

use super::{RendezvousParams, rung_answer, rung_is_busy, rung_probes_are_blind};

use n0_future::{task, time};
use std::mem;
#[cfg(test)]
use std::time::Duration;
/// What a busy rung said when it was last asked.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RungReading {
    pub(crate) answer: ProbeAnswer,
    pub(crate) read_at: Instant,
    /// Since when the rung has said nothing, and not answered since. Kept across probes: a rung
    /// that stays silent is bound once it has been silent for the whole reclaim window.
    pub(crate) silent_since: Option<Instant>,
    /// The ask that this reading answers.
    pub(crate) generation: u64,
}

/// A probe task that is out for a rung, and since when.
#[derive(Clone, Copy, Debug)]
pub(crate) struct InFlight {
    pub(crate) generation: u64,
    pub(crate) since: Instant,
}

/// What a probe task found out about one rung. The event loop notes it in its [`RungWatch`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct RungReport {
    pub(crate) port: u16,
    pub(crate) answer: ProbeAnswer,
    /// Which ask of the rung this answers: a task that was given up can still report, and its
    /// report is not the answer that the loop waits for.
    pub(crate) generation: u64,
}

/// What a report of generation `report` does to a rung, given the generation of the ask in flight for it, the floor
/// under which the asks were made before the last clear, and the generation of the stored reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReportStep {
    /// Another ask is in flight than the one this answers: the report changes nothing.
    Ignored,
    /// The ask in flight is answered, and the answer is older than the floor or the stored reading, so it is
    /// not kept.
    AskEnded,
    /// The ask in flight is answered, and the answer is kept.
    Recorded,
    /// No ask is in flight, and the answer is newer than the floor and the stored reading, so it is kept.
    Unasked,
}

/// A report of an older ask never ends a newer one, and never overwrites a newer reading or one that
/// came after the readings were cleared.
fn report_step(asked: Option<u64>, floor: u64, stored: Option<u64>, report: u64) -> ReportStep {
    if asked.is_some_and(|generation| generation != report) {
        return ReportStep::Ignored;
    }
    let stale = report < floor || stored.is_some_and(|generation| report < generation);
    match (asked.is_some(), stale) {
        (true, true) => ReportStep::AskEnded,
        (true, false) => ReportStep::Recorded,
        (false, true) => ReportStep::Ignored,
        (false, false) => ReportStep::Unasked,
    }
}

/// How a walk reads a rung that is bound by somebody else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RungRead {
    /// It answered as the beacon of our own mesh.
    Ours,
    /// It answered, and was not ours.
    Foreign,
    /// It has said nothing for the whole reclaim window: read as foreign.
    SilentLongEnough,
    /// It said nothing, and not for long enough yet: the walk waits.
    Silent,
    /// No fresh reading: somebody has to ask.
    Unknown,
}

/// What the event loop knows of the busy rungs of a private ladder, and the probe tasks that find
/// out more.
///
/// The ladder walk is instant: it binds a free rung, reads what is here, and asks for what it does
/// not know by spawning a probe task, as the public path does with `spawn_rival_probe`. It never
/// waits for a rung. The report of a probe task arrives on the loop, which notes it here and walks
/// again at once. A reading is fresh for one heal tick; a silent rung keeps the time it was first
/// read silent until it answers.
#[derive(Debug)]
pub(crate) struct RungWatch {
    pub(crate) readings: BTreeMap<u16, RungReading>,
    /// The rungs that a probe task is out for, and since when. A task that has not reported for
    /// longer than one heal tick is dead (the loop that would have noted it, or the runtime, is
    /// gone) and the rung is asked again.
    pub(crate) in_flight: BTreeMap<u16, InFlight>,
    /// The generation of the next ask. A report of an ask that is no longer the one in flight, or
    /// that is older than the stored reading or than the last clear, is ignored.
    pub(crate) next_generation: u64,
    /// The asks below this generation were made before the last clear of the readings.
    pub(crate) generation_floor: u64,
    /// The same floor for 1 rung: its asks below this generation were made before this member
    /// released it.
    released_floor: BTreeMap<u16, u64>,
    /// How many consecutive checks of our own rung did not answer as ours, and the reading that
    /// was counted last, so that one reading is one check however often a tick reads it.
    pub(crate) own_misses: u32,
    pub(crate) own_counted: Option<Instant>,
    /// The rungs that the walk read as held by a foreign listener, and has not read as ours since.
    /// A reading expires after a heal tick, this does not: the book must not take such a rung
    /// back each time the rendezvous is registered again.
    pub(crate) foreign: BTreeSet<u16>,
    /// The rungs whose last probe was answered and ended without an identity: a refusal, a close,
    /// an alert that is not about the key. A busy, closing or starting beacon of our own mesh does
    /// that, and so does a listener of another program, so the answer cannot tell them apart. A
    /// dial of the rendezvous id tries every address of the id, and such a listener fails the dial
    /// as a whole, so the rung stays out of the book until it answers as ours. Silence is not
    /// here: a host too loaded to answer reads the same, so a silent rung is asked again, and it
    /// stays out of the book like a refusing one until it answers as ours.
    pub(crate) refused: BTreeSet<u16>,
    /// The rungs that the walk read as serving the beacon of our own mesh, and has not read
    /// otherwise since, each with the time of the last reading as ours. Only these are offered to
    /// iroh for the rendezvous id ([`Self::offered_rungs`]): a rung that nobody has proven to be
    /// ours can be taken by the beacon of another mesh whose ladder shares the port, and a dial
    /// that meets it ends on its identity. A reading as ours is good for one heal tick, as a
    /// cached reading is: a member that is meshed reads no more, so the rung is offered at a
    /// registration only while the reading is fresh. The end of the reading does not take the rung
    /// out of the book or off the endpoint: only evidence does ([`Self::not_ours_rungs`]).
    pub(crate) ours: BTreeMap<u16, Instant>,
    /// The rungs that this member released (it shed its beacon on them): the book is cleaned at
    /// once, and the endpoint, which only an async tick can tell, forgets them at the next heal
    /// tick ([`Self::take_retired`]).
    retired: BTreeSet<u16>,
    pub(crate) reports: mpsc::UnboundedSender<RungReport>,
    /// The probe tasks that are out. A task reports before it closes its prober, so the loop that
    /// ends has to wait for them: [`Self::finish`].
    pub(crate) tasks: Vec<JoinHandle<()>>,
}

impl RungWatch {
    pub(crate) fn new(reports: mpsc::UnboundedSender<RungReport>) -> Self {
        Self {
            readings: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            next_generation: 1,
            generation_floor: 0,
            released_floor: BTreeMap::new(),
            own_misses: 0,
            own_counted: None,
            foreign: BTreeSet::new(),
            refused: BTreeSet::new(),
            ours: BTreeMap::new(),
            retired: BTreeSet::new(),
            reports,
            tasks: Vec::new(),
        }
    }

    /// A watch whose reports go nowhere: for a state that no loop drives.
    pub(crate) fn detached() -> Self {
        Self::new(mpsc::unbounded_channel().0)
    }

    /// The walk read `port` as serving our beacon.
    pub(crate) fn clear_foreign(&mut self, port: u16) {
        self.foreign.remove(&port);
        self.refused.remove(&port);
        self.ours.insert(port, Instant::now());
        self.retired.remove(&port);
    }

    /// Our beacon on `port` is gone (shed, or released to re-probe): the rung is not ours any more,
    /// and the next registration must not offer it. Another mesh whose ladder shares the port can
    /// bind it, and only a later reading says what holds it.
    pub(crate) fn release_rung(&mut self, port: u16) {
        self.ours.remove(&port);
        // The cached reading goes too: it stays readable for a heal tick, and a walk that reached
        // the port while it is still busy would take it for the answer of the rung.
        self.readings.remove(&port);
        // An ask that is out read the rung before the release, so its late report says nothing now.
        self.in_flight.remove(&port);
        self.released_floor.insert(port, self.next_generation);
        self.retired.insert(port);
    }

    /// The walk read `port` as held by a foreign listener.
    pub(crate) fn mark_foreign(&mut self, port: u16) {
        self.foreign.insert(port);
        self.ours.remove(&port);
    }

    /// The rungs that the book offers for the rendezvous id: those that the walk read as ours
    /// within the last heal tick, and that no later reading took back ([`Self::foreign`],
    /// [`Self::refused`]). A rung that was never read, or whose reading was not "ours" or is
    /// older than a heal tick, stays out until a probe says it is ours.
    pub(crate) fn offered_rungs(&self) -> Vec<u16> {
        let now = Instant::now();
        let mut offered: Vec<u16> = Vec::new();
        for (port, read_at) in &self.ours {
            if Self::alive(*read_at, now)
                && !self.foreign.contains(port)
                && !self.refused.contains(port)
            {
                offered.push(*port);
            }
        }
        offered
    }

    /// The rungs that this member released and has not read or bound as ours since, for the
    /// endpoint to forget. A rung that it claimed again is no longer in the set.
    pub(crate) fn take_retired(&mut self) -> Vec<u16> {
        mem::take(&mut self.retired).into_iter().collect()
    }

    /// The rungs that a reading says are not ours: another mesh holds them (foreign), or a
    /// listener without an identity answers there (refused). Only these leave the book and the
    /// endpoint. A rung that nobody read lately is no evidence: the absence of a reading says
    /// nothing, and a member that is meshed does not read the ladder.
    pub(crate) fn not_ours_rungs(&self) -> Vec<u16> {
        self.foreign.union(&self.refused).copied().collect()
    }

    /// Whether the last probe of `port` was answered without an identity.
    pub(crate) fn refused(&self, port: u16) -> bool {
        self.refused.contains(&port)
    }

    /// Whether a probe task is out, and not dead.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> bool {
        let now = Instant::now();
        self.in_flight
            .values()
            .any(|probe| Self::alive(probe.since, now))
    }

    /// Whether a probe that was asked at `since` is still waited for. After one heal tick it is
    /// given up: the task, or the loop that would note its report, is gone.
    fn alive(since: Instant, now: Instant) -> bool {
        now.saturating_duration_since(since) < heal_interval()
    }

    /// Note what a probe task found.
    ///
    /// A probe that was given up can still report. Its report is ignored when the rung was asked
    /// again since, when a newer ask has been noted, and when the readings were cleared after the
    /// ask: it would end the wait for the probe in flight and put an old answer in as fresh.
    pub(crate) fn note(&mut self, report: RungReport, now: Instant) {
        let stored: Option<u64> = self
            .readings
            .get(&report.port)
            .map(|reading| reading.generation);
        let asked: Option<u64> = self
            .in_flight
            .get(&report.port)
            .map(|probe| probe.generation);
        let floor = self
            .released_floor
            .get(&report.port)
            .map_or(self.generation_floor, |&released| {
                released.max(self.generation_floor)
            });
        let step = report_step(asked, floor, stored, report.generation);
        match step {
            ReportStep::Ignored => return,
            ReportStep::AskEnded | ReportStep::Recorded => {
                self.in_flight.remove(&report.port);
            }
            ReportStep::Unasked => {}
        }
        if step == ReportStep::AskEnded {
            return;
        }
        let gap = heal_interval().saturating_mul(3);
        let silent_since: Option<Instant> = match report.answer {
            ProbeAnswer::NoAnswer | ProbeAnswer::Refused => {
                let reading = self
                    .readings
                    .get(&report.port)
                    .filter(|before| now.saturating_duration_since(before.read_at) < gap);
                Some(
                    reading
                        .and_then(|before| before.silent_since)
                        .unwrap_or(now),
                )
            }
            ProbeAnswer::Ours | ProbeAnswer::Foreign => None,
        };
        if report.answer == ProbeAnswer::Refused {
            self.refused.insert(report.port);
        } else {
            self.refused.remove(&report.port);
        }
        // A walk marks a foreign rung only when it reaches it, and it offers a rung from `ours`
        // before that.
        if matches!(report.answer, ProbeAnswer::Refused | ProbeAnswer::Foreign) {
            self.ours.remove(&report.port);
        }
        self.readings.insert(
            report.port,
            RungReading {
                answer: report.answer,
                read_at: now,
                silent_since,
                generation: report.generation,
            },
        );
    }

    /// Forget every reading: the ladder is ours now. The asks made so far are over, and the late
    /// report of one of them is ignored.
    pub(crate) fn forget(&mut self) {
        self.readings.clear();
        self.refused.clear();
        self.ours.clear();
        self.generation_floor = self.next_generation;
        self.own_misses = 0;
        self.own_counted = None;
    }

    /// Whether the holder of the beacon on `own_port` should shed it: its own rung did not answer
    /// as ours at two consecutive checks, and never at one, so that a busy moment does not take a
    /// healthy beacon from the members that joined through it. A check is a probe task dialing
    /// the rung from a throwaway endpoint, one attempt, never blind; a reading that says ours
    /// resets the count.
    ///
    /// What it does not see: a beacon whose endpoint answers while its gossip is wedged.
    pub(crate) fn own_rung_failed(
        &mut self,
        params: &RendezvousParams,
        node: EndpointId,
        own_port: u16,
    ) -> bool {
        match self.reading(own_port, Instant::now()) {
            RungRead::Ours => {
                self.own_misses = 0;
                self.own_counted = None;
                // The check of the beacon that we hold is a reading as ours: its rung stays offered.
                if let Some(read_at) = self.ours.get_mut(&own_port) {
                    *read_at = Instant::now();
                }
                false
            }
            RungRead::Unknown => {
                // The answer to this check comes after the tick that asks. Until then the rung is
                // the one that this member bound, so it stays offered: without a reading to stamp
                // it, it would leave the offered set every second tick. After a check that read
                // as not ours, the check that is out is no news, and the stamp stays old.
                if self.own_misses == 0
                    && let Some(read_at) = self.ours.get_mut(&own_port)
                {
                    *read_at = Instant::now();
                }
                self.ask(params, node, own_port, false);
                false
            }
            RungRead::Foreign | RungRead::SilentLongEnough | RungRead::Silent => {
                let read_at = self.readings.get(&own_port).map(|reading| reading.read_at);
                if read_at != self.own_counted {
                    self.own_misses = self.own_misses.saturating_add(1);
                    self.own_counted = read_at;
                }
                self.own_misses >= 2
            }
        }
    }

    /// The count of the checks of our own rung is over: the beacon was shed.
    pub(crate) fn own_check_done(&mut self) {
        self.own_misses = 0;
        self.own_counted = None;
    }

    /// Tests only: every probe task that is out has been out for longer than a heal tick, as when
    /// one has passed: the task is given up and the rung is asked again.
    #[cfg(all(test, feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub(crate) fn expire_probes_in_flight(&mut self) {
        let long_ago = heal_interval().saturating_mul(2);
        for probe in self.in_flight.values_mut() {
            probe.since = probe.since.checked_sub(long_ago).unwrap_or(probe.since);
        }
    }

    /// Tests only: every rung is last read as ours longer ago than a heal tick, as when one has
    /// passed.
    #[cfg(test)]
    pub(crate) fn expire_ours(&mut self) {
        let long_ago = heal_interval().saturating_mul(2);
        for read_at in self.ours.values_mut() {
            *read_at = read_at.checked_sub(long_ago).unwrap_or(*read_at);
        }
    }

    /// Tests only: every reading is older than a heal tick, as when one has passed.
    #[cfg(test)]
    pub(crate) fn expire_readings(&mut self) {
        let long_ago = heal_interval().saturating_mul(2);
        for reading in self.readings.values_mut() {
            reading.read_at = reading
                .read_at
                .checked_sub(long_ago)
                .unwrap_or(reading.read_at);
        }
    }

    /// How a walk reads `port` now. A reading older than a heal tick is `Unknown` and asks again.
    /// `Ours` and `Foreign` act at once. A silent or refusing rung stays `Silent` until two
    /// reports of silence are a window apart, and then it is `SilentLongEnough`.
    pub(crate) fn reading(&self, port: u16, now: Instant) -> RungRead {
        let Some(reading) = self.readings.get(&port) else {
            return RungRead::Unknown;
        };
        if now.saturating_duration_since(reading.read_at) >= heal_interval() {
            return RungRead::Unknown;
        }
        match reading.answer {
            ProbeAnswer::Ours => RungRead::Ours,
            ProbeAnswer::Foreign => RungRead::Foreign,
            // The window is measured between two reports, not up to now: the reading is fresh
            // for a heal tick, and one report read a window later is still one sample.
            ProbeAnswer::NoAnswer | ProbeAnswer::Refused => match reading.silent_since {
                Some(since)
                    if reading.read_at.saturating_duration_since(since) >= RECLAIM_WINDOW =>
                {
                    RungRead::SilentLongEnough
                }
                _ => RungRead::Silent,
            },
        }
    }

    /// Spawn one probe of `port`, if none is out. `blindable`: the claim walk's probes are the
    /// ones that a test makes read silence; the check of the lower rungs is not.
    pub(crate) fn ask(
        &mut self,
        params: &RendezvousParams,
        node: EndpointId,
        port: u16,
        blindable: bool,
    ) {
        let now = Instant::now();
        if self
            .in_flight
            .get(&port)
            .is_some_and(|probe| Self::alive(probe.since, now))
        {
            return;
        }
        let generation = self.next_generation;
        self.next_generation = self.next_generation.saturating_add(1);
        self.in_flight.insert(
            port,
            InFlight {
                generation,
                since: now,
            },
        );
        let reports = self.reports.clone();
        let id = params.id;
        let blind = blindable && rung_probes_are_blind(node);
        self.tasks.retain(|task| !task.is_finished());
        self.tasks.push(task::spawn(async move {
            // A throwaway identity, for the reason `rung_answer` gives, and with no address
            // lookup: the dial carries the one address that it asks about, and a lookup could
            // hand it another path of the id, which would answer for the id and not the rung.
            let prober = if blind {
                None
            } else {
                build_endpoint(
                    &LookupOpts::loopback(),
                    None,
                    None,
                    Vec::new(),
                    TransportHandles::default(),
                )
                .await
                .ok()
            };
            let asked = Instant::now();
            let answer = match &prober {
                Some(prober) => rung_answer(prober, id, port).await,
                None => ProbeAnswer::NoAnswer,
            };
            // Silence is read once the probe has given up, never sooner: a probe that could not
            // dial (blind, no endpoint, a dial that failed at once) waits out the rest of that
            // time, so that a walk that asks a silent rung again does not ask in a loop.
            if answer == ProbeAnswer::NoAnswer {
                time::sleep(
                    RENDEZVOUS_PROBE
                        .saturating_sub(Instant::now().saturating_duration_since(asked)),
                )
                .await;
            }
            // The report goes before the close: closing an endpoint that dialed a silent rung
            // takes about 3 s, and the silence of a rung is timed from the arrival of the report.
            // A closed channel means the loop is gone: the report is stale.
            let _ = reports.send(RungReport {
                port,
                answer,
                generation,
            });
            if let Some(prober) = prober {
                await_close(RENDEZVOUS_CLOSE, "rung prober", prober.close()).await;
            }
        }));
    }

    /// Waits for the probe tasks that are out, so that every prober has closed its endpoint when
    /// this returns. A prober that dials a silent rung gives up after `RENDEZVOUS_PROBE` and
    /// then takes about 3 s to close, and more on a loaded host. Each task bounds its own dial
    /// and its own close, so the wait has no total of its own: one total for all the tasks left
    /// a slow close running, and the runtime drop then took its endpoint down open. A close that
    /// passes its bound is dropped, and iroh logs the open endpoint; it has no close that skips
    /// the log.
    pub(crate) async fn finish(&mut self) {
        for task in mem::take(&mut self.tasks) {
            let _ = task.await;
        }
    }

    /// The port of a rung below `own` that answered as the beacon of our own mesh, if one did.
    /// The busy rungs that have no fresh reading are asked, and the answer comes with a later
    /// call. A rung that said nothing, or refused, or that nobody holds is not an answer: a
    /// holder never gives up its bind on an unknown. A lower rung is asked only when the std
    /// socket check (`rung_is_busy`) reads it busy. If iroh binds a family that the check does
    /// not see, the holder never asks and never sheds. The C, CP and D cases on the fix tree
    /// are the proof of that assumption.
    pub(crate) fn lower_rung_that_answers(
        &mut self,
        params: &RendezvousParams,
        node: EndpointId,
        own: usize,
    ) -> Option<u16> {
        let now = Instant::now();
        let mut answered = None;
        let lower_ports: &[u16] = &params.bind_ports[..own.min(params.bind_ports.len())];
        for &port in lower_ports {
            match self.reading(port, now) {
                RungRead::Ours => {
                    tracing::info!(target: "habilis_network::beacon", node = %node.fmt_short(), port, "a lower rung answers as the beacon of our mesh");
                    answered = Some(port);
                    break;
                }
                RungRead::Unknown if rung_is_busy(port) => self.ask(params, node, port, false),
                RungRead::Foreign
                | RungRead::SilentLongEnough
                | RungRead::Silent
                | RungRead::Unknown => {}
            }
        }
        answered
    }

    /// Tests only: say that `port` has been silent for `by` already.
    #[cfg(test)]
    pub(crate) fn age_silence(&mut self, port: u16, by: Duration) {
        if let Some(reading) = self.readings.get_mut(&port) {
            reading.silent_since = Instant::now().checked_sub(by);
        }
    }
}

#[cfg(kani)]
mod proofs;
