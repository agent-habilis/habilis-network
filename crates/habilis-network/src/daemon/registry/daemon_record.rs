use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::util::awake_clock;
use crate::util::js_number::JsUint;

use super::{DaemonState, Departure};
use crate::protocol::{MeshId, Nickname};
use crate::util::process_start::ProcessStart;
use crate::util::{process, tuning};

/// What a daemon wrote into its registry file, after it took the lock of the file: one line of JSON,
/// `{"pid":N,"start":N,"mesh":"<mesh id>","nickname":"<nickname>","state_file":"<absolute path>"}`.
///
/// A run that begins to leave the mesh writes a second line after the record, `{"ends":N}` or `{"retires":N}`, and one
/// that serves again cuts it away. The record itself is never written again, so a reader never sees it empty or cut. A
/// second line that is cut, or of a kind that the reader does not know, says that the run is in no departure. `N` is the
/// time on the awake clock of the boot, in milliseconds.
///
/// The record is a hint for a person or a tool, and the lock is the truth for a caller that removes
/// files: read a record to list the daemons, and take the lock before you remove anything. The state
/// file is the real path of the daemon, or, for a run with no state file of its own, the default path
/// of the mesh and the nickname.
///
/// # Examples
///
/// A record that names a pid with another start is not live.
///
/// ```
/// use habilis_network::runtime::{DaemonRecord, DaemonState};
///
/// # fn demo(record: &DaemonRecord) {
/// // A reused pid has another start, so it reads as gone, not live.
/// let _state: DaemonState = record.state();
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DaemonRecord {
    /// The pid of the daemon.
    pub pid: u32,
    /// The start of the daemon process, as [`process::start_of`] gave it.
    pub start: JsUint,
    /// The mesh of the daemon.
    pub mesh: MeshId,
    /// The nickname of the daemon on the mesh.
    pub nickname: Nickname,
    /// The state file of the daemon, as an absolute path.
    pub state_file: PathBuf,
    /// The departure that the run is in, and when it began on the awake clock of the boot. `None` while it serves.
    departing: Option<(Departure, JsUint)>,
}

/// The second line of a lock file: the departure that the run is in.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum LaterLine {
    Ends(JsUint),
    Retires(JsUint),
}

impl From<(Departure, JsUint)> for LaterLine {
    fn from((departure, since): (Departure, JsUint)) -> Self {
        match departure {
            Departure::Ends => Self::Ends(since),
            Departure::Retires => Self::Retires(since),
        }
    }
}

impl From<LaterLine> for (Departure, JsUint) {
    fn from(line: LaterLine) -> Self {
        match line {
            LaterLine::Ends(since) => (Departure::Ends, since),
            LaterLine::Retires(since) => (Departure::Retires, since),
        }
    }
}

/// The text of a record, as it is written.
#[derive(Serialize)]
struct LineOut<'record> {
    pid: u32,
    start: JsUint,
    mesh: &'record str,
    nickname: &'record str,
    state_file: &'record Path,
}

/// The text of a record, as it is read: strings, so that a value that is no valid id reads as no record.
#[derive(Deserialize)]
struct LineIn {
    pid: u32,
    start: JsUint,
    mesh: String,
    nickname: String,
    state_file: PathBuf,
}

impl DaemonRecord {
    pub(in crate::daemon) fn new(
        pid: u32,
        start: JsUint,
        mesh: MeshId,
        nickname: Nickname,
        state_file: PathBuf,
    ) -> Self {
        Self {
            pid,
            start,
            mesh,
            nickname,
            state_file,
            departing: None,
        }
    }

    /// The record as the text of its lock file: its own line, and the line of its departure while the run is in one.
    pub(in crate::daemon) fn to_line(&self) -> serde_json::Result<String> {
        let mut text = self.record_line()?;
        text.push_str(&self.later_line()?);
        Ok(text)
    }

    /// The first line of the lock file, with the newline.
    pub(in crate::daemon) fn record_line(&self) -> serde_json::Result<String> {
        let line = LineOut {
            pid: self.pid,
            start: self.start,
            mesh: self.mesh.as_str(),
            nickname: self.nickname.as_str(),
            state_file: &self.state_file,
        };
        serde_json::to_string(&line).map(|text| format!("{text}\n"))
    }

    /// The second line of the lock file, with the newline, or nothing while the run serves.
    pub(in crate::daemon) fn later_line(&self) -> serde_json::Result<String> {
        let Some(departing) = self.departing else {
            return Ok(String::new());
        };
        serde_json::to_string(&LaterLine::from(departing)).map(|text| format!("{text}\n"))
    }

    /// Says that the run is in the departure of `departing` from its time on, or with `None` that it serves again.
    /// `false` when the record says so already.
    pub(in crate::daemon) fn set_departing(
        &mut self,
        departing: Option<(Departure, JsUint)>,
    ) -> bool {
        if self.departing.map(|(kind, _)| kind) == departing.map(|(kind, _)| kind) {
            return false;
        }
        self.departing = departing;
        true
    }

    /// The record in `text`, or `None` for an empty or cut line, and for a value that is no valid id.
    pub(super) fn parse(text: &str) -> Option<Self> {
        let (first, rest) = text.split_once('\n').unwrap_or((text, ""));
        let line: LineIn = serde_json::from_str(first.trim()).ok()?;
        // A second line with no newline is still being written.
        let later: Option<LaterLine> = rest
            .strip_suffix('\n')
            .and_then(|later| serde_json::from_str(later).ok());
        let departing = later.map(Into::into);
        Some(Self {
            pid: line.pid,
            start: line.start,
            mesh: MeshId::try_new(&line.mesh).ok()?,
            nickname: Nickname::try_new(&line.nickname).ok()?,
            state_file: line.state_file,
            departing,
        })
    }

    /// The departure that the run of this record is in: it said that it began one, and the time that the step may
    /// take is not over ([`tuning::NODE_LEAVE`] for an end, [`tuning::RUN_RETIRE`] for a retire). A step that takes
    /// longer reads as none, so a run that hangs stays visible. It says nothing of whether the process runs: ask
    /// [`Self::state`] first. It is a reason for a missing reply and no more: do not decide from it whether a place is
    /// free, because a reader can find none while the run changes from one departure to another.
    #[must_use]
    pub fn departure(&self) -> Option<Departure> {
        self.departure_at(JsUint::saturating(awake_clock::millis()))
    }

    fn departure_at(&self, now: JsUint) -> Option<Departure> {
        let (departure, since) = self.departing?;
        let bound = match departure {
            Departure::Ends => tuning::NODE_LEAVE,
            Departure::Retires => tuning::RUN_RETIRE,
        };
        let age = now.get().checked_sub(since.get())?;
        (u128::from(age) <= bound.as_millis()).then_some(departure)
    }

    /// Whether the daemon of this record runs: the pid and the start say it, with no lock taken.
    #[must_use]
    pub fn state(&self) -> DaemonState {
        self.state_given(&process::start_of(self.pid))
    }

    /// The state of the daemon of this record, given what the system says of its pid.
    fn state_given(&self, now: &ProcessStart) -> DaemonState {
        match now {
            ProcessStart::Live(start) if *start == self.start.get() => DaemonState::Live,
            ProcessStart::Live(_) | ProcessStart::Gone => DaemonState::Gone,
            ProcessStart::Unknown(_) => DaemonState::Unknown,
        }
    }
}

#[cfg(test)]
mod wire_vectors;

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::PathBuf;
    use std::process::{self, Command};

    use super::{DaemonRecord, DaemonState, Departure};
    use crate::protocol::js_number::MAX_SAFE_INTEGER;
    use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
    use crate::util::js_number::JsUint;
    use crate::util::process_start::ProcessStart;
    use crate::util::{process as system, tuning};

    /// The record of a daemon with this pid and start, on the id of a real mesh.
    fn record(pid: u32, start: u64) -> DaemonRecord {
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([4u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        let nickname = Nickname::try_new("swift-cedar").expect("a nickname");
        let start = JsUint::new(start).expect("a start below the bound");
        DaemonRecord::new(pid, start, id, nickname, PathBuf::from("/tmp/state.json"))
    }

    fn millis(value: u64) -> JsUint {
        JsUint::new(value).expect("a time below the bound")
    }

    #[test]
    fn a_departure_reads_only_while_its_step_may_take_its_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let began = 1_000_000;
        let kinds = [
            (Departure::Ends, tuning::NODE_LEAVE),
            (Departure::Retires, tuning::RUN_RETIRE),
        ];
        for (departure, step) in kinds {
            let mut record = record(4242, 7);
            let bound = u64::try_from(step.as_millis()).expect("a short time");

            let before = record.departure_at(millis(began));
            let first = record.set_departing(Some((departure, millis(began))));
            let second = record.set_departing(Some((departure, millis(began + 1))));

            assert_eq!(before, None, "a run that serves is in no departure");
            assert!(first, "a departure is said once");
            assert!(!second, "and no second time");
            let read = |now| record.departure_at(millis(now));
            assert_eq!(read(began), Some(departure), "from the moment it says so");
            assert_eq!(
                read(began + bound),
                Some(departure),
                "for as long as the step may take"
            );
            assert_eq!(
                read(began + bound + 1),
                None,
                "a step that hangs reads as none"
            );
            assert_eq!(read(began - 1), None, "a time after now is of another boot");
            assert_eq!(
                record.state_given(&ProcessStart::Gone),
                DaemonState::Gone,
                "a run that left a line and ended is gone"
            );
        }
    }

    #[test]
    fn the_line_after_the_record_says_how_the_run_is() {
        let _guard = ::habilis_network_test_tracing::init();
        let line = record(4242, 7).to_line().expect("a line");
        let full = format!("{line}{{\"retires\":5}}\n");
        let departing = |text: &str| {
            DaemonRecord::parse(text)
                .unwrap_or_else(|| panic!("no record in {text:?}"))
                .departing
        };
        let retires = Some((Departure::Retires, millis(5)));

        for length in line.len()..=full.len() {
            let text = &full[..length];
            let expected = if length == full.len() { retires } else { None };
            assert_eq!(departing(text), expected, "{text:?}");
        }
        assert_eq!(
            departing(&format!("{line}{{\"ends\":9}}\n")),
            Some((Departure::Ends, millis(9))),
            "the line of an end"
        );
        assert_eq!(
            departing(&format!("{line}{{\"drains\":4}}\n")),
            None,
            "a line of an unknown kind says nothing"
        );
        assert_eq!(
            departing(&format!("{line}odd\n")),
            None,
            "an odd line says nothing"
        );
    }

    /// The decision that leave acts on, in its 3 cases: it signals a pid only for a record that is live.
    #[test]
    fn the_state_of_a_daemon_follows_what_the_system_says_of_its_pid_and_start() {
        let _guard = ::habilis_network_test_tracing::init();
        let record = record(4242, 7);

        let same = record.state_given(&ProcessStart::Live(7));
        let reused = record.state_given(&ProcessStart::Live(8));
        let gone = record.state_given(&ProcessStart::Gone);
        let failed =
            record.state_given(&ProcessStart::Unknown(io::Error::other("the read failed")));

        assert_eq!(same, DaemonState::Live, "the pid has the recorded start");
        assert_eq!(
            reused,
            DaemonState::Gone,
            "a process that reuses the pid is not the daemon"
        );
        assert_eq!(gone, DaemonState::Gone, "no process has the pid");
        assert_eq!(failed, DaemonState::Unknown, "a failed read says nothing");
    }

    /// The same decision on real processes: this process with its own start is live, the same pid with another
    /// start is gone, and the pid of a child that was reaped is gone.
    #[test]
    fn the_state_of_a_record_is_read_from_the_real_process() {
        let _guard = ::habilis_network_test_tracing::init();
        let pid = process::id();
        let ProcessStart::Live(start) = system::start_of(pid) else {
            panic!("this process is live");
        };
        let mut child = Command::new("true").spawn().expect("a child");
        let child_pid = child.id();
        let child_start = match system::start_of(child_pid) {
            ProcessStart::Live(started) => started,
            ProcessStart::Gone | ProcessStart::Unknown(_) => 0,
        };
        child.wait().expect("the child is reaped");

        let own = record(pid, start).state();
        let reused = record(pid, start + 1).state();
        let reaped = record(child_pid, child_start).state();

        assert_eq!(own, DaemonState::Live, "this process with its own start");
        assert_eq!(reused, DaemonState::Gone, "this pid with another start");
        assert_eq!(reaped, DaemonState::Gone, "the pid of a reaped child");
    }

    /// The start of a process is an identity, not a counter: a start above the largest integer that `JavaScript` holds exactly can
    /// not be held (`JsUint`), is read as no record, and is never saturated into the start of another process.
    #[test]
    fn a_start_above_the_largest_javascript_integer_reads_as_no_record() {
        let at_bound = record(7, MAX_SAFE_INTEGER);

        let line = at_bound.to_line().expect("a start at the bound is written");
        let past = line.replace("9007199254740991", "9007199254740992");

        assert_eq!(
            DaemonRecord::parse(&line),
            Some(at_bound),
            "a start at the bound reads back"
        );
        assert_eq!(
            DaemonRecord::parse(&past),
            None,
            "a start above the bound reads as no record"
        );
    }
}
