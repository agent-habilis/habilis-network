//! Kani proofs of the gate on the run of a session that speaks as our own nickname.

use crate::daemon::state::own_run_gate::{self, OwnRunGate};

/// A run older than the live one never enters, and a session with no proof of our member never enters.
/// Whatever enters has a run that is the live one or newer.
#[kani::proof]
fn a_run_older_than_the_live_one_never_enters() {
    let live: u64 = kani::any();
    let newest: u64 = kani::any();
    let proved: Option<u64> = if kani::any() { Some(kani::any()) } else { None };

    let gate = own_run_gate::own_run_gate(live, newest, proved);

    match (gate, proved) {
        (OwnRunGate::Refuse, Some(run)) => {
            assert!(run < live, "only an older run is refused with a proof")
        }
        (OwnRunGate::Refuse, None) => {}
        (OwnRunGate::Admit | OwnRunGate::Superseded(_), Some(run)) => {
            assert!(
                run >= live,
                "an admitted run is not older than the live one"
            );
        }
        (OwnRunGate::Admit | OwnRunGate::Superseded(_), None) => {
            panic!("a session with no proof of our member entered");
        }
    }
    kani::cover!(
        gate == OwnRunGate::Refuse && proved.is_some(),
        "an older run is refused"
    );
    kani::cover!(
        gate == OwnRunGate::Refuse && proved.is_none(),
        "no proof is refused"
    );
    kani::cover!(gate == OwnRunGate::Admit, "a run is admitted");
    kani::cover!(
        matches!(gate, OwnRunGate::Superseded(_)),
        "a run supersedes"
    );
}

/// The newest run shown strictly rises on each supersession, and the same run is never shown twice.
#[kani::proof]
fn the_newest_run_seen_rises_strictly_and_a_run_supersedes_once() {
    let live: u64 = kani::any();
    let newest: u64 = kani::any();
    let run: u64 = kani::any();

    let first = own_run_gate::own_run_gate(live, newest, Some(run));
    if let OwnRunGate::Superseded(shown) = first {
        assert_eq!(shown, run, "the run shown is the run of the proof");
        assert!(shown > newest, "the newest seen rises strictly");
        let again = own_run_gate::own_run_gate(live, shown, Some(run));
        assert_eq!(
            again,
            OwnRunGate::Admit,
            "the same run does not supersede twice"
        );
    }
    kani::cover!(matches!(first, OwnRunGate::Superseded(_)), "a supersession");
}
