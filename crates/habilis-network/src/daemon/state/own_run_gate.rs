/// What the run of a session that speaks as our own nickname says about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwnRunGate {
    /// The session proves no run of our member, or a run older than the one live here: it does not enter.
    Refuse,
    /// The session is of our member, and its run is the live one or an older one that was seen already.
    Admit,
    /// The session is of our member, and this run is newer than the live one and than every run shown
    /// before: a newer run is active elsewhere, so this node is superseded. It is admitted, and the
    /// run is the newest seen from now on.
    Superseded(u64),
}

/// The gate for a session of our own nickname. `proved` is the run of its proof when that proof names our
/// member key, and `None` when no proof names it. `live` is the run of this node, and `newest_seen` is the
/// newest run that was shown to the caller as a supersession.
pub(crate) fn own_run_gate(live: u64, newest_seen: u64, proved: Option<u64>) -> OwnRunGate {
    match proved {
        Some(run) if run > live && run > newest_seen => OwnRunGate::Superseded(run),
        Some(run) if run >= live => OwnRunGate::Admit,
        Some(_) | None => OwnRunGate::Refuse,
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{OwnRunGate, own_run_gate};

    #[test]
    fn a_run_older_than_the_live_one_is_refused_and_a_proofless_session_too() {
        assert_eq!(
            own_run_gate(5, 0, Some(4)),
            OwnRunGate::Refuse,
            "an older run"
        );
        assert_eq!(
            own_run_gate(5, 0, None),
            OwnRunGate::Refuse,
            "no proof of our member"
        );
    }

    #[test]
    fn the_live_run_is_admitted_and_a_newer_one_supersedes_once() {
        assert_eq!(
            own_run_gate(5, 0, Some(5)),
            OwnRunGate::Admit,
            "the live run"
        );
        assert_eq!(
            own_run_gate(5, 0, Some(9)),
            OwnRunGate::Superseded(9),
            "a newer run, first sighting"
        );
        assert_eq!(
            own_run_gate(5, 9, Some(9)),
            OwnRunGate::Admit,
            "the same newer run, shown already"
        );
        assert_eq!(
            own_run_gate(5, 9, Some(7)),
            OwnRunGate::Admit,
            "a newer run below the newest shown"
        );
        assert_eq!(
            own_run_gate(5, 9, Some(10)),
            OwnRunGate::Superseded(10),
            "a still newer run"
        );
    }
}
