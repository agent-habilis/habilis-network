//! Kani proofs of the gate for the payload of a connection under a lookup-only relay.

use crate::transport::payload_path::{PathFact, gate_admits};

/// The most paths of one connection in a proof.
const PATHS: usize = 2;

/// A symbolic list of up to `PATHS` paths.
fn any_facts() -> Vec<PathFact> {
    let count: usize = kani::any();
    kani::assume(count <= PATHS);
    let mut facts = Vec::new();
    for _ in 0..count {
        facts.push(PathFact {
            relay: kani::any(),
            selected: kani::any(),
        });
    }
    facts
}

/// Whether a list holds a selected path that is not the relay.
fn holds_selected_direct(facts: &[PathFact]) -> bool {
    let mut found = false;
    for path in facts {
        found |= path.selected && !path.relay;
    }
    found
}

/// Whether a list holds a selected path, the relay or not.
fn holds_selected(facts: &[PathFact]) -> bool {
    let mut found = false;
    for path in facts {
        found |= path.selected;
    }
    found
}

/// Whether a list holds a path that is not the relay.
fn holds_direct(facts: &[PathFact]) -> bool {
    let mut found = false;
    for path in facts {
        found |= !path.relay;
    }
    found
}

/// A connection is admitted exactly when it has a selected path that is not the relay, or it selected no path,
/// has an open path that is not the relay and another connection of the same remote has one selected: a
/// connection that selected its relay path, a remote on the relay, or a connection with only the relay path,
/// is refused.
#[kani::proof]
#[kani::unwind(4)]
fn the_gate_admits_exactly_a_proven_direct_remote() {
    let own = any_facts();
    let other_count: usize = kani::any();
    kani::assume(other_count <= 2);
    let mut others: Vec<Vec<PathFact>> = Vec::new();
    for _ in 0..other_count {
        others.push(any_facts());
    }

    let admitted = gate_admits(&own, &others);

    let mut remote_selected_direct = false;
    for facts in &others {
        remote_selected_direct |= holds_selected_direct(facts);
    }
    let expected = holds_selected_direct(&own)
        || (!holds_selected(&own) && holds_direct(&own) && remote_selected_direct);
    assert_eq!(
        admitted, expected,
        "the gate admits a selected direct path, or an unselected connection's open direct path next to a selected direct remote"
    );
    kani::cover!(
        own.is_empty() && !admitted,
        "a connection with no path is refused"
    );
    kani::cover!(
        admitted && !holds_selected_direct(&own),
        "a connection that iroh did not select is admitted through the remote"
    );
    kani::cover!(
        !admitted && holds_direct(&own),
        "a direct path next to a remote on the relay is refused"
    );
    kani::cover!(
        !admitted && !own.is_empty() && !holds_direct(&own),
        "a connection with only the relay path is refused"
    );
    kani::cover!(
        !admitted && holds_direct(&own) && holds_selected(&own) && remote_selected_direct,
        "a connection that selected its relay path is refused next to a selected direct remote"
    );
}
