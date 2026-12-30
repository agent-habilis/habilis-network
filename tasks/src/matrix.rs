//! `cargo task matrix` — every cell of the send ladder matrix, then the D11 gate, one test at a time.
//!
//! The matrix is `crates/habilis-network/tests/send_ladder_matrix.rs`: one test per
//! cell of transport list, blocked rungs and path of the third member. The D11 gate is
//! `crates/habilis-network/tests/d11_gate_loopback.rs`: a node at a ceiling of two direct
//! connections, and a lane pair.
//! `crates/habilis-network/tests/first_broadcast_after_join_loopback.rs` sends a broadcast
//! right after join and watches when the creator gets it.
//! `crates/habilis-network/tests/simultaneous_topic_start.rs` starts members of one topic
//! room at the same moment, many rounds in a row, and checks that they become one mesh.
//! `crates/habilis-network/tests/loopback_room_split.rs` starts a loopback room one member
//! at a time, and with a rung probe that reads "not ours", and checks the same.
//! `crates/habilis-network/tests/periodic_return_loopback.rs` shortens the period of the return to
//! the rendezvous, and checks that a member that let go of it comes back and lets go again.
//! `crates/habilis-network/tests/joiner_out_of_reach_public.rs` starts a joiner whose relay refuses,
//! or says nothing, and checks that it does not claim and that it meshes when the relay is back.
//! `crates/habilis-network/tests/topology_snapshot_loopback.rs` forms a mesh of three members and
//! reads the topology snapshot of one of them.
//! `crates/habilis-network/tests/observer_loopback.rs` checks that an observer changes nothing, is
//! a multihop hop, carries state and broadcasts to a joiner, and holds the rendezvous.
//! `crates/habilis-network/tests/relay_lookup_only_public_link.rs` links a peer of the webrtc lane
//! only, through the beacon lane. Its other test is not `#[ignore]` and runs in the rows too.
//! Every other test of the eleven files is `#[ignore]`, because each stands up several real members
//! and must not run next to another test, so a full run takes a while. The gate runs two
//! cells by name (a row of [`crate::gate::STEPS`]). This task runs them all, and the nightly
//! workflow runs this task.
//!
//! One test thread: the cells share the process-wide block tables, and a cell
//! that takes UDP away from a node must not meet another cell on the same host.
//!
//! `--no-fail-fast`: a red test binary does not skip the binaries after it, so one night shows
//! every failure.

use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::util::output;

/// The test binaries of the run, in order.
const TESTS: [&str; 10] = [
    "send_ladder_matrix",
    "d11_gate_loopback",
    "first_broadcast_after_join_loopback",
    "simultaneous_topic_start",
    "loopback_room_split",
    "periodic_return_loopback",
    "joiner_out_of_reach_public",
    "topology_snapshot_loopback",
    "observer_loopback",
    "relay_lookup_only_public_link",
];

pub(crate) fn run(sh: &Shell, list: bool) -> TaskOutcome {
    output::status(
        "Running",
        if list {
            "listing the tests of the matrix and the D11 gate"
        } else {
            "every cell of the send ladder matrix and the D11 gate, one at a time"
        },
    );
    let tests: Vec<String> = TESTS
        .iter()
        .flat_map(|test| ["--test".to_owned(), (*test).to_owned()])
        .collect();
    let only_list: &[&str] = if list { &["--list"] } else { &[] };
    cmd!(
        sh,
        "cargo test -p habilis-network --features iroh-test-utils --no-fail-fast {tests...} -- --include-ignored --test-threads=1 {only_list...}"
    )
    .quiet()
    .run()?;
    Ok(())
}
