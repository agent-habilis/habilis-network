//! A test whose body panics prints its captured lines. The test runs itself again in a child process, because only
//! the output of a failed test shows them.

use std::env;
use std::process::Command;

const CHILD: &str = "CAPTURE_ON_PANIC_CHILD";

#[test]
fn a_body_that_panics_prints_the_captured_lines() {
    if env::var_os(CHILD).is_some() {
        let _log = habilis_network_test_tracing::init_capturing("capture_on_panic=info");
        tracing::info!(target: "capture_on_panic", "the dial that failed");
        panic!("the body fails");
    }
    let exe = env::current_exe().expect("the path of the test binary");
    let mut command = Command::new(exe);
    command
        .args(["--exact", "a_body_that_panics_prints_the_captured_lines"])
        .env(CHILD, "1")
        .env_remove("RUST_LOG");
    let child = command.output().expect("the child test process starts");
    let out = String::from_utf8_lossy(&child.stdout);
    let err = String::from_utf8_lossy(&child.stderr);
    assert!(!child.status.success(), "the child must fail: {out}{err}");
    assert!(
        format!("{out}{err}").contains("the dial that failed"),
        "{out}{err}"
    );
}
