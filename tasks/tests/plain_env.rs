//! The built runner, as `cargo run` starts it.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};
use std::{env, fs, process};

/// A folder that this run made, removed also after a panic.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("a clock after 1970");
        let name = format!("tasks-plain-env-{}-{}", process::id(), now.as_nanos());
        let dir = env::temp_dir().join(name);
        // Not `create_dir_all`: a folder of an old run is an error.
        fs::create_dir(&dir).expect("a new scratch folder");
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        // A failure here must not hide the panic of the test.
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The `cargo` that the runner finds is an `awk` line, so `fmt` prints what its child sees. The
/// `PATH` holds that folder only: if the fake does not start, no real `cargo` formats the tree.
#[test]
fn a_child_of_the_runner_does_not_see_the_variables_of_cargo_run() {
    let _guard = ::habilis_network_test_tracing::init();
    let scratch = Scratch::new();
    let cargo = scratch.0.join("cargo");
    let script = r#"#!/usr/bin/awk -f
BEGIN { print "child <" ENVIRON["CARGO_PKG_NAME"] "> <" ENVIRON["CARGO_MANIFEST_DIR"] ">"; exit }
"#;
    fs::write(&cargo, script).expect("the cargo");
    fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).expect("executable");

    let output = Command::new(env!("CARGO_BIN_EXE_tasks"))
        .arg("fmt")
        .env("PATH", &scratch.0)
        .env("CARGO_PKG_NAME", "tasks")
        .env("CARGO_MANIFEST_DIR", env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("the runner starts");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("child <> <>"),
        "the child saw {stdout:?}, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
}
