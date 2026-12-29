//! The built runner, as `cargo run` starts it.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::{env, fs, process};

/// The `cargo` that the runner finds is an `awk` line, so `fmt` prints what its child sees.
#[test]
fn a_child_of_the_runner_does_not_see_the_variables_of_cargo_run() {
    let _guard = ::habilis_network_test_tracing::init();
    let dir = env::temp_dir().join(format!("tasks-plain-env-{}", process::id()));
    fs::create_dir_all(&dir).expect("a scratch folder");
    let cargo = dir.join("cargo");
    let script = r#"#!/usr/bin/awk -f
BEGIN { print "child <" ENVIRON["CARGO_PKG_NAME"] ">"; exit }
"#;
    fs::write(&cargo, script).expect("the cargo");
    fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).expect("executable");
    let inherited = env::var_os("PATH").unwrap_or_default();
    let path = env::join_paths(
        [dir.clone()]
            .into_iter()
            .chain(env::split_paths(&inherited)),
    )
    .expect("a PATH");

    let output = Command::new(env!("CARGO_BIN_EXE_tasks"))
        .arg("fmt")
        .env("PATH", path)
        .env("CARGO_PKG_NAME", "tasks")
        .output()
        .expect("the runner starts");
    fs::remove_dir_all(&dir).expect("the scratch folder goes away");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("child <>"),
        "the child saw {stdout:?}, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
}
