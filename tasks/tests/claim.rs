//! The cleanup of the target folders, with a stand-in for cargo and for `du`.

#![cfg(unix)]

use std::fs::{self, File};
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::path::PathBuf;
use std::process::{self, Command, ExitStatus, Output, Stdio};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};
use std::{env, io, thread};

/// `metadata` names 1 crate by path and the task runner, and the folder `target` of the stand-in. `clean` notes its arguments. With
/// `FAKE_STAY`, any other subcommand says that it started and stays.
const FAKE_CARGO: &str = r#"#!/usr/bin/awk -f
BEGIN {
    dir = ENVIRON["FAKE_DIR"]
    all = ""
    for (i = 1; i < ARGC; i++) all = all (i > 1 ? " " : "") ARGV[i]
    if (ARGV[1] == "metadata") {
        if (all !~ / --(locked|no-deps)( |$)/) print all >> (dir "/unlocked.log")
        if (all ~ / --manifest-path /) print all >> (dir "/metadata.log")
        printf "{\"target_directory\":\"%s/target\",\"packages\":[", dir
        printf "{\"name\":\"app\",\"id\":\"path+app\",\"source\":null},"
        printf "{\"name\":\"far\",\"id\":\"registry+far\",\"source\":\"registry\"},"
        printf "{\"name\":\"tasks\",\"id\":\"path+tasks\",\"source\":null}]}"
        exit
    }
    if (ARGV[1] == "clean") {
        kept = "clean"
        for (i = 2; i < ARGC; i++) {
            if (ARGV[i] == "--manifest-path") i++
            else kept = kept " " ARGV[i]
        }
        gsub(dir "/", "", kept)
        print kept >> (dir "/clean.log")
        exit
    }
    if (all ~ / --no-run( |$)/) {
        printf "{\"reason\":\"compiler-artifact\",\"profile\":{\"test\":true},"
        printf "\"executable\":\"%s/binary\",\"manifest_path\":\"%s/Cargo.toml\"}\n", dir, dir
    }
    if (ENVIRON["FAKE_STAY"] != "") {
        system("/usr/bin/touch " dir "/started; exec /bin/sleep 60")
    }
    exit
}
"#;

/// The test binary of the fake build. It reports 1 test, because a row that ran none is void.
const FAKE_BINARY: &str = r#"#!/usr/bin/awk -f
BEGIN { print "test result: ok. 1 passed; 0 failed" }
"#;

/// Each folder has `FAKE_KIB` `KiB`, and it fails when that is not a number.
const FAKE_DU: &str = r#"#!/usr/bin/awk -f
BEGIN {
    print ARGV[2] >> (ENVIRON["FAKE_DIR"] "/du.log")
    if (ENVIRON["FAKE_KIB"] + 0 < 0) exit 1
    printf "%s\t%s\n", ENVIRON["FAKE_KIB"], ARGV[2]
    exit
}
"#;

/// 40 `GiB`, past the limit.
const PAST: &str = "41943040";

/// A fork that runs while a script is open for writing makes the start of the script fail.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// A new folder with the stand-ins and the target folder, removed on drop.
struct Fake {
    dir: PathBuf,
    _turn: MutexGuard<'static, ()>,
}

impl Fake {
    fn new(name: &str) -> Self {
        let turn = ONE_AT_A_TIME
            .lock()
            .expect("a red test that had the turn makes the others red");
        let dir = env::temp_dir().join(format!("tasks-claim-{}-{name}", process::id()));
        fs::create_dir(&dir).expect("an old folder could hold another stand-in");
        let programs = [
            ("cargo", FAKE_CARGO),
            ("du", FAKE_DU),
            ("binary", FAKE_BINARY),
        ];
        for (program_name, script) in programs {
            let program = dir.join(program_name);
            fs::write(&program, script).expect("the new folder is writable");
            fs::set_permissions(&program, fs::Permissions::from_mode(0o755))
                .expect("this process owns the file");
        }
        fs::create_dir(dir.join("target")).expect("the new folder is writable");
        Self { dir, _turn: turn }
    }

    fn command(&self, task: &str, kib: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tasks"));
        command
            .arg(task)
            .env("PATH", &self.dir)
            .env("FAKE_DIR", &self.dir)
            .env("FAKE_KIB", kib);
        command
    }

    /// A start that comes long enough after the last one to measure the folders.
    fn run(&self, task: &str, kib: &str) -> Output {
        drop(fs::remove_file(self.dir.join("target/tasks.checked")));
        self.command(task, kib)
            .output()
            .expect("cargo builds the runner before this test")
    }

    /// What the runner asked cargo to clean since the last call.
    fn cleaned(&self) -> String {
        let log = self.dir.join("clean.log");
        let text = fs::read_to_string(&log).unwrap_or_default();
        drop(fs::remove_file(log));
        text
    }

    /// Whether `task` says that it waits, while the test holds the lock as a cleanup does.
    fn waits(&self, task: &str) -> bool {
        let printed = self.dir.join("stdout.log");
        let mut command = self.command(task, PAST);
        command.process_group(0).stderr(Stdio::null());
        command.stdout(File::create(&printed).expect("the folder is writable"));
        let mut runner = command
            .spawn()
            .expect("cargo builds the runner before this test");
        let said = || {
            fs::read_to_string(&printed)
                .expect("this test made the file")
                .contains("Waiting")
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        while !said() && runner.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        let waits = said();
        // The group, so that no child of the runner stays.
        let group = format!("-{}", runner.id());
        drop(kill(&group));
        runner.wait().expect("the runner is a child");
        waits
    }

    fn lock(&self) -> File {
        File::create(self.dir.join("target/tasks.lock")).expect("the folder is writable")
    }
}

/// Ends a process group. The `kill` of Linux reads a negative id as an option if no `--` stands
/// before it.
fn kill(group: &str) -> io::Result<ExitStatus> {
    Command::new("/bin/kill")
        .args(["-KILL", "--", group])
        .status()
}

impl Drop for Fake {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.dir));
    }
}

#[test]
fn a_folder_past_the_limit_loses_the_crates_of_this_repository_but_not_the_runner() {
    let fake = Fake::new("past");
    let output = fake.run("test", PAST);
    assert!(
        output.status.success(),
        "the task goes on after the cleanup"
    );
    let clean = "clean --quiet --profile";
    assert_eq!(
        fake.cleaned(),
        format!("{clean} dev -p path+app\n{clean} release -p path+app\n"),
        "the dependencies stay, and the runner does not remove itself"
    );
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        printed.contains("40.0 GiB before, 40.0 GiB after"),
        "{printed}"
    );
}

#[test]
fn the_wasm_builds_lose_the_crates_too() {
    let fake = Fake::new("wasm");
    fs::create_dir(fake.dir.join("target/wasm32-unknown-unknown"))
        .expect("the new folder is writable");
    fake.run("test", PAST);
    let log = fake.cleaned();
    let wasm = "--profile dev --target wasm32-unknown-unknown -p path+app";
    assert!(log.contains(wasm), "{log}");
}

#[test]
fn a_folder_at_the_limit_is_left_alone() {
    let fake = Fake::new("at-limit");
    assert!(fake.run("test", "36700160").status.success());
    assert_eq!(fake.cleaned(), "", "35 GiB is not past 35 GiB");
}

#[test]
fn a_folder_that_stays_large_is_cleaned_again_only_after_it_grew() {
    let fake = Fake::new("grew");
    fake.run("test", PAST);
    assert_ne!(fake.cleaned(), "", "a folder past its limit stayed");
    fake.run("test", PAST);
    assert_eq!(fake.cleaned(), "", "the same size gives the same result");
    // 45 GiB and 1 KiB.
    fake.run("test", "47185921");
    assert_ne!(fake.cleaned(), "", "it grew by more than 5 GiB");
}

#[test]
fn a_folder_that_a_person_made_smaller_moves_the_next_cleanup_down() {
    let fake = Fake::new("smaller");
    let cleaned: Vec<bool> = [45_u64, 38, 44]
        .iter()
        .map(|gib| {
            fake.run("test", &(gib << 20).to_string());
            !fake.cleaned().is_empty()
        })
        .collect();
    assert_eq!(
        cleaned,
        [true, false, true],
        "after 38 GiB, 44 GiB is 6 GiB of growth"
    );
}

#[test]
fn a_cleanup_that_left_less_than_the_limit_does_not_move_it() {
    let fake = Fake::new("left-small");
    let record = fake.dir.join("target/tasks.cleaned");
    fs::write(record, (31_u64 << 20).to_string()).expect("the new folder is writable");
    fake.run("test", &(36_u64 << 20).to_string());
    assert!(
        fake.cleaned().contains("-p path+app"),
        "36 GiB is past the limit of 35 GiB"
    );
}

#[test]
fn a_folder_past_twice_its_limit_is_named_at_each_check() {
    let fake = Fake::new("twice");
    for start in ["with a cleanup", "without one"] {
        let output = fake.run("test", &(75_u64 << 20).to_string());
        let printed = String::from_utf8_lossy(&output.stdout);
        let named = printed
            .lines()
            .filter(|line| line.contains("75.0 GiB; `cargo task clean`"))
            .count();
        assert!(output.status.success(), "the size stops no task {start}");
        assert_eq!(named, 1, "1 line for the folder {start}: {printed}");
    }
}

#[test]
fn a_folder_that_another_task_uses_is_left_alone() {
    let fake = Fake::new("in-use");
    let lock = fake.lock();
    lock.lock_shared().expect("no other process has this file");
    fake.run("test", PAST);
    assert_eq!(
        fake.cleaned(),
        "",
        "a cleanup under a test run removes its programs"
    );
    drop(lock);
    fake.run("test", PAST);
    assert_ne!(fake.cleaned(), "", "a folder past its limit stayed");
}

#[test]
fn a_cleanup_that_fails_warns_and_the_task_goes_on() {
    let fake = Fake::new("no-size");
    let output = fake.run("test", "-1");
    let errors = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "a cleanup is no check: {errors}");
    assert!(
        errors.contains("the cleanup of the target folder"),
        "{errors}"
    );
    assert_eq!(fake.cleaned(), "", "an unknown size removes nothing");
}

#[test]
fn a_task_that_starts_programs_holds_the_folder_and_cleans_nothing() {
    let fake = Fake::new("holds");
    let mut run = fake.command("lint", PAST);
    run.env("FAKE_STAY", "1").process_group(0);
    run.stdout(Stdio::null()).stderr(Stdio::null());
    let mut runner = run
        .spawn()
        .expect("cargo builds the runner before this test");
    let deadline = Instant::now() + Duration::from_secs(20);
    while !fake.dir.join("started").exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    let held = fake.lock().try_lock().is_err();
    // The group, so that no child of the runner stays.
    let group = format!("-{}", runner.id());
    let killed = kill(&group);
    runner.wait().expect("the runner is a child");
    assert!(
        killed.is_ok_and(|status| status.success()),
        "the group ends"
    );
    assert!(held, "a later task could remove a program under this one");
    assert_eq!(fake.cleaned(), "", "`lint` removes nothing");
}

#[test]
fn each_task_that_starts_cargo_waits_for_a_cleanup_and_says_so() {
    let fake = Fake::new("waits");
    let lock = fake.lock();
    lock.lock().expect("no other process has this file");
    let silent: Vec<&str> = [
        "test",
        "ci",
        "lint",
        "check",
        "doc",
        "wasm",
        "kani",
        "mutants",
        "ffi",
        "build-wasm",
        "e2e",
        "benchmark",
        "matrix",
    ]
    .into_iter()
    .filter(|task| !fake.waits(task))
    .collect();
    assert!(
        silent.is_empty(),
        "a cleanup can remove the files of these tasks: {silent:?}"
    );
    let waiting: Vec<&str> = ["fmt", "clean"]
        .into_iter()
        .filter(|task| fake.waits(task))
        .collect();
    assert!(waiting.is_empty(), "these start no build: {waiting:?}");
}

#[test]
fn cargo_metadata_cannot_write_a_lock_file() {
    let fake = Fake::new("locked");
    fake.run("test", PAST);
    assert_ne!(fake.cleaned(), "", "both calls of metadata ran");
    let unlocked = fs::read_to_string(fake.dir.join("unlocked.log")).unwrap_or_default();
    assert_eq!(unlocked, "", "a call without --locked can write Cargo.lock");
}

#[test]
fn a_folder_that_another_task_uses_is_still_named_when_it_is_too_large() {
    let fake = Fake::new("in-use-large");
    let lock = fake.lock();
    lock.lock_shared().expect("no other process has this file");
    let output = fake.run("test", &(75_u64 << 20).to_string());
    let printed = String::from_utf8_lossy(&output.stdout);
    let named = printed
        .lines()
        .filter(|line| line.contains("75.0 GiB; `cargo task clean`"))
        .count();
    assert_eq!(
        named, 1,
        "`cargo task e2e` can hold the lock for hours: {printed}"
    );
    assert_eq!(fake.cleaned(), "", "a folder in use keeps its files");
}

/// The lines that the stand-ins wrote to `log` since the last call.
fn calls(fake: &Fake, log: &str) -> usize {
    let path = fake.dir.join(log);
    let count = fs::read_to_string(&path)
        .unwrap_or_default()
        .lines()
        .count();
    drop(fs::remove_file(path));
    count
}

/// A start with no change to the record of the last check.
fn next_start(fake: &Fake) -> (usize, usize) {
    let output = fake.command("test", "1").output();
    assert!(
        output.is_ok_and(|output| output.status.success()),
        "the task runs"
    );
    (calls(fake, "du.log"), calls(fake, "metadata.log"))
}

#[test]
fn a_start_soon_after_a_check_measures_no_folder() {
    let fake = Fake::new("young");
    assert_eq!(next_start(&fake).0, 1, "no record yet: 1 du");
    assert_eq!(
        next_start(&fake),
        (0, 1),
        "no du, and only the metadata call that names the folder of the lock"
    );
}

#[test]
fn an_old_check_or_one_from_the_future_is_done_again() {
    let fake = Fake::new("old");
    next_start(&fake);
    let now = SystemTime::now();
    for (when, at) in [
        ("31 minutes ago", now - Duration::from_mins(31)),
        ("in 1 hour", now + Duration::from_hours(1)),
    ] {
        File::options()
            .write(true)
            .open(fake.dir.join("target/tasks.checked"))
            .and_then(|record| record.set_modified(at))
            .expect("the last start left the record");
        assert_eq!(next_start(&fake).0, 1, "checked {when}");
        assert_eq!(next_start(&fake).0, 0, "that check counts from now");
    }
}

#[test]
fn a_record_that_cannot_be_written_warns_and_the_cleanup_still_runs() {
    let fake = Fake::new("no-record");
    // A folder with that name, and its change time is new, as after a full disk.
    fs::create_dir(fake.dir.join("target/tasks.checked")).expect("the new folder is writable");
    let output = fake
        .command("test", PAST)
        .output()
        .expect("cargo builds the runner before this test");
    let errors = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "a cleanup is no check: {errors}");
    assert!(
        errors.contains("the cleanup of the target folder"),
        "{errors}"
    );
    assert_ne!(
        fake.cleaned(),
        "",
        "a full disk is when the cleanup is needed most"
    );
}

#[test]
fn a_held_lock_moves_the_next_check_to_5_minutes_later() {
    let fake = Fake::new("held");
    let lock = fake.lock();
    lock.lock_shared().expect("no other process has this file");
    next_start(&fake);
    drop(lock);
    let pass = |minutes: u64| {
        let record = File::options()
            .write(true)
            .open(fake.dir.join("target/tasks.checked"))
            .expect("the last start left the record");
        let at = record.metadata().and_then(|data| data.modified());
        let earlier = at.expect("a file has a change time") - Duration::from_mins(minutes);
        record.set_modified(earlier).expect("the file is open");
    };
    pass(4);
    assert_eq!(next_start(&fake).0, 0, "4 minutes is too soon");
    pass(2);
    assert_eq!(
        next_start(&fake).0,
        1,
        "no cleanup ran, so 6 minutes is enough"
    );
}
