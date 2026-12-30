//! The cleanup of the target folders, with a stand-in for cargo and for `du`.

#![cfg(unix)]

use std::fs::{self, File};
use std::os::unix::fs::{PermissionsExt as _, symlink};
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
        at = index(all, "--manifest-path " dir "/new/") ? "new/" : ""
        # As a lockfile that does not fit, or no network: only the list of all packages fails.
        if (at != "" && ENVIRON["FAKE_NEW_UNREADABLE"] != "" && all !~ / --no-deps( |$)/) exit 101
        target = at "target"
        # As a shared `target-dir`, and as a cargo config that only the new checkout reads.
        if (ENVIRON["FAKE_SHARED"] != "") target = "target"
        "/bin/pwd" | getline cwd
        if (ENVIRON["FAKE_NEW_CONFIG"] != "" && cwd ~ /\/new(\/|$)/) target = ENVIRON["FAKE_NEW_CONFIG"] == "deep" ? "new/not/yet/custom" : "new/custom"
        # `FAKE_APART` names a checkout, `source` or `new`, with a `build-dir` of its own.
        here = index(all, "--manifest-path " dir "/new/") ? "new" : "source"
        build = ENVIRON["FAKE_APART"] == here ? "apart" : target
        # As a `target-dir` of the new checkout that is another name of the source's.
        if (ENVIRON["FAKE_ALIAS"] != "" && here == "new") build = target = "alias/target"
        printf "{\"workspace_root\":\"/x\",\"target_directory\":\"%s/%s\",\"build_directory\":\"%s/%s\",\"packages\":[", dir, target, dir, build
        printf "{\"manifest_path\":\"/x/Cargo.toml\",\"dependencies\":[],\"name\":\"app\",\"id\":\"path+%sapp\",\"source\":null},", at
        printf "{\"manifest_path\":\"/x/Cargo.toml\",\"dependencies\":[],\"name\":\"far\",\"id\":\"registry+far\",\"source\":\"registry\"},"
        printf "{\"manifest_path\":\"/x/Cargo.toml\",\"dependencies\":[],\"name\":\"tasks\",\"id\":\"path+tasks\",\"source\":null}]}"
        exit
    }
    print all >> (dir "/calls.log")
    if (ARGV[1] == "tree") {
        print all >> (dir "/tree.log")
        print "app v0.1.0|"
        exit
    }
    if (ARGV[1] == "clean") {
        kept = "clean"
        for (i = 2; i < ARGC; i++) {
            if (ARGV[i] == "--manifest-path") i++
            else kept = kept " " ARGV[i]
        }
        if (ENVIRON["CARGO_TARGET_DIR"] != "") kept = kept " in " ENVIRON["CARGO_TARGET_DIR"]
        if (ENVIRON["CARGO_BUILD_BUILD_DIR"] != "") kept = kept " build " ENVIRON["CARGO_BUILD_BUILD_DIR"]
        gsub(dir "/", "", kept)
        print kept >> (dir "/clean.log")
        exit ENVIRON["FAKE_CLEAN_FAILS"] != ""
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

/// Each checkout shares 1 repository, but for one with the name `stranger`.
const FAKE_GIT: &str = r#"#!/usr/bin/perl
# Not awk: the awk of Linux stops at the -C of git, which it reads as an option of its own.
my $at = (grep { m{^/} } @ARGV)[-1];
printf "%s\n%s\n", $at =~ /stranger$/ ? "/other/.git" : "/here/.git", $at;
"#;

/// The test binary of the fake build. It reports 1 test, because a row that ran none is void.
const FAKE_BINARY: &str = r#"#!/usr/bin/awk -f
BEGIN { print "test result: ok. 1 passed; 0 failed" }
"#;

/// Each folder has `FAKE_KIB` `KiB`, and it fails when that is not a number.
const FAKE_DU: &str = r#"#!/usr/bin/awk -f
BEGIN {
    # An awk reads the -skH of `du` as an option of its own, so the folder is the last argument.
    folder = ARGV[ARGC - 1]
    print folder >> (ENVIRON["FAKE_DIR"] "/du.log")
    if (ENVIRON["FAKE_KIB"] + 0 < 0) exit 1
    size = ENVIRON["FAKE_KIB"]
    # As a folder that has this size without its incremental builds.
    gone = system("/bin/test -d '" folder "/debug/incremental'")
    if (ENVIRON["FAKE_LEAN_KIB"] != "" && gone != 0) size = ENVIRON["FAKE_LEAN_KIB"]
    printf "%s\t%s\n", size, folder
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

/// The `incremental` folders of 2 profiles and of 1 profile of a triple.
const INCREMENTAL: [&str; 3] = [
    "target/debug/incremental",
    "target/release/incremental",
    "target/wasm32-unknown-unknown/debug/incremental",
];

fn with_incremental(name: &str) -> Fake {
    let fake = Fake::new(name);
    for folder in INCREMENTAL {
        fs::create_dir_all(fake.dir.join(folder).join("app-1a"))
            .expect("the new folder is writable");
    }
    fake
}

#[test]
fn a_folder_that_is_small_enough_without_incremental_keeps_its_builds() {
    let fake = with_incremental("lean");
    // A folder of this name that is not the one of a profile.
    let other = fake.dir.join("target/doc/app/incremental");
    fs::create_dir_all(&other).expect("the new folder is writable");
    let mut command = fake.command("test", PAST);
    let output = command.env("FAKE_LEAN_KIB", "26214400").output();
    let printed = String::from_utf8_lossy(&output.expect("the runner starts").stdout).into_owned();
    assert_eq!(fake.cleaned(), "", "{printed}");
    for folder in INCREMENTAL {
        assert!(!fake.dir.join(folder).exists(), "{folder}: {printed}");
    }
    assert!(other.is_dir(), "{printed}");
    assert!(
        printed.contains("40.0 GiB before, 25.0 GiB after"),
        "{printed}"
    );
}

#[test]
fn a_folder_that_stays_past_the_limit_without_incremental_loses_the_crates_too() {
    let fake = with_incremental("not-lean");
    fake.run("test", PAST);
    assert!(fake.cleaned().contains("-p path+app"), "the second step");
    for folder in INCREMENTAL {
        assert!(!fake.dir.join(folder).exists(), "{folder}");
    }
}

#[test]
fn a_folder_with_too_little_room_without_incremental_loses_the_crates_too() {
    let fake = with_incremental("little-room");
    let mut command = fake.command("test", PAST);
    // 25 GiB and 1 KiB.
    let output = command.env("FAKE_LEAN_KIB", "26214401").output();
    assert!(output.expect("the runner starts").status.success());
    assert!(fake.cleaned().contains("-p path+app"), "the second step");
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

fn warm_fake(name: &str) -> (Fake, PathBuf) {
    let fake = Fake::new(name);
    symlink("/bin/cp", fake.dir.join("cp")).expect("the folder is writable");
    let git = fake.dir.join("git");
    fs::write(&git, FAKE_GIT).expect("the folder is writable");
    fs::set_permissions(&git, fs::Permissions::from_mode(0o755))
        .expect("this process owns the file");
    for record in ["tasks.cleaned", "tasks.checked"] {
        fs::write(fake.dir.join("target").join(record), "1").expect("the folder is writable");
    }
    for folder in [
        "target/debug",
        "target/kani",
        "target/wasm32-unknown-unknown/debug",
        "target/wasm32-unknown-unknown/kani",
    ] {
        let build = fake.dir.join(folder).join("build");
        fs::create_dir_all(&build).expect("the folder is writable");
        fs::write(build.join("built"), "").expect("the folder is writable");
    }
    for file in [
        "target/debug/habilis-network",
        "target/release/libapp.rlib",
        "target/wasm32-unknown-unknown/release/app.wasm",
    ] {
        fs::create_dir_all(fake.dir.join(file).parent().expect("a folder"))
            .expect("the folder is writable");
        fs::write(fake.dir.join(file), "").expect("the folder is writable");
    }
    let new = fake.dir.join("new");
    fs::create_dir(&new).expect("the folder is writable");
    fs::write(new.join("rust-toolchain.toml"), TOOLCHAIN).expect("the folder is writable");
    (fake, new)
}

/// The toolchain file of this checkout, which the runner reads as the source's.
const TOOLCHAIN: &str = include_str!("../../rust-toolchain.toml");

#[test]
fn warm_refuses_a_checkout_of_another_toolchain() {
    let (fake, new) = warm_fake("warm-toolchain");
    fs::write(
        new.join("rust-toolchain.toml"),
        "[toolchain]\nchannel = \"beta\"\n",
    )
    .expect("the folder is writable");
    let output = fake.command("warm", PAST).arg(&new).output();
    let output = output.expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("another toolchain"),
        "{printed}"
    );
    assert!(!new.join("target").exists(), "{printed}");
}

#[test]
fn warm_gives_a_checkout_the_build_without_the_crates_of_this_repository() {
    let (fake, new) = warm_fake("warm");
    let output = fake
        .command("warm", PAST)
        .arg(&new)
        .output()
        .expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{printed}");
    assert!(new.join("target/debug/build/built").is_file());
    assert!(
        new.join("target/wasm32-unknown-unknown/debug/build/built")
            .is_file()
    );
    for folder in ["target/kani", "target/wasm32-unknown-unknown/kani"] {
        assert!(
            !new.join(folder).exists(),
            "{folder}: `cargo clean` does not reach it"
        );
    }
    assert!(!new.join("target.tmp").exists());
    for file in [
        "target/debug/habilis-network",
        "target/release/libapp.rlib",
        "target/wasm32-unknown-unknown/release/app.wasm",
    ] {
        assert!(!new.join(file).exists(), "{file} is a build of the source");
    }
    for record in ["tasks.lock", "tasks.cleaned", "tasks.checked"] {
        assert!(
            !new.join("target").join(record).exists(),
            "{record} is of the source"
        );
    }
    let log = fake.cleaned();
    let wasm = "--target wasm32-unknown-unknown -p path+app -p path+tasks";
    for expected in [
        "--profile dev -p path+app -p path+tasks in new/target.tmp",
        "--profile release -p path+app -p path+tasks in new/target.tmp",
        &format!("--profile dev {wasm} in new/target.tmp"),
        &format!("--profile release {wasm} in new/target.tmp"),
        // A crate that only the new checkout still has.
        "--profile dev -p path+new/app -p path+tasks in new/target.tmp",
        "--profile release --target wasm32-unknown-unknown -p path+new/app -p path+tasks in new/target.tmp",
    ] {
        assert!(log.contains(expected), "{expected}: {log}");
    }
}

#[test]
fn warm_refuses_a_checkout_that_has_a_target_folder() {
    let (fake, new) = warm_fake("warm-refused");
    fs::create_dir(new.join("target")).expect("the folder is writable");
    let output = fake
        .command("warm", PAST)
        .arg(&new)
        .output()
        .expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("already has"),
        "{printed}"
    );
    assert!(!new.join("target/debug").exists());
}

#[test]
fn warm_that_stops_leaves_no_target_folder() {
    let (fake, new) = warm_fake("warm-stopped");
    let mut command = fake.command("warm", PAST);
    let output = command.arg(&new).env("FAKE_CLEAN_FAILS", "1").output();
    assert!(!output.expect("the runner starts").status.success());
    assert!(
        !new.join("target").exists(),
        "the crates are still in the copy"
    );
}

#[test]
fn warm_waits_while_a_task_uses_the_folder_that_it_copies() {
    let (fake, new) = warm_fake("warm-waits");
    let lock = fake.lock();
    lock.lock_shared().expect("no one else has the file");
    let printed = File::create(fake.dir.join("stdout.log")).expect("the folder is writable");
    let mut command = fake.command("warm", PAST);
    command.arg(&new).stderr(Stdio::null()).stdout(printed);
    let mut runner = command.spawn().expect("the runner starts");
    let deadline = Instant::now() + Duration::from_secs(20);
    let said = || {
        fs::read_to_string(fake.dir.join("stdout.log")).is_ok_and(|text| text.contains("Waiting"))
    };
    while !said() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(said() && !new.join("target").exists());
    lock.unlock().expect("this test holds the lock");
    assert!(runner.wait().expect("the runner is a child").success());
    assert!(new.join("target/debug/build/built").is_file());
}

#[test]
fn warm_refuses_a_folder_that_is_no_checkout_of_this_repository() {
    let (fake, _) = warm_fake("warm-stranger");
    let stranger = fake.dir.join("stranger");
    fs::create_dir(&stranger).expect("the folder is writable");
    let output = fake
        .command("warm", PAST)
        .arg(&stranger)
        .output()
        .expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("no checkout of this repository"),
        "{printed}"
    );
    assert!(!stranger.join("target").exists());
}

#[test]
fn warm_names_the_folder_of_a_run_that_stopped_and_keeps_it() {
    let (fake, new) = warm_fake("warm-half");
    fs::create_dir(new.join("target.tmp")).expect("the folder is writable");
    let output = fake
        .command("warm", PAST)
        .arg(&new)
        .output()
        .expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("new/target.tmp"),
        "{printed}"
    );
    assert!(new.join("target.tmp").is_dir(), "a person deletes it");
    assert!(!new.join("target").exists());
}

#[test]
fn warm_says_that_this_checkout_is_the_source() {
    let (fake, _) = warm_fake("warm-self");
    let source = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    let output = fake
        .command("warm", PAST)
        .arg(source)
        .output()
        .expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("is the source"),
        "{printed}"
    );
    assert!(!printed.contains("delete"), "{printed}");
}

#[test]
fn warm_reads_the_crates_of_both_checkouts_before_it_copies() {
    let (fake, new) = warm_fake("warm-unreadable");
    let mut command = fake.command("warm", PAST);
    command.arg(&new).env("FAKE_NEW_UNREADABLE", "1");
    let output = command.output().expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{printed}");
    assert!(
        printed.contains("cannot read the crates of") && printed.contains("warm-unreadable/new"),
        "{printed}"
    );
    assert!(!new.join("target.tmp").exists(), "nothing was copied");
}

#[test]
fn warm_refuses_a_target_folder_with_a_link_to_a_folder() {
    for (name, link) in [
        ("warm-link", "target"),
        ("warm-link-profile", "target/debug"),
    ] {
        let (fake, new) = warm_fake(name);
        let elsewhere = fake.dir.join("elsewhere");
        fs::rename(fake.dir.join(link), &elsewhere).expect("the folder is writable");
        symlink(&elsewhere, fake.dir.join(link)).expect("the folder is writable");
        let program = fake.dir.join("target/debug/habilis-network");
        let output = fake.command("warm", PAST).arg(&new).output();
        let output = output.expect("the runner starts");
        let printed = String::from_utf8_lossy(&output.stdout);
        assert!(
            program.is_file(),
            "{link}: warm removed a build of the source"
        );
        assert!(
            !output.status.success() && printed.contains("is a link"),
            "{link}: {printed}"
        );
        assert!(!new.join("target").exists(), "{link}");
    }
}

#[test]
fn warm_puts_the_copy_where_cargo_builds_in_the_new_checkout() {
    let (fake, new) = warm_fake("warm-config");
    let mut command = fake.command("warm", PAST);
    let output = command.arg(&new).env("FAKE_NEW_CONFIG", "1").output();
    let output = output.expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{printed}");
    assert!(new.join("custom/debug/build/built").is_file(), "{printed}");
    assert!(!new.join("target").exists());
}

#[test]
fn warm_says_that_the_2_checkouts_share_the_target_folder() {
    let (fake, new) = warm_fake("warm-shared");
    let mut command = fake.command("warm", PAST);
    let output = command.arg(&new).env("FAKE_SHARED", "1").output();
    let output = output.expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("share the target folder"),
        "{printed}"
    );
    assert!(
        printed.contains("nothing to warm") && !printed.contains("delete"),
        "{printed}"
    );
}

#[test]
fn warm_makes_the_parent_of_a_target_folder_that_has_none() {
    let (fake, new) = warm_fake("warm-no-parent");
    let mut command = fake.command("warm", PAST);
    let output = command.arg(&new).env("FAKE_NEW_CONFIG", "deep").output();
    let output = output.expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{printed}");
    assert!(
        new.join("not/yet/custom/debug/build/built").is_file(),
        "{printed}"
    );
}

#[test]
fn warm_refuses_a_build_folder_apart_from_the_target_folder() {
    for apart in ["source", "new"] {
        let (fake, new) = warm_fake(&format!("warm-apart-{apart}"));
        let mut command = fake.command("warm", PAST);
        let output = command.arg(&new).env("FAKE_APART", apart).output();
        let output = output.expect("the runner starts");
        let printed = String::from_utf8_lossy(&output.stdout);
        assert!(
            !output.status.success() && printed.contains("build-dir"),
            "{apart}: {printed}"
        );
        assert_eq!(fake.cleaned(), "", "{apart}: nothing to clean");
        assert!(!new.join("target").exists(), "{apart}");
    }
}

#[test]
fn warm_cleans_no_build_folder_but_the_copy() {
    let (fake, new) = warm_fake("warm-build-env");
    let mut command = fake.command("warm", PAST);
    let output = command.arg(&new).output().expect("the runner starts");
    assert!(output.status.success());
    let log = fake.cleaned();
    for line in log.lines() {
        let copy = line
            .split(" in ")
            .nth(1)
            .and_then(|rest| rest.split(' ').next());
        let build = line.split(" build ").nth(1);
        assert!(copy.is_some() && build == copy, "{line}");
    }
}

#[test]
fn warm_knows_2_names_of_1_target_folder() {
    let (fake, new) = warm_fake("warm-alias");
    symlink(&fake.dir, fake.dir.join("alias")).expect("the folder is writable");
    let mut command = fake.command("warm", PAST);
    let output = command.arg(&new).env("FAKE_ALIAS", "1").output();
    let output = output.expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("nothing to warm"),
        "{printed}"
    );
}

#[test]
fn warm_refuses_a_link_in_the_folder_of_a_triple() {
    let (fake, new) = warm_fake("warm-link-triple");
    let build = fake.dir.join("target/wasm32-unknown-unknown/release/build");
    fs::create_dir_all(&build).expect("the folder is writable");
    let elsewhere = fake.dir.join("elsewhere");
    fs::create_dir(&elsewhere).expect("the folder is writable");
    symlink(&elsewhere, build.join("ring")).expect("the folder is writable");
    let output = fake.command("warm", PAST).arg(&new).output();
    let output = output.expect("the runner starts");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        !output.status.success() && printed.contains("is a link"),
        "{printed}"
    );
}

#[test]
fn warm_copies_no_incremental_folder() {
    let (fake, new) = warm_fake("warm-incremental");
    // `cargo clean -p` leaves the one of a build script.
    let folders = [
        "target/debug/incremental",
        "target/release/incremental",
        "target/wasm32-unknown-unknown/release/incremental",
    ];
    for folder in folders {
        fs::create_dir_all(fake.dir.join(folder).join("build_script_build-1a"))
            .expect("the folder is writable");
    }
    let output = fake.command("warm", PAST).arg(&new).output();
    assert!(output.expect("the runner starts").status.success());
    for folder in folders {
        assert!(
            fake.dir.join(folder).is_dir(),
            "{folder} of the source stays"
        );
        assert!(!new.join(folder).exists(), "{folder}");
    }
}

/// `cargo tree` needs the sources of each dependency, which rustfmt does not.
#[test]
fn a_named_fmt_reads_no_features_and_a_named_lint_does() {
    let fake = Fake::new("fmt-features");
    let asked = |task: &str| {
        let output = fake
            .command(task, "0")
            .args(["-p", "app"])
            .output()
            .expect("cargo builds the runner before this test");
        assert!(output.status.success(), "{task} -p fails: {output:?}");
        calls(&fake, "tree.log")
    };
    assert_eq!(asked("fmt"), 0, "fmt needs the names only");
    assert!(asked("lint") > 0, "lint passes the features of the crate");
}

/// The workspace check that `cargo task ci` leaves to its first clippy row.
const ALL_TARGETS_CHECK: &str = "check --workspace --all-targets";

#[test]
fn check_runs_the_all_targets_row_and_ci_leaves_it_to_clippy() {
    let fake = Fake::new("ci-check");
    let ran = |task: &str| {
        let log = fake.dir.join("calls.log");
        drop(fs::remove_file(&log));
        fake.command(task, "0")
            .output()
            .expect("cargo builds the runner before this test");
        fs::read_to_string(&log).expect("the runner starts cargo")
    };
    let check = ran("check");
    assert!(
        check.lines().any(|call| call == ALL_TARGETS_CHECK),
        "check does not run it: {check}"
    );
    let ci = ran("ci");
    assert!(
        ci.lines()
            .any(|call| call == "check --workspace --all-features"),
        "ci never reached its checks: {ci}"
    );
    assert!(
        !ci.lines().any(|call| call == ALL_TARGETS_CHECK),
        "ci runs it: {ci}"
    );
}
