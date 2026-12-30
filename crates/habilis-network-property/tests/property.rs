//! The contract of the property runner.

use std::cell::{Cell, RefCell};
use std::panic::panic_any;
use std::process::Command;
use std::{env, thread};

use arbitrary::Error;
use habilis_network_property::Property;

const FAILING_CHILD: &str = "PROPERTY_TEST_FAILING_CHILD";

fn values(property: &Property) -> Vec<u64> {
    let seen = RefCell::new(Vec::new());
    property.check(|input| {
        seen.borrow_mut().push(input.arbitrary()?);
        Ok(())
    });
    seen.into_inner()
}

/// Whether `test` runs here. With a variable of the runner set, it runs in a child process without it, because
/// the variable wins over the builder that the test checks.
fn runs_here(test: &str) -> bool {
    let set = env::var_os("PROPERTY_SEED").is_some() || env::var_os("PROPERTY_REPLAY").is_some();
    if set {
        let (passed, printed) = child(test, &[]);
        assert!(passed, "{printed}");
        // A name that no test has runs 0 tests, and that run passes.
        assert!(printed.contains("1 passed"), "{printed}");
    }
    !set
}

/// The panic text of `run`, which must panic.
fn failure(run: impl FnOnce() + Send + 'static) -> String {
    let payload = thread::spawn(run).join().expect_err("the run fails");
    let formatted: Option<&String> = payload.downcast_ref();
    let literal: Option<&&str> = payload.downcast_ref();
    let text = formatted.map(String::as_str).or(literal.copied());
    text.expect("a panic carries text").to_owned()
}

#[test]
fn a_run_has_256_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    let tally = Property::new(16).check(|input| {
        let _: u8 = input.arbitrary()?;
        Ok(())
    });
    assert_eq!(tally.ran(), 256, "each case runs");
    assert_eq!(tally.skipped(), 0, "no case is skipped");
}

#[test]
fn one_base_seed_gives_the_same_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    let property = Property::new(16).base_seed(7);
    assert_eq!(values(&property), values(&property), "1 base seed");
}

#[test]
fn another_base_seed_gives_other_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    if !runs_here("another_base_seed_gives_other_cases") {
        return;
    }
    assert_ne!(
        values(&Property::new(16).base_seed(1)),
        values(&Property::new(16).base_seed(2)),
        "2 base seeds"
    );
}

#[test]
fn seed_0_gives_different_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    if !runs_here("seed_0_gives_different_cases") {
        return;
    }
    let mut seen = values(&Property::new(16).base_seed(0));
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), 256, "each case has its own value");
}

#[test]
fn a_buffer_of_0_bytes_fails() {
    let _guard = ::habilis_network_test_tracing::init();
    let text = failure(|| {
        Property::new(0).check(|_| Ok(()));
    });
    assert!(text.contains("ran out of bytes"), "{text}");
}

#[test]
fn a_buffer_that_is_too_small_fails() {
    let _guard = ::habilis_network_test_tracing::init();
    let text = failure(|| {
        Property::new(4).check(|input| {
            let _: u64 = input.arbitrary()?;
            Ok(())
        });
    });
    assert!(text.contains("ran out of bytes"), "{text}");
}

#[test]
fn too_many_skipped_cases_fail() {
    let _guard = ::habilis_network_test_tracing::init();
    let text = failure(|| {
        Property::new(16).check(|_| Err(Error::IncorrectFormat));
    });
    assert!(text.contains("skipped"), "{text}");
}

#[test]
fn skipped_and_exhausted_cases_share_one_limit() {
    let _guard = ::habilis_network_test_tracing::init();
    let text = failure(|| {
        let mut case = 0_u32;
        Property::new(16).check(|input| {
            case += 1;
            if case <= 25 {
                return Err(Error::IncorrectFormat);
            }
            if case == 26 {
                let _: [u8; 16] = input.arbitrary()?;
            }
            Ok(())
        });
    });
    assert!(
        text.contains("25 of 256 cases were skipped and 1 ran out of bytes"),
        "{text}"
    );
}

#[test]
fn a_few_skipped_cases_pass() {
    let _guard = ::habilis_network_test_tracing::init();
    let case = Cell::new(0_u32);
    let tally = Property::new(16).check(|_| {
        case.set(case.get() + 1);
        if case.get() <= 25 {
            return Err(Error::IncorrectFormat);
        }
        Ok(())
    });
    assert_eq!(tally.skipped(), 25, "the limit");
}

fn fail_above_199(property: Property) {
    property.check(|input| {
        let value: u8 = input.arbitrary()?;
        assert!(value < 200, "value {value}");
        Ok(())
    });
}

/// The child half of the test below. Without the variable it does nothing.
#[test]
fn fail_in_a_child_process() {
    let _guard = ::habilis_network_test_tracing::init();
    if env::var_os(FAILING_CHILD).is_some() {
        fail_above_199(Property::new(16).base_seed(3));
    }
}

#[test]
fn the_failure_of_a_property_names_a_seed_that_replays_it() {
    let _guard = ::habilis_network_test_tracing::init();
    if !runs_here("the_failure_of_a_property_names_a_seed_that_replays_it") {
        return;
    }
    let (passed, printed) = child("fail_in_a_child_process", &[(FAILING_CHILD, "1")]);
    assert!(!passed, "the child fails: {printed}");
    let mut words = printed.split("PROPERTY_REPLAY=0x");
    let after = words.nth(1).expect("the failure names the seed");
    let hex = after.split_whitespace().next().expect("a seed follows");
    let seed = u64::from_str_radix(hex, 16).expect("the seed is hex");
    let again = failure(move || fail_above_199(Property::new(16).replay(seed)));
    assert!(printed.contains(&again), "{again} is not in {printed}");
}

#[test]
fn a_replay_of_a_case_that_passes_fails() {
    let _guard = ::habilis_network_test_tracing::init();
    if !runs_here("a_replay_of_a_case_that_passes_fails") {
        return;
    }
    let text = failure(|| {
        Property::new(16).replay(1).check(|_| Ok(()));
    });
    assert!(text.contains("passed, unset PROPERTY_REPLAY"), "{text}");
}

#[test]
fn a_replay_of_a_case_that_is_skipped_fails() {
    let _guard = ::habilis_network_test_tracing::init();
    if !runs_here("a_replay_of_a_case_that_is_skipped_fails") {
        return;
    }
    let text = failure(|| {
        Property::new(16)
            .replay(1)
            .check(|_| Err(Error::IncorrectFormat));
    });
    assert!(
        text.contains("was skipped, unset PROPERTY_REPLAY"),
        "{text}"
    );
}

/// The child half of the 2 tests below: it prints the values that it gets.
#[test]
fn print_the_values_of_base_seed_9() {
    let _guard = ::habilis_network_test_tracing::init();
    println!("values {:?}", values(&Property::new(16).base_seed(9)));
}

/// Runs 1 test of this binary with `variables` set: whether it passed, and what it printed.
fn child(test: &str, variables: &[(&str, &str)]) -> (bool, String) {
    let test_binary = env::current_exe().expect("a test has a path");
    let mut command = Command::new(test_binary);
    command.args([test, "--exact", "--nocapture"]);
    command.env_remove("PROPERTY_SEED");
    command.env_remove("PROPERTY_REPLAY");
    command.envs(variables.iter().copied());
    let output = command.output().expect("the test binary runs");
    let mut printed = output.stdout;
    printed.extend(output.stderr);
    let printed = String::from_utf8(printed).expect("the child prints UTF-8");
    (output.status.success(), printed)
}

/// The line of values that the child prints with `variables` set.
fn child_values(variables: &[(&str, &str)]) -> String {
    let (_, printed) = child("print_the_values_of_base_seed_9", variables);
    let after = printed.split("values ").nth(1);
    let line = after.and_then(|rest| rest.lines().next());
    line.unwrap_or_else(|| panic!("the child printed no values: {printed}"))
        .to_owned()
}

#[test]
fn the_replay_variable_wins_over_the_builder() {
    let _guard = ::habilis_network_test_tracing::init();
    let variables = [("PROPERTY_REPLAY", "7")];
    let (passed, printed) = child("print_the_values_of_base_seed_9", &variables);
    assert!(!passed, "a replay never passes: {printed}");
    let message = "the replayed case passed, unset PROPERTY_REPLAY";
    assert!(printed.contains(message), "{printed}");
}

#[test]
fn the_seed_variable_wins_over_the_builder() {
    let _guard = ::habilis_network_test_tracing::init();
    let without = child_values(&[]);
    assert_ne!(
        child_values(&[("PROPERTY_SEED", "5")]),
        without,
        "another seed than the builder"
    );
    assert_eq!(
        child_values(&[("PROPERTY_SEED", "9")]),
        without,
        "the same seed as the builder"
    );
}

#[test]
fn exactly_25_cases_out_of_bytes_pass() {
    let _guard = ::habilis_network_test_tracing::init();
    let case = Cell::new(0_u32);
    let tally = Property::new(8).check(|input| {
        case.set(case.get() + 1);
        if case.get() <= 25 {
            let _: u64 = input.arbitrary()?;
        }
        Ok(())
    });
    assert_eq!(tally.exhausted(), 25, "the limit");
}

#[test]
fn the_26th_skipped_case_fails() {
    let _guard = ::habilis_network_test_tracing::init();
    let text = failure(|| {
        let case = Cell::new(0_u32);
        Property::new(16).check(|_| {
            case.set(case.get() + 1);
            if case.get() <= 26 {
                return Err(Error::IncorrectFormat);
            }
            Ok(())
        });
    });
    assert!(text.contains("26 of 256 cases were skipped"), "{text}");
}

#[test]
fn a_panic_with_a_literal_keeps_its_text() {
    let _guard = ::habilis_network_test_tracing::init();
    let text = failure(|| {
        Property::new(16).check(|_| panic_any("a literal payload"));
    });
    assert_eq!(text, "a literal payload", "the runner adds nothing");
}
