//! The contract of the property runner.

use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind};

use arbitrary::Error;
use habilis_network_property::Property;

fn values(property: &Property) -> Vec<u64> {
    let seen = RefCell::new(Vec::new());
    property.check(|input| {
        seen.borrow_mut().push(input.arbitrary()?);
        Ok(())
    });
    seen.into_inner()
}

fn failure(run: impl FnOnce()) -> String {
    let payload = catch_unwind(AssertUnwindSafe(run)).expect_err("the run fails");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_owned()))
        .expect("a panic carries text")
}

#[test]
fn a_run_has_256_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    let tally = Property::new(16).check(|input| {
        let _: u8 = input.arbitrary()?;
        Ok(())
    });
    assert_eq!(tally.ran(), 256);
    assert_eq!(tally.skipped(), 0);
}

#[test]
fn one_base_seed_gives_the_same_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    let property = Property::new(16).base_seed(7);
    assert_eq!(values(&property), values(&property));
}

#[test]
fn another_base_seed_gives_other_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    assert_ne!(
        values(&Property::new(16).base_seed(1)),
        values(&Property::new(16).base_seed(2))
    );
}

#[test]
fn seed_0_gives_different_cases() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut seen = values(&Property::new(16).base_seed(0));
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), 256);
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
    assert_eq!(tally.skipped(), 25);
}

#[test]
fn the_failure_of_a_property_names_a_seed_that_replays_it() {
    let _guard = ::habilis_network_test_tracing::init();
    let property = Property::new(16).base_seed(3);
    let text = failure(|| {
        property.check(|input| {
            let value: u8 = input.arbitrary()?;
            assert!(value < 200, "value {value}");
            Ok(())
        });
    });
    let seed = text
        .split("PROPERTY_REPLAY=0x")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .expect("the failure names the seed");
    let seed = u64::from_str_radix(seed, 16).expect("the seed is hex");
    let replayed = values(&Property::new(16).replay(seed));
    assert_eq!(replayed.len(), 1);
    let again = failure(|| {
        Property::new(16).replay(seed).check(|input| {
            let value: u8 = input.arbitrary()?;
            assert!(value < 200, "value {value}");
            Ok(())
        });
    });
    assert_eq!(text.lines().next(), again.lines().next());
}
