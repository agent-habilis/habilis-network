use std::{env, thread};

use arbitrary::Unstructured;

use crate::Tally;

const CASES: u32 = 256;
const BASE_SEED: u64 = 0x6861_6269_6c69_7301;
/// A run fails when it loses more than 1 case in 10: the skipped cases, and the ones that ran out
/// of bytes.
const LOSS_DIVISOR: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Plan {
    Run { base_seed: u64 },
    Replay { case_seed: u64 },
}

impl Plan {
    /// The plan that the values of `PROPERTY_SEED` and `PROPERTY_REPLAY` name, if they name one.
    fn of_values(base_seed: Option<&str>, replay: Option<&str>) -> Option<Self> {
        if let Some(text) = replay {
            return Some(Plan::Replay {
                case_seed: parse_seed(text),
            });
        }
        base_seed.map(|text| Plan::Run {
            base_seed: parse_seed(text),
        })
    }
}

fn parse_seed(text: &str) -> u64 {
    let parsed = match text.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => text.parse(),
    };
    parsed.unwrap_or_else(|error| panic!("{text:?} is no seed: {error}"))
}

/// `SplitMix64`: a full period, so seed 0 is as good as each other seed.
fn mix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut mixed = *state;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

fn bytes_of(mut seed: u64, len: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(len.next_multiple_of(8));
    while bytes.len() < len {
        bytes.extend(mix(&mut seed).to_le_bytes());
    }
    bytes.truncate(len);
    bytes
}

/// A property run: how many bytes each case gets, and which cases run.
///
/// A property takes each random value from the input, or prints the bytes that it checked.
#[derive(Debug, Clone, Copy)]
#[must_use]
pub struct Property {
    bytes: usize,
    plan: Plan,
    /// The plan that the environment names. It wins over the builder.
    forced: Option<Plan>,
}

impl Property {
    /// A run of 256 cases, each with `bytes` bytes to make its values from.
    ///
    /// # Panics
    /// If `PROPERTY_SEED` or `PROPERTY_REPLAY` is set to text that is no seed.
    pub fn new(bytes: usize) -> Self {
        let base_seed = env::var("PROPERTY_SEED").ok();
        let replay = env::var("PROPERTY_REPLAY").ok();
        Self {
            bytes,
            plan: Plan::Run {
                base_seed: BASE_SEED,
            },
            forced: Plan::of_values(base_seed.as_deref(), replay.as_deref()),
        }
    }

    /// Run the cases of this base seed. `PROPERTY_SEED` and `PROPERTY_REPLAY` win over it.
    pub fn base_seed(mut self, base_seed: u64) -> Self {
        self.plan = Plan::Run { base_seed };
        self
    }

    /// Run only the case of this seed, to look at a failure. Such a run never passes. The
    /// environment variables win over it.
    pub fn replay(mut self, case_seed: u64) -> Self {
        self.plan = Plan::Replay { case_seed };
        self
    }

    /// Call `property` once for each case. An `Err` skips the case, so a property refuses a value
    /// that it can not use with `Err`, never with an early `Ok`. A case that uses the last byte of
    /// its buffer counts as out of bytes.
    ///
    /// A failure names the seed of its case. That needs unwind: a wasm32 build aborts at the panic
    /// and prints no seed.
    ///
    /// # Panics
    /// When the property panics, when too many cases are skipped or run out of bytes, and at the end
    /// of each replay.
    pub fn check(
        &self,
        mut property: impl FnMut(&mut Unstructured<'_>) -> arbitrary::Result<()>,
    ) -> Tally {
        let mut tally = Tally::default();
        match self.forced.unwrap_or(self.plan) {
            Plan::Replay { case_seed } => {
                self.case(case_seed, &mut property, &mut tally);
                let outcome = if tally.skipped == 0 {
                    "passed"
                } else {
                    "was skipped"
                };
                panic!("the replayed case {outcome}, unset PROPERTY_REPLAY");
            }
            Plan::Run { base_seed } => {
                let mut seeds = base_seed;
                for _ in 0..CASES {
                    self.case(mix(&mut seeds), &mut property, &mut tally);
                }
                let limit = CASES / LOSS_DIVISOR;
                assert!(
                    tally.skipped <= limit,
                    "{} of {CASES} cases were skipped, the limit is {limit}",
                    tally.skipped
                );
                assert!(
                    tally.exhausted <= limit,
                    "{} of {CASES} cases ran out of bytes, the limit is {limit}: give the \
                     property more than {} bytes",
                    tally.exhausted,
                    self.bytes
                );
            }
        }
        tally
    }

    fn case(
        &self,
        seed: u64,
        property: &mut impl FnMut(&mut Unstructured<'_>) -> arbitrary::Result<()>,
        tally: &mut Tally,
    ) {
        let bytes = bytes_of(seed, self.bytes);
        let mut input = Unstructured::new(&bytes);
        let _note = SeedNote(seed);
        match property(&mut input) {
            Ok(()) => {
                tally.ran += 1;
                tally.exhausted += u32::from(input.is_empty());
            }
            Err(_) => tally.skipped += 1,
        }
    }
}

/// Names the seed of a case when its property panics. It prints from `drop`, so the runner does
/// not catch the panic, and the panic keeps its own message and backtrace. A panic on another
/// thread prints no seed.
struct SeedNote(u64);

impl Drop for SeedNote {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!("replay this case with PROPERTY_REPLAY={:#018x}", self.0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Plan, mix};

    #[test]
    fn the_variables_choose_the_plan() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(Plan::of_values(None, None), None, "no variable, no plan");
        assert_eq!(
            Plan::of_values(Some("0"), None),
            Some(Plan::Run { base_seed: 0 }),
            "the seed variable"
        );
        assert_eq!(
            Plan::of_values(Some("9"), Some("0x1f")),
            Some(Plan::Replay { case_seed: 31 }),
            "the replay variable wins"
        );
    }

    #[test]
    #[should_panic(expected = "is no seed")]
    fn text_that_is_no_seed_fails() {
        let _guard = ::habilis_network_test_tracing::init();
        let _ = Plan::of_values(Some("seven"), None);
    }

    /// The first 2 outputs of `SplitMix64` for seed 0, from its reference code.
    #[test]
    fn the_mix_is_splitmix64() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = 0;
        assert_eq!(mix(&mut state), 0xe220_a839_7b1d_cdaf, "output 1");
        assert_eq!(mix(&mut state), 0x6e78_9e6a_a1b9_65f4, "output 2");
    }
}
