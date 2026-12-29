use std::env;
use std::panic::{self, AssertUnwindSafe};

use arbitrary::Unstructured;

use crate::Tally;

const CASES: u32 = 256;
const BASE_SEED: u64 = 0x6861_6269_6c69_7301;
/// A run that loses more than one case in this many tests less than it says.
const LOSS_DIVISOR: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Plan {
    Run { base_seed: u64 },
    Replay { case_seed: u64 },
}

impl Plan {
    fn from_values(base_seed: Option<&str>, replay: Option<&str>) -> Self {
        match (replay, base_seed) {
            (Some(text), _) => Plan::Replay {
                case_seed: parse_seed(text),
            },
            (None, Some(text)) => Plan::Run {
                base_seed: parse_seed(text),
            },
            (None, None) => Plan::Run {
                base_seed: BASE_SEED,
            },
        }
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
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut mixed = *state;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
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
#[derive(Debug, Clone, Copy)]
#[must_use]
pub struct Property {
    bytes: usize,
    plan: Plan,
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
            plan: Plan::from_values(base_seed.as_deref(), replay.as_deref()),
        }
    }

    /// Run the cases of this base seed.
    pub fn base_seed(mut self, base_seed: u64) -> Self {
        self.plan = Plan::Run { base_seed };
        self
    }

    /// Run only the case of this seed.
    pub fn replay(mut self, case_seed: u64) -> Self {
        self.plan = Plan::Replay { case_seed };
        self
    }

    /// Call `property` once for each case. An `Err` skips the case.
    ///
    /// # Panics
    /// When the property panics, and when too many cases are skipped or run out of bytes.
    pub fn check(
        &self,
        mut property: impl FnMut(&mut Unstructured<'_>) -> arbitrary::Result<()>,
    ) -> Tally {
        let mut tally = Tally::default();
        match self.plan {
            Plan::Replay { case_seed } => self.case(case_seed, &mut property, &mut tally),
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
        match panic::catch_unwind(AssertUnwindSafe(|| property(&mut input))) {
            Ok(Ok(())) => {
                tally.ran += 1;
                tally.exhausted += u32::from(input.is_empty());
            }
            Ok(Err(_)) => tally.skipped += 1,
            Err(payload) => {
                let message = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("a panic with no text");
                panic!("{message}\nreplay this case with PROPERTY_REPLAY={seed:#018x}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BASE_SEED, Plan};

    #[test]
    fn the_variables_choose_the_plan() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            Plan::from_values(None, None),
            Plan::Run {
                base_seed: BASE_SEED
            }
        );
        assert_eq!(
            Plan::from_values(Some("0"), None),
            Plan::Run { base_seed: 0 }
        );
        assert_eq!(
            Plan::from_values(Some("9"), Some("0x1f")),
            Plan::Replay { case_seed: 31 }
        );
    }

    #[test]
    #[should_panic(expected = "is no seed")]
    fn text_that_is_no_seed_fails() {
        let _guard = ::habilis_network_test_tracing::init();
        let _ = Plan::from_values(Some("seven"), None);
    }
}
