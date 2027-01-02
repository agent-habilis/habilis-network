//! A wait spread by a draw, so that peers that failed together do not retry together.

use std::time::Duration;

/// A draw of the jitter, in `-1.0..=1.0`: the end of the range is the farthest that a wait moves.
///
/// No value of this type is outside the range or not a number: [`Spread::new`] clamps the draw and takes a
/// draw that is not a number as the middle, so the code that reads a spread has no such case to handle.
///
/// # Examples
///
/// A draw past the end is the end.
///
/// ```
/// use habilis_network_util::jitter::Spread;
///
/// assert_eq!(Spread::new(5.0).get(), 1.0);
/// assert_eq!(Spread::new(f64::NAN), Spread::ZERO);
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Spread(f64);

impl Spread {
    /// The middle of the range: no jitter.
    pub const ZERO: Self = Self(0.0);

    /// The spread of `draw`, clamped to `-1.0..=1.0`. A draw that is not a number is [`Spread::ZERO`].
    #[must_use]
    pub fn new(draw: f64) -> Self {
        if draw.is_nan() {
            Self::ZERO
        } else {
            Self(draw.clamp(-1.0, 1.0))
        }
    }

    /// The draw, in `-1.0..=1.0`.
    #[must_use]
    pub fn get(self) -> f64 {
        self.0
    }
}

/// How far a wait moves either way, as a fraction of it, in `0.0..=1.0`: `0.2` is one fifth. A constant
/// of a backoff, so a value outside the range is a compile error where the constant is written.
///
/// # Examples
///
/// ```
/// use habilis_network_util::jitter::JitterFraction;
///
/// const FIFTH: JitterFraction = JitterFraction::new(0.2);
/// assert_eq!(FIFTH.get(), 0.2);
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct JitterFraction(f64);

impl JitterFraction {
    /// The fraction `fraction`, which must be in `0.0..=1.0`; a number outside it, or one that is not a
    /// number, stops the build when it is the value of a constant.
    ///
    /// # Panics
    ///
    /// When `fraction` is not in `0.0..=1.0`, or is not a number.
    #[must_use]
    #[cfg_attr(kani, kani::panics_if(!(0.0..=1.0).contains(&fraction)))]
    #[cfg_attr(kani, kani::ensures(|made: &Self| (0.0..=1.0).contains(&made.0)))]
    pub const fn new(fraction: f64) -> Self {
        assert!(
            fraction >= 0.0 && fraction <= 1.0,
            "a jitter fraction is a number from 0.0 to 1.0"
        );
        Self(fraction)
    }

    /// The fraction, in `0.0..=1.0`.
    #[must_use]
    pub fn get(self) -> f64 {
        self.0
    }
}

/// `base` scaled by `1 + fraction * spread`: the wait of a backoff with jitter, from nothing to twice `base`.
/// A wait that does not fit a [`Duration`] is [`Duration::MAX`].
///
/// # Examples
///
/// A draw at the top moves the wait up by the fraction, and the middle of the range leaves it.
///
/// ```
/// use std::time::Duration;
///
/// use habilis_network_util::jitter::{self, JitterFraction, Spread};
///
/// let base = Duration::from_secs(10);
/// let fifth = JitterFraction::new(0.2);
/// assert_eq!(jitter::jittered(base, fifth, Spread::new(1.0)), Duration::from_secs(12));
/// assert_eq!(jitter::jittered(base, fifth, Spread::ZERO), base);
/// ```
#[must_use]
pub fn jittered(base: Duration, fraction: JitterFraction, spread: Spread) -> Duration {
    let seconds = base.as_secs_f64() * jitter_factor(fraction, spread);
    Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX)
}

/// The factor of [`jittered`], from `0.0` to `2.0`.
fn jitter_factor(fraction: JitterFraction, spread: Spread) -> f64 {
    1.0 + fraction.0 * spread.0
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::jitter::{self, JitterFraction, Spread};

    const FIFTH: JitterFraction = JitterFraction::new(0.2);

    #[test]
    fn the_wait_moves_by_the_fraction_either_way() {
        let base = Duration::from_secs(10);
        assert_eq!(
            jitter::jittered(base, FIFTH, Spread::new(-1.0)),
            Duration::from_secs(8),
            "the low end"
        );
        assert_eq!(
            jitter::jittered(base, FIFTH, Spread::ZERO),
            base,
            "the middle"
        );
        assert_eq!(
            jitter::jittered(base, FIFTH, Spread::new(5.0)),
            Duration::from_secs(12),
            "a draw past the end is the end"
        );
    }

    #[test]
    fn a_draw_that_is_not_a_number_is_the_middle() {
        assert_eq!(Spread::new(f64::NAN), Spread::ZERO, "no draw");
        assert_eq!(Spread::new(f64::INFINITY).get(), 1.0, "the top");
        assert_eq!(Spread::new(f64::NEG_INFINITY).get(), -1.0, "the bottom");
    }

    #[test]
    fn a_wait_that_does_not_fit_saturates() {
        assert_eq!(
            jitter::jittered(Duration::MAX, JitterFraction::new(1.0), Spread::new(1.0)),
            Duration::MAX,
            "the longest wait doubled does not fit, and a longer draw never gives a shorter wait"
        );
    }

    #[test]
    #[should_panic(expected = "a jitter fraction is a number")]
    fn a_fraction_that_is_not_a_number_is_refused() {
        let _ = JitterFraction::new(f64::NAN);
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod fraction_tests {
    use super::JitterFraction;

    /// The fraction that was given is the fraction that is read.
    #[test]
    fn a_fraction_reads_back_as_it_was_given() {
        let _guard = ::habilis_network_test_tracing::init();
        for fraction in [0.0, 0.25, 1.0] {
            let value = JitterFraction::new(fraction).get();
            assert!(
                (value - fraction).abs() < f64::EPSILON,
                "{fraction} read back as {value}"
            );
        }
    }
}
