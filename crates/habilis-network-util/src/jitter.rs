//! A wait spread by a draw, so that peers that failed together do not retry together.

use std::time::Duration;

/// `base` scaled by `1 + fraction * spread`: the wait of a backoff with jitter. `spread` is a draw in
/// `-1.0..=1.0` and `fraction` is how far the wait may move either way, in `0.0..=1.0`. A value outside its
/// range is taken at the nearest end, and a value that is not a number is no jitter: a draw that is not a
/// number gives `base` and never a panic. A wait that does not fit a [`Duration`] is `base`.
///
/// # Examples
///
/// A draw at the top moves the wait up by the fraction, and a draw that is not a number leaves it.
///
/// ```
/// use std::time::Duration;
///
/// use habilis_network_util::jitter;
///
/// let base = Duration::from_secs(10);
/// assert_eq!(jitter::jittered(base, 0.2, 1.0), Duration::from_secs(12));
/// assert_eq!(jitter::jittered(base, 0.2, f64::NAN), base);
/// ```
#[must_use]
pub fn jittered(base: Duration, fraction: f64, spread: f64) -> Duration {
    let seconds = base.as_secs_f64() * jitter_factor(fraction, spread);
    Duration::try_from_secs_f64(seconds).unwrap_or(base)
}

/// The factor of [`jittered`], from `0.0` to `2.0`.
fn jitter_factor(fraction: f64, spread: f64) -> f64 {
    let spread = if spread.is_nan() {
        0.0
    } else {
        spread.clamp(-1.0, 1.0)
    };
    let fraction = if fraction.is_nan() {
        0.0
    } else {
        fraction.clamp(0.0, 1.0)
    };
    1.0 + fraction * spread
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::jitter;

    #[test]
    fn the_wait_moves_by_the_fraction_either_way() {
        let base = Duration::from_secs(10);
        assert_eq!(
            jitter::jittered(base, 0.2, -1.0),
            Duration::from_secs(8),
            "the low end"
        );
        assert_eq!(jitter::jittered(base, 0.2, 0.0), base, "no draw");
        assert_eq!(
            jitter::jittered(base, 0.2, 5.0),
            Duration::from_secs(12),
            "a draw past the end is the end"
        );
    }

    #[test]
    fn a_value_that_is_not_a_number_is_no_jitter() {
        let base = Duration::from_secs(10);
        assert_eq!(jitter::jittered(base, 0.2, f64::NAN), base, "no draw");
        assert_eq!(jitter::jittered(base, f64::NAN, 1.0), base, "no fraction");
        assert_eq!(
            jitter::jittered(base, 0.2, f64::INFINITY),
            Duration::from_secs(12),
            "an infinite draw is the end"
        );
    }

    #[test]
    fn a_wait_that_does_not_fit_is_the_base() {
        assert_eq!(
            jitter::jittered(Duration::MAX, 1.0, 1.0),
            Duration::MAX,
            "the longest wait doubled does not fit"
        );
    }
}

#[cfg(kani)]
mod proofs;
