/// A cell whose timed rounds scatter more than this around their mean is flagged: its median says little.
pub(crate) const NOISY_CV_PERCENT: f64 = 10.0;

/// How far the timed rounds of a cell scatter, in Mbit/s.
pub(crate) struct Spread {
    pub(crate) mean: f64,
    pub(crate) stdev: f64,
    pub(crate) cv_percent: f64,
}

impl Spread {
    /// Mean, sample standard deviation and coefficient of variation of the rates. `None` for fewer than two
    /// rounds, or a mean that is not positive: no scatter is defined there.
    pub(crate) fn of(rates: &[f64]) -> Option<Self> {
        if rates.len() < 2 {
            return None;
        }
        let count = f64::from(u32::try_from(rates.len()).ok()?);
        let mean = rates.iter().sum::<f64>() / count;
        if mean <= 0.0 {
            return None;
        }
        let variance = rates.iter().map(|rate| (rate - mean).powi(2)).sum::<f64>() / (count - 1.0);
        let stdev = variance.sqrt();
        Some(Self {
            mean,
            stdev,
            cv_percent: stdev / mean * 100.0,
        })
    }

    pub(crate) fn is_noisy(&self) -> bool {
        self.cv_percent > NOISY_CV_PERCENT
    }
}

#[cfg(test)]
mod tests {
    use super::Spread;

    fn near(left: f64, right: f64) -> bool {
        (left - right).abs() < 1e-9
    }

    #[test]
    fn the_spread_is_the_sample_stdev_over_the_mean() {
        let spread = Spread::of(&[10.0, 12.0, 14.0]).expect("3 rounds");
        assert!(near(spread.mean, 12.0));
        assert!(near(spread.stdev, 2.0));
        assert!(near(spread.cv_percent, 2.0 / 12.0 * 100.0));
    }

    #[test]
    fn equal_rounds_have_no_scatter_and_are_not_noisy() {
        let spread = Spread::of(&[50.0, 50.0, 50.0]).expect("3 rounds");
        assert!(near(spread.cv_percent, 0.0));
        assert!(!spread.is_noisy());
    }

    #[test]
    fn fewer_than_two_rounds_or_no_rate_has_no_spread() {
        assert!(Spread::of(&[]).is_none());
        assert!(Spread::of(&[80.0]).is_none());
        assert!(Spread::of(&[0.0, 0.0]).is_none());
    }

    #[test]
    fn a_cv_over_10_percent_is_noisy_and_a_cv_under_it_is_not() {
        assert!(!Spread::of(&[100.0, 110.0]).expect("2 rounds").is_noisy());
        assert!(Spread::of(&[100.0, 150.0]).expect("2 rounds").is_noisy());
    }
}
