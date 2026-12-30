//! The time that this boot was awake, which each process of the boot reads alike. It stops while the system sleeps,
//! and a step of the wall clock does not move it.

/// The time on the awake clock of the boot, in milliseconds.
#[cfg(target_vendor = "apple")]
#[must_use]
#[expect(
    unsafe_code,
    reason = "libc::clock_gettime FFI; no safe wrapper names this clock"
)]
pub fn millis() -> u64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // `CLOCK_MONOTONIC` of this system counts the sleep, so it is not the clock to ask.
    // SAFETY: `now` lives through the call, which writes that struct and no more.
    let read = unsafe { libc::clock_gettime(libc::CLOCK_UPTIME_RAW, &raw mut now) };
    debug_assert_eq!(read, 0, "the clock of the system reads");
    in_millis(
        u64::try_from(now.tv_sec).unwrap_or_default(),
        u64::try_from(now.tv_nsec).unwrap_or_default(),
    )
}

/// The time on the awake clock of the boot, in milliseconds.
#[cfg(not(target_vendor = "apple"))]
#[must_use]
pub fn millis() -> u64 {
    use rustix::time::{ClockId, clock_gettime};

    let now = clock_gettime(ClockId::Monotonic);
    in_millis(
        u64::try_from(now.tv_sec).unwrap_or_default(),
        u64::try_from(now.tv_nsec).unwrap_or_default(),
    )
}

fn in_millis(seconds: u64, nanos: u64) -> u64 {
    seconds
        .saturating_mul(1_000)
        .saturating_add(nanos / 1_000_000)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_later_read_is_not_below_an_earlier_one() {
        let first = super::millis();
        let second = super::millis();

        assert!(first > 0, "the boot has a time");
        assert!(second >= first, "{first} then {second}");
    }
}
