use std::process::Command;
use std::time::{Duration, Instant};
use std::{fs, thread};

/// How long a cell waits for the machine to go idle before it runs on a busy one.
const IDLE_WAIT: Duration = Duration::from_mins(5);
const POLL: Duration = Duration::from_secs(5);

/// The state of the machine just before a cell.
#[derive(Clone, Copy, Default)]
pub(crate) struct Before {
    /// The 1-minute load average, `None` where the OS does not say.
    pub(crate) load1: Option<f64>,
    /// The load was still over the limit when the wait ended.
    pub(crate) busy: bool,
}

/// The first number of a load average line: `{ 3.50 6.57 6.77 }` from `sysctl -n vm.loadavg` on macOS and
/// `0.52 0.58 0.59 1/467 12345` from `/proc/loadavg` on Linux.
pub(super) fn parse_load1(text: &str) -> Option<f64> {
    text.trim_start_matches(|ch: char| ch == '{' || ch.is_whitespace())
        .split_whitespace()
        .next()?
        .parse()
        .ok()
        .filter(|load: &f64| load.is_finite() && *load >= 0.0)
}

fn load1() -> Option<f64> {
    let text = fs::read_to_string("/proc/loadavg").ok().or_else(|| {
        let out = Command::new("sysctl")
            .args(["-n", "vm.loadavg"])
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
    })?;
    parse_load1(&text)
}

/// The load before a cell. With a limit, waits up to [`IDLE_WAIT`] for the 1-minute load to fall to it; a
/// machine that stays over it is reported `busy`, and the cell runs anyway: a number on a busy machine is
/// flagged, not lost.
pub(crate) fn before_cell(max_load: Option<f64>) -> Before {
    let mut load = load1();
    let Some(max) = max_load else {
        return Before {
            load1: load,
            busy: false,
        };
    };
    let deadline = Instant::now() + IDLE_WAIT;
    while load.is_some_and(|now| now > max) && Instant::now() < deadline {
        thread::sleep(POLL);
        load = load1();
    }
    Before {
        load1: load,
        busy: load.is_some_and(|now| now > max),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_load1;

    #[test]
    fn the_macos_line_has_braces() {
        assert_eq!(parse_load1("{ 3.50 6.57 6.77 }\n"), Some(3.5));
    }

    #[test]
    fn the_linux_line_has_5_fields() {
        assert_eq!(parse_load1("0.52 0.58 0.59 1/467 12345\n"), Some(0.52));
    }

    #[test]
    fn a_line_with_no_load_gives_none() {
        assert_eq!(parse_load1(""), None);
        assert_eq!(parse_load1("{ }"), None);
        assert_eq!(parse_load1("busy"), None);
        assert_eq!(parse_load1("-1.0 2 3"), None);
    }
}
