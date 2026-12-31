//! The run itself: the cells, the rows they produce, the table and the JSON.
//! Behind the `bench` feature with the cells, so a default build of the
//! runner carries only the CLI surface.

use std::{error, fs, iter};
use tokio::runtime;
mod before;
mod measured;
mod order;
mod outcome;
mod rtt;
mod sample;
mod spread;

use std::env::consts::{ARCH, OS};
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use habilis_network_iroh_webrtc_transport::bench;

use crate::TaskOutcome;
use crate::util::{output, repo_root, wasm};

use super::engine::Engine::{Chrome, Safari};
use super::{Args, Cell, Direction, browser, multihop, native, serve, wanted};

use before::Before;
pub(crate) use measured::Measured;
pub(crate) use outcome::Outcome;
pub(crate) use rtt::Rtt;
pub(crate) use sample::Sample;
use spread::Spread;

impl Direction {
    pub(crate) fn protocol(self) -> bench::Direction {
        match self {
            Self::Down => bench::Direction::Download,
            Self::Up => bench::Direction::Upload,
            Self::Both => bench::Direction::Both,
        }
    }
}

impl Cell {
    pub(crate) fn expected_path(self) -> &'static str {
        match self {
            Self::HabilisNetworkChromeChrome
            | Self::HabilisNetworkChromeNative
            | Self::HabilisNetworkSafariNative
            | Self::HabilisNetworkSafariChrome
            | Self::HabilisNetworkNativeNativeWebRtc
            | Self::LadderWebRtc => "webrtc",
            Self::HabilisNetworkNativeNative | Self::IrohNativeNative | Self::LadderUdp => "udp",
            Self::LadderMultihopDirect | Self::LadderMultihopThird => "multihop",
            Self::LadderRelay => "relay",
            Self::RawChromeChrome | Self::RawChromeChromeDatagram => "data-channel",
        }
    }

    pub(crate) fn needs_browser(self) -> bool {
        !matches!(
            self,
            Self::HabilisNetworkNativeNative
                | Self::HabilisNetworkNativeNativeWebRtc
                | Self::IrohNativeNative
                | Self::LadderUdp
                | Self::LadderWebRtc
                | Self::LadderMultihopDirect
                | Self::LadderMultihopThird
                | Self::LadderRelay
        )
    }
}

/// A transfer is bounded by this: an 8 `MiB` round at a slow cell's
/// 100 Mbit/s takes seconds, and `both` doubles it. A stall is indefinite,
/// so generous costs only wall clock.
pub(crate) const TRANSFER_TIMEOUT: Duration = Duration::from_mins(2);

struct Row {
    cell: Cell,
    outcome: Outcome,
    before: Before,
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len().is_multiple_of(2) {
        f64::midpoint(values[mid - 1], values[mid])
    } else {
        values[mid]
    }
}

/// The table's columns, in order. The numeric ones are right-aligned.
const COLUMNS: [(&str, bool); 10] = [
    ("cell", false),
    ("path", false),
    ("Mbit/s", true),
    ("min", true),
    ("max", true),
    ("ms/transfer", true),
    ("RTT p50 ms", true),
    ("RTT p99 ms", true),
    ("JSEP ms", true),
    ("result", false),
];

/// What a row says in each column: the numbers for a measured cell, `-` and
/// the reason for one that was skipped or failed.
struct Cells([String; 10]);

/// The pipe-delimited table, markdown-shaped so it pastes into
/// `docs/perf/benchmark.md` as it is. Widths come from the rows, so the
/// pipes line up whatever the reasons in the last column say.
fn table(rows: &[Row]) -> Vec<String> {
    let cells: Vec<Cells> = rows.iter().map(Row::cells).collect();
    let widths: Vec<usize> = COLUMNS
        .iter()
        .enumerate()
        .map(|(column, (name, _))| {
            cells
                .iter()
                .map(|row| row.0[column].chars().count())
                .chain(iter::once(name.chars().count()))
                .max()
                .unwrap_or_default()
        })
        .collect();
    let line = |values: &[String]| -> String {
        let padded: Vec<String> = values
            .iter()
            .zip(&widths)
            .zip(COLUMNS)
            .map(|((value, width), (_, numeric))| {
                if numeric {
                    format!("{value:>width$}")
                } else {
                    format!("{value:<width$}")
                }
            })
            .collect();
        format!("| {} |", padded.join(" | "))
    };
    let separator: Vec<String> = widths
        .iter()
        .zip(COLUMNS)
        .map(|(width, (_, numeric))| {
            // Each cell is padded by one space on either side of the pipes.
            if numeric {
                format!("{}:", "-".repeat(width + 1))
            } else {
                "-".repeat(width + 2)
            }
        })
        .collect();
    let mut lines = vec![
        line(&COLUMNS.map(|(name, _)| name.to_owned())),
        format!("|{}|", separator.join("|")),
    ];
    lines.extend(cells.iter().map(|row| line(&row.0)));
    lines
}

impl Row {
    fn verdict(&self) -> String {
        match &self.outcome {
            Outcome::Ok(_) if self.passed() => "ok".to_owned(),
            Outcome::Ok(measured) => format!(
                "WRONG PATH: {} carried it, expected {}",
                measured.path,
                self.cell.expected_path()
            ),
            Outcome::Skipped(reason) => format!("skipped: {reason}"),
            Outcome::Failed(reason) => format!("FAILED: {reason}"),
        }
    }

    /// The one number the progress list shows.
    fn headline(&self) -> String {
        match &self.outcome {
            Outcome::Ok(measured) if self.passed() => {
                format!("{:.0} Mbit/s", measured.median_mbit_per_s())
            }
            Outcome::Ok(_) | Outcome::Skipped(_) | Outcome::Failed(_) => self.verdict(),
        }
    }

    fn cells(&self) -> Cells {
        let label = self.cell.label().to_owned();
        let Outcome::Ok(measured) = &self.outcome else {
            let dash = || "-".to_owned();
            return Cells([
                label,
                dash(),
                dash(),
                dash(),
                dash(),
                dash(),
                dash(),
                dash(),
                dash(),
                self.verdict(),
            ]);
        };
        let rates: Vec<f64> = measured.rounds.iter().map(Sample::mbit_per_s).collect();
        let mut elapsed: Vec<f64> = measured
            .rounds
            .iter()
            .map(|sample| sample.elapsed_ms)
            .collect();
        let min = rates.iter().copied().fold(f64::INFINITY, f64::min);
        let max = rates.iter().copied().fold(0.0, f64::max);
        Cells([
            label,
            measured.path.clone(),
            format!("{:.0}", measured.median_mbit_per_s()),
            format!("{min:.0}"),
            format!("{max:.0}"),
            format!("{:.0}", median(&mut elapsed)),
            measured
                .rtt
                .as_ref()
                .map_or_else(|| "-".to_owned(), |rtt| format!("{:.2}", rtt.p50_ms)),
            measured
                .rtt
                .as_ref()
                .map_or_else(|| "-".to_owned(), |rtt| format!("{:.2}", rtt.p99_ms)),
            format!("{:.0}", measured.negotiate_ms),
            self.verdict(),
        ])
    }

    fn spread(&self) -> Option<Spread> {
        match &self.outcome {
            Outcome::Ok(measured) => {
                let rates: Vec<f64> = measured.rounds.iter().map(Sample::mbit_per_s).collect();
                Spread::of(&rates)
            }
            Outcome::Skipped(_) | Outcome::Failed(_) => None,
        }
    }

    fn passed(&self) -> bool {
        match &self.outcome {
            Outcome::Ok(measured) => measured.path == self.cell.expected_path(),
            Outcome::Skipped(_) => true,
            Outcome::Failed(_) => false,
        }
    }

    fn json(&self) -> serde_json::Value {
        let rtt = match &self.outcome {
            Outcome::Ok(measured) => measured.rtt.as_ref(),
            Outcome::Skipped(_) | Outcome::Failed(_) => None,
        };
        let spread = self.spread();
        let extra = match &self.outcome {
            Outcome::Ok(measured) => measured.extra.clone(),
            Outcome::Skipped(_) | Outcome::Failed(_) => None,
        };
        let (status, detail, samples, path, negotiate_ms) = match &self.outcome {
            Outcome::Ok(measured) => (
                if self.passed() { "ok" } else { "wrong-path" },
                String::new(),
                measured
                    .rounds
                    .iter()
                    .map(|sample| {
                        serde_json::json!({
                            "bytes": sample.bytes,
                            "elapsed_ms": sample.elapsed_ms,
                            "mbit_per_s": sample.mbit_per_s(),
                        })
                    })
                    .collect(),
                measured.path.clone(),
                Some(measured.negotiate_ms),
            ),
            Outcome::Skipped(reason) => {
                ("skipped", reason.clone(), Vec::new(), String::new(), None)
            }
            Outcome::Failed(reason) => ("failed", reason.clone(), Vec::new(), String::new(), None),
        };
        serde_json::json!({
            "cell": self.cell.label(),
            "expected_path": self.cell.expected_path(),
            "path": path,
            "status": status,
            "detail": detail,
            "negotiate_ms": negotiate_ms,
            "rtt_p50_ms": rtt.as_ref().map(|rtt| rtt.p50_ms),
            "rtt_p99_ms": rtt.as_ref().map(|rtt| rtt.p99_ms),
            "extra": extra,
            "load1_before": self.before.load1,
            "busy": self.before.busy,
            "spread": spread.map(|spread| serde_json::json!({
                "mean_mbit_per_s": spread.mean,
                "stdev_mbit_per_s": spread.stdev,
                "cv_percent": spread.cv_percent,
                "noisy": spread.is_noisy(),
            })),
            "rounds": samples,
        })
    }
}

/// What a reader of the JSON needs to know about the run without the terminal: the tree, the machine, the
/// filters and the clock.
fn meta(args: &Args, cells: &[Cell], seed: Option<u64>) -> serde_json::Value {
    let git = |git_args: &[&str]| {
        Command::new("git")
            .args(git_args)
            .output()
            .ok()
            .filter(|out| out.status.success())
            .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned())
    };
    serde_json::json!({
        "git_head": git(&["rev-parse", "HEAD"]),
        "git_dirty": git(&["status", "--porcelain"]).map(|status| !status.is_empty()),
        "os": OS,
        "arch": ARCH,
        "cpus": thread::available_parallelism().ok().map(usize::from),
        "started_unix_s": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|since| since.as_secs()),
        "only": args.only,
        "skip": args.skip,
        "shuffle_seed": seed,
        "max_load": args.max_load,
        "cells": cells.iter().map(|cell| cell.label()).collect::<Vec<_>>(),
    })
}

fn fresh_seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| u64::try_from(since.as_nanos()).ok())
        .unwrap_or_default()
}

fn serve_page() -> Result<serve::StaticServer, Box<dyn error::Error>> {
    wasm::check_wasm_bindgen()?;
    let env = wasm::wasm_env()?;
    output::status("Building", "the browser side (habilis-network-bench-wasm)");
    let wasm_dir = repo_root().join("target/bench-wasm");
    let glue = wasm::build_wasm_cdylib("habilis-network-bench-wasm", &env, &wasm_dir)?;
    output::detail(&format!("             {}", glue.display()));
    let www = repo_root().join("crates/habilis-network-bench-wasm/www");
    let server = serve::StaticServer::serve(www, wasm_dir)?;
    output::status("Serving", &server.url);
    Ok(server)
}

/// A row whose rounds scatter widely has a median that says little: the run says so under the table.
fn warn_noisy(rows: &[Row]) {
    for row in rows {
        if let Some(spread) = row.spread().filter(Spread::is_noisy) {
            output::caution(
                "noisy",
                &format!(
                    "{}: the rounds scatter {:.0}% (stdev over mean), more than {:.0}%; the median says little. Run it again on an idle machine, with more --rounds",
                    row.cell.label(),
                    spread.cv_percent,
                    spread::NOISY_CV_PERCENT,
                ),
            );
        }
    }
}

fn write_json(
    path: &Path,
    args: &Args,
    meta: &serde_json::Value,
    rows: &[Row],
) -> Result<(), String> {
    let dump = serde_json::json!({
        "schema": 2,
        "meta": meta,
        "bytes": args.bytes,
        "rounds": args.rounds,
        "direction": args.direction.protocol().label(),
        "rows": rows.iter().map(Row::json).collect::<Vec<_>>(),
    });
    fs::write(path, serde_json::to_string_pretty(&dump).expect("json"))
        .map_err(|error| format!("could not write {}: {error}", path.display()))?;
    output::detail(&format!("json: {}", path.display()));
    Ok(())
}

fn run_cell(
    cell: Cell,
    args: &Args,
    server: Option<&serve::StaticServer>,
    runtime: &runtime::Runtime,
) -> Outcome {
    let browser = || browser::Browser {
        server: server.expect("built above"),
        args,
    };
    match cell {
        Cell::HabilisNetworkChromeChrome => browser().web_web(Chrome, Chrome, "index.html", None),
        Cell::HabilisNetworkSafariChrome => browser().web_web(Safari, Chrome, "index.html", None),
        Cell::RawChromeChrome | Cell::RawChromeChromeDatagram
            if args.direction != Direction::Down =>
        {
            Outcome::Skipped("the raw page only streams downloads".to_owned())
        }
        Cell::RawChromeChrome => browser().web_web(Chrome, Chrome, "raw.html", None),
        Cell::RawChromeChromeDatagram => browser().web_web(Chrome, Chrome, "raw.html", Some(1200)),
        Cell::HabilisNetworkChromeNative => runtime.block_on(browser().web_native(Chrome)),
        Cell::HabilisNetworkSafariNative => runtime.block_on(browser().web_native(Safari)),
        Cell::HabilisNetworkNativeNative => {
            runtime.block_on(native::habilis_network_native_native(args))
        }
        Cell::HabilisNetworkNativeNativeWebRtc => {
            runtime.block_on(native::habilis_network_native_native_webrtc(args))
        }
        Cell::IrohNativeNative => runtime.block_on(native::iroh_native_native(args)),
        Cell::LadderUdp => runtime.block_on(native::ladder_udp(args)),
        Cell::LadderWebRtc => runtime.block_on(native::ladder_webrtc(args)),
        Cell::LadderMultihopDirect => runtime.block_on(multihop::ladder_multihop_direct(args)),
        Cell::LadderMultihopThird => runtime.block_on(multihop::ladder_multihop_third(args)),
        Cell::LadderRelay => runtime.block_on(native::ladder_relay(args)),
    }
}

pub(crate) fn run(args: &Args) -> TaskOutcome {
    let seed = args.shuffle.then(|| args.seed.unwrap_or_else(fresh_seed));
    let cells = match seed {
        Some(seed) => order::shuffled(wanted(args), seed),
        None => wanted(args),
    };
    let meta = meta(args, &cells, seed);
    if args.bytes > bench::MAX_TRANSFER_BYTES {
        return Err(format!(
            "--bytes {} is past the protocol's {} byte ceiling",
            args.bytes,
            bench::MAX_TRANSFER_BYTES
        )
        .into());
    }

    // The page is built and served once, and only when a browser cell is in
    // the run: `--only native` must not pay for a wasm build nobody loads.
    let server = if cells.iter().any(|cell| cell.needs_browser()) {
        Some(serve_page()?)
    } else {
        None
    };

    if cfg!(debug_assertions) {
        output::caution(
            "debug",
            "an unoptimised build of the runner: the native cells measure the dev profile",
        );
    }

    let runtime = runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("no tokio runtime: {error}"))?;

    if let Some(seed) = seed {
        output::detail(&format!(
            "cells in a shuffled order, seed {seed}: --shuffle --seed {seed} runs it again"
        ));
    }
    output::status(
        "Benchmark",
        &format!(
            "{} bytes × {} rounds (+1 warm-up), {}",
            args.bytes,
            args.rounds,
            args.direction.protocol().label()
        ),
    );
    let mut rows = Vec::new();
    for cell in cells {
        output::status("Running", cell.label());
        let before = before::before_cell(args.max_load);
        if before.busy {
            output::caution(
                "busy",
                &format!(
                    "the load average is still {:.1}, over --max-load: this cell is flagged",
                    before.load1.unwrap_or_default()
                ),
            );
        }
        let outcome = run_cell(cell, args, server.as_ref(), &runtime);
        let row = Row {
            cell,
            outcome,
            before,
        };
        let line = format!("{}  {}", row.cell.label(), row.headline());
        match &row.outcome {
            Outcome::Ok(_) if row.passed() => output::status("ok", &line),
            Outcome::Ok(_) | Outcome::Failed(_) => output::failure("FAILED", &line),
            Outcome::Skipped(_) => output::caution("skip", &line),
        }
        rows.push(row);
    }

    output::verbatim("");
    output::status(
        "Summary",
        &format!(
            "{} byte {}, {} timed rounds after 1 warm-up, medians over the timed rounds",
            args.bytes,
            args.direction.protocol().label(),
            args.rounds
        ),
    );
    output::verbatim("");
    for line in table(&rows) {
        output::verbatim(&line);
    }
    output::verbatim("");
    output::detail(
        "Mbit/s: median throughput of the timed rounds (decimal megabits). min/max: slowest and fastest round.",
    );
    output::detail(
        "ms/transfer: median wall time of one transfer. JSEP ms: the signaling round, outside the timed window.",
    );
    output::detail("path: what carried the bytes, checked against the cell's expectation.");
    warn_noisy(&rows);

    if let Some(path) = &args.json {
        write_json(path, args, &meta, &rows)?;
    }

    let bad = rows.iter().filter(|row| !row.passed()).count();
    if bad > 0 {
        return Err(format!("{bad} cell(s) did not pass").into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Before, Cell, Measured, Outcome, Row, Rtt, Sample, table};

    fn millis(count: u64) -> Vec<Duration> {
        (1..=count).map(Duration::from_millis).collect()
    }

    fn measured(rtt: Option<Rtt>) -> Measured {
        Measured {
            negotiate_ms: 0.0,
            path: "udp".to_owned(),
            rounds: vec![Sample {
                bytes: 1_000_000,
                elapsed_ms: 10.0,
                path: "udp".to_owned(),
            }],
            rtt,
            extra: None,
        }
    }

    #[test]
    fn rtt_is_the_nearest_rank_p50_and_p99() {
        let _guard = ::habilis_network_test_tracing::init();
        let rtt = Rtt::summarize(&millis(100)).map(|rtt| (rtt.p50_ms, rtt.p99_ms));
        assert_eq!(rtt, Some((50.0, 99.0)));
    }

    #[test]
    fn rtt_of_no_samples_is_none() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(Rtt::summarize(&[]).is_none());
    }

    #[test]
    fn the_table_has_the_two_rtt_columns_and_a_dash_where_a_cell_has_none() {
        let _guard = ::habilis_network_test_tracing::init();
        let rows = [
            Row {
                cell: Cell::IrohNativeNative,
                outcome: Outcome::Ok(measured(None)),
                before: Before::default(),
            },
            Row {
                cell: Cell::HabilisNetworkNativeNative,
                outcome: Outcome::Ok(measured(Some(Rtt {
                    p50_ms: 0.25,
                    p99_ms: 1.5,
                }))),
                before: Before::default(),
            },
        ];

        let lines = table(&rows);

        assert!(lines[0].contains("RTT p50 ms") && lines[0].contains("RTT p99 ms"));
        let cells = |line: &str| -> Vec<String> {
            line.trim_matches('|')
                .split('|')
                .map(|cell| cell.trim().to_owned())
                .collect()
        };
        let without = cells(&lines[2]);
        let with = cells(&lines[3]);
        assert_eq!(&without[6..8], ["-", "-"]);
        assert_eq!(&with[6..8], ["0.25", "1.50"]);
    }
}
