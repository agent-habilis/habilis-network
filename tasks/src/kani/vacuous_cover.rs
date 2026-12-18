//! The covers of a Kani run that no execution reaches.
//!
//! Kani 0.68 exits 0 when a `kani::cover!` is unsatisfiable or unreachable, so a harness whose
//! assumptions leave no execution passes. The run prints each check as a block: a `Check N: <name>`
//! line whose name holds `.cover.` for a cover, then its `Status:` and `Description:` lines. CBMC's own
//! line `SAT checker: instance is UNSATISFIABLE` is printed on every success and is not a check.

use std::collections::BTreeMap;

/// A cover that a run did not reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VacuousCover {
    /// The harness that holds the cover, as its path.
    pub(crate) harness: String,
    /// What the cover says it witnesses.
    pub(crate) description: String,
    /// `UNSATISFIABLE` or `UNREACHABLE`.
    pub(crate) status: String,
}

impl VacuousCover {
    /// The covers of `output` that fail the guard: one whose status is not `SATISFIED` (`UNSATISFIABLE`, `UNREACHABLE`, or a status that a later Kani adds), and a harness
    /// whose covers were not all read and satisfied. A harness that prints cover checks must print the
    /// summary `** X of Y cover properties satisfied` with `X == Y` and `Y` cover checks above it, so a
    /// change in the format of the output fails the guard instead of passing it.
    pub(crate) fn in_output(output: &str) -> Vec<Self> {
        if output.lines().any(|line| thread_line(line).is_some()) {
            return Self::in_terse_output(output);
        }
        let mut found = Vec::new();
        let mut harness = String::new();
        let mut harnesses = 0_usize;
        let mut run_total: Option<usize> = None;
        let mut blocks = Blocks::default();
        let mut in_cover = false;
        let mut cover_status: Option<&str> = None;
        for line in output.lines() {
            let line = line.trim();
            if let Some(name) = line.strip_prefix("Checking harness ") {
                Self::close(&harness, &blocks, &mut found);
                name.trim_end_matches("...").clone_into(&mut harness);
                harnesses += 1;
                blocks = Blocks::default();
                in_cover = false;
                cover_status = None;
            } else if let Some(check) = line
                .strip_prefix("Check ")
                .and_then(|rest| rest.split_once(": "))
                .map(|(_, check)| check)
            {
                in_cover = check.contains(".cover.");
                cover_status = None;
                blocks.read += usize::from(in_cover);
            } else if let Some(status) = line.strip_prefix("- Status: ") {
                cover_status = in_cover.then_some(status);
                blocks.satisfied += usize::from(in_cover && status == "SATISFIED");
            } else if let Some(description) = line.strip_prefix("- Description: ")
                && let Some(status) = cover_status
                && status != "SATISFIED"
            {
                found.push(Self {
                    harness: harness.clone(),
                    description: description.trim_matches('"').to_owned(),
                    status: status.to_owned(),
                });
            } else if let Some(summary) = cover_summary(line) {
                blocks.summary = Some(summary);
            } else if let Some(count) = complete_total(line) {
                run_total = Some(count);
            }
        }
        Self::close(&harness, &blocks, &mut found);
        Self::check_total(run_total, harnesses, &mut found);
        found
    }

    /// The covers of a run with `--jobs`, which Kani prints only in its terse format. Each worker
    /// thread runs one harness at a time: it starts it with a `Thread N: Checking harness <name>...`
    /// line and later prints the result as a block that opens with a bare `Thread N:` line. The block
    /// names no cover, only the summary `** X of Y cover properties satisfied`, and has no summary
    /// at all for a harness with no cover. A result block of a thread that started no harness fails
    /// the guard as a change of format.
    fn in_terse_output(output: &str) -> Vec<Self> {
        let mut found = Vec::new();
        let mut running: BTreeMap<&str, String> = BTreeMap::new();
        let mut harnesses = 0_usize;
        let mut run_total: Option<usize> = None;
        let mut open: Option<(String, Option<(usize, usize)>)> = None;
        for line in output.lines() {
            if let Some((thread, rest)) = thread_line(line) {
                if let Some(name) = rest.strip_prefix("Checking harness ") {
                    running.insert(thread, name.trim_end_matches("...").to_owned());
                    harnesses += 1;
                } else if rest.is_empty() {
                    Self::close_terse(open.take(), &mut found);
                    let Some(harness) = running.remove(thread) else {
                        found.push(Self {
                            harness: String::new(),
                            description: format!(
                                "thread {thread} printed a result and started no harness"
                            ),
                            status: "MISCOUNTED".to_owned(),
                        });
                        continue;
                    };
                    open = Some((harness, None));
                }
            } else if let Some(summary) = cover_summary(line.trim())
                && let Some((_, slot)) = open.as_mut()
            {
                *slot = Some(summary);
            } else if let Some(count) = complete_total(line.trim()) {
                run_total = Some(count);
            }
        }
        Self::close_terse(open, &mut found);
        Self::check_total(run_total, harnesses, &mut found);
        found
    }

    /// The end of a terse result block: the harness must have a cover, and all of them satisfied.
    fn close_terse(open: Option<(String, Option<(usize, usize)>)>, found: &mut Vec<Self>) {
        let Some((harness, summary)) = open else {
            return;
        };
        let rerun = format!("run `cargo kani --harness {harness}` to see which");
        match summary {
            None => found.push(Self {
                harness,
                description:
                    "the harness has no kani::cover!, so contradictory assumptions would pass it"
                        .to_owned(),
                status: "NO COVER".to_owned(),
            }),
            Some((satisfied, total)) if satisfied != total => found.push(Self {
                harness,
                description: format!("{satisfied} of {total} covers satisfied; {rerun}"),
                status: "UNSATISFIED".to_owned(),
            }),
            Some(_) => {}
        }
    }

    /// The whole run must print its `Complete - ... total.` line, with as many harnesses as were read.
    fn check_total(run_total: Option<usize>, harnesses: usize, found: &mut Vec<Self>) {
        let whole_run = |description: String, status: &str| Self {
            harness: String::new(),
            description,
            status: status.to_owned(),
        };
        match run_total {
            None => found.push(whole_run(
                "the run printed no `Complete - ... total.` line".to_owned(),
                "NO COMPLETE LINE",
            )),
            Some(total) if total != harnesses => found.push(whole_run(
                format!("the run says {total} harness(es) and {harnesses} were read"),
                "MISCOUNTED",
            )),
            Some(_) => {}
        }
    }

    /// The end of a harness: it must have at least one cover, and its cover checks must agree with its
    /// summary: as many read as it counts, and all of them satisfied.
    fn close(harness: &str, blocks: &Blocks, found: &mut Vec<Self>) {
        if harness.is_empty() {
            return;
        }
        let gap = |description: String, status: &str| Self {
            harness: harness.to_owned(),
            description,
            status: status.to_owned(),
        };
        match blocks.summary {
            None if blocks.read == 0 => found.push(gap(
                "the harness has no kani::cover!, so contradictory assumptions would pass it"
                    .to_owned(),
                "NO COVER",
            )),
            None => found.push(gap(
                format!(
                    "{} cover check(s) were read and no summary line",
                    blocks.read
                ),
                "NO SUMMARY",
            )),
            Some((satisfied, total)) if total != blocks.read || satisfied != blocks.satisfied => {
                found.push(gap(
                    format!(
                        "the summary counts {satisfied} of {total} and {} of {} were read satisfied",
                        blocks.satisfied, blocks.read
                    ),
                    "MISCOUNTED",
                ));
            }
            Some(_) => {}
        }
    }
}

/// A line of a run with `--jobs`, `Thread N: <rest>`, as the thread number and the rest.
fn thread_line(line: &str) -> Option<(&str, &str)> {
    let (thread, rest) = line.strip_prefix("Thread ")?.split_once(':')?;
    thread
        .bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| (thread, rest.trim()))
        .filter(|_| !thread.is_empty())
}

/// The summary `** X of Y cover properties satisfied`, as `(X, Y)`.
fn cover_summary(line: &str) -> Option<(usize, usize)> {
    let (satisfied, rest) = line.strip_prefix("** ")?.split_once(" of ")?;
    let (total, "cover properties satisfied") = rest.split_once(' ')? else {
        return None;
    };
    Some((satisfied.parse().ok()?, total.parse().ok()?))
}

/// The harness count of the line `Complete - ..., N total.`.
fn complete_total(line: &str) -> Option<usize> {
    let (_, tail) = line.strip_prefix("Complete - ")?.rsplit_once(", ")?;
    let (count, "total.") = tail.split_once(' ')? else {
        return None;
    };
    count.parse().ok()
}

/// What one harness showed of its covers.
#[derive(Debug, Default)]
struct Blocks {
    /// The cover checks read.
    read: usize,
    /// Those read with the status `SATISFIED`.
    satisfied: usize,
    /// The summary line, `(satisfied, total)`.
    summary: Option<(usize, usize)>,
}

#[cfg(test)]
mod tests {
    use super::VacuousCover;

    const PASSING: &str = r#"
Checking harness demo::proofs::a_harness...
Check 1: demo::proofs::a_harness.assertion.1
	 - Status: SUCCESS
	 - Description: "the sum is usable"

Check 2: demo::proofs::a_harness.cover.1
	 - Status: SATISFIED
	 - Description: "a sum that saturates"

 ** 1 of 1 cover properties satisfied

SAT checker: instance is UNSATISFIABLE
VERIFICATION:- SUCCESSFUL
Complete - 1 successfully verified harnesses, 0 failures, 1 total.
"#;

    const UNSATISFIABLE: &str = r#"
Checking harness demo::proofs::a_harness...
Check 2: demo::proofs::a_harness.cover.1
	 - Status: SATISFIED
	 - Description: "a reachable witness"

Check 3: demo::proofs::a_harness.cover.2
	 - Status: UNSATISFIABLE
	 - Description: "a witness that no input gives"

 ** 1 of 2 cover properties satisfied
Complete - 0 successfully verified harnesses, 1 failures, 1 total.
"#;

    const UNREACHABLE: &str = r#"
Checking harness demo::proofs::other...
Check 4: std::time::Duration::new.assertion.1
	 - Status: UNREACHABLE
	 - Description: "attempt to divide by zero"

Check 5: demo::proofs::other.cover.1
	 - Status: UNREACHABLE
	 - Description: "code that the assumptions cut off"

 ** 0 of 1 cover properties satisfied
Complete - 0 successfully verified harnesses, 1 failures, 1 total.
"#;

    #[test]
    fn a_passing_run_has_no_vacuous_cover() {
        assert_eq!(
            VacuousCover::in_output(PASSING),
            Vec::new(),
            "the CBMC line and satisfied covers are no finding"
        );
    }

    #[test]
    fn an_unsatisfiable_cover_is_named_with_its_harness() {
        assert_eq!(
            VacuousCover::in_output(UNSATISFIABLE),
            [VacuousCover {
                harness: "demo::proofs::a_harness".to_owned(),
                description: "a witness that no input gives".to_owned(),
                status: "UNSATISFIABLE".to_owned(),
            }],
            "only the unsatisfiable cover is reported"
        );
    }

    #[test]
    fn a_run_whose_cover_checks_are_not_read_fails_closed() {
        let unread =
            "Checking harness demo::proofs::a_harness...\n ** 2 of 2 cover properties satisfied\n";
        assert_eq!(
            VacuousCover::in_output(unread)
                .iter()
                .map(|cover| cover.status.as_str())
                .collect::<Vec<_>>(),
            ["MISCOUNTED", "NO COMPLETE LINE"],
            "a summary of two covers with none read is a change of format"
        );
        let no_summary = "Checking harness demo::proofs::a_harness...\nCheck 1: demo::proofs::a_harness.cover.1\n\t - Status: SATISFIED\n\t - Description: \"a witness\"\n";
        assert_eq!(
            VacuousCover::in_output(no_summary)
                .iter()
                .map(|cover| cover.status.as_str())
                .collect::<Vec<_>>(),
            ["NO SUMMARY", "NO COMPLETE LINE"],
            "a cover read with no summary is a change of format"
        );
    }

    /// A real run of two harnesses: the first has one satisfied cover, the second has none.
    #[test]
    fn a_real_run_flags_the_harness_with_no_cover_and_only_it() {
        assert_eq!(
            VacuousCover::in_output(include_str!("real_run.txt")),
            [VacuousCover {
                harness: "cell_fate::proofs::a_cell_over_the_limit_is_dropped_whoever_it_is_for"
                    .to_owned(),
                description:
                    "the harness has no kani::cover!, so contradictory assumptions would pass it"
                        .to_owned(),
                status: "NO COVER".to_owned(),
            }],
            "a captured run of Kani 0.68 reads clean except for the harness that has no cover"
        );
    }

    /// A real run with `--jobs` of three harnesses: one with an unsatisfiable cover, one with no
    /// cover, one clean. Kani exits 0 for all three.
    #[test]
    fn a_real_parallel_run_flags_the_unsatisfied_and_the_coverless_harness() {
        assert_eq!(
            VacuousCover::in_output(include_str!("real_terse_run.txt")),
            [
                VacuousCover {
                    harness: "clock::proofs::zz_temp_no_cover".to_owned(),
                    description:
                        "the harness has no kani::cover!, so contradictory assumptions would pass it"
                            .to_owned(),
                    status: "NO COVER".to_owned(),
                },
                VacuousCover {
                    harness: "clock::proofs::zz_temp_unsatisfied".to_owned(),
                    description: "1 of 2 covers satisfied; run `cargo kani --harness clock::proofs::zz_temp_unsatisfied` to see which".to_owned(),
                    status: "UNSATISFIED".to_owned(),
                },
            ],
            "a captured parallel run of Kani 0.68 reads clean except for the two bad harnesses"
        );
    }

    #[test]
    fn a_parallel_result_from_a_thread_with_no_harness_fails_closed() {
        let run = "Thread 1: \nVERIFICATION RESULT:\n ** 1 of 1 cover properties satisfied\nComplete - 0 successfully verified harnesses, 0 failures, 0 total.\n";
        assert_eq!(
            VacuousCover::in_output(run)
                .iter()
                .map(|cover| cover.status.as_str())
                .collect::<Vec<_>>(),
            ["MISCOUNTED"],
            "a result that no started harness owns is a change of format"
        );
    }

    #[test]
    fn a_parallel_run_that_counts_more_harnesses_than_it_shows_fails() {
        let run = "Thread 0: Checking harness demo::proofs::a_harness...\nThread 0: \nVERIFICATION RESULT:\n ** 1 of 1 cover properties satisfied\nComplete - 2 successfully verified harnesses, 0 failures, 2 total.\n";
        assert_eq!(
            VacuousCover::in_output(run)
                .iter()
                .map(|cover| cover.status.as_str())
                .collect::<Vec<_>>(),
            ["MISCOUNTED"],
            "the run says two harnesses and one was read"
        );
    }

    #[test]
    fn a_cover_block_with_no_status_is_not_counted_satisfied() {
        let run = "Checking harness demo::proofs::a_harness...\nCheck 1: demo::proofs::a_harness.cover.1\n\t - Status: SATISFIED\n\t - Description: \"one\"\nCheck 2: demo::proofs::a_harness.cover.2\n\t - Description: \"two\"\n ** 2 of 2 cover properties satisfied\nComplete - 1 successfully verified harnesses, 0 failures, 1 total.\n";
        assert_eq!(
            VacuousCover::in_output(run)
                .iter()
                .map(|cover| cover.status.as_str())
                .collect::<Vec<_>>(),
            ["MISCOUNTED"],
            "a summary of two satisfied covers with one read satisfied is a change of format"
        );
    }

    #[test]
    fn a_run_that_counts_more_harnesses_than_it_shows_fails() {
        let run = "Checking harness demo::proofs::a_harness...\nCheck 1: demo::proofs::a_harness.cover.1\n\t - Status: SATISFIED\n\t - Description: \"one\"\n ** 1 of 1 cover properties satisfied\nComplete - 2 successfully verified harnesses, 0 failures, 2 total.\n";
        assert_eq!(
            VacuousCover::in_output(run)
                .iter()
                .map(|cover| cover.status.as_str())
                .collect::<Vec<_>>(),
            ["MISCOUNTED"],
            "the run says two harnesses and one was read: the output has another format"
        );
    }

    #[test]
    fn an_unreachable_cover_is_found_and_an_unreachable_assertion_is_not() {
        assert_eq!(
            VacuousCover::in_output(UNREACHABLE),
            [VacuousCover {
                harness: "demo::proofs::other".to_owned(),
                description: "code that the assumptions cut off".to_owned(),
                status: "UNREACHABLE".to_owned(),
            }],
            "an unreachable assertion check of the standard library is not a cover"
        );
    }
}
