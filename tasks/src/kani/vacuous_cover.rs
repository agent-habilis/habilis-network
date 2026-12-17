//! The covers of a Kani run that no execution reaches.
//!
//! Kani 0.68 exits 0 when a `kani::cover!` is unsatisfiable or unreachable, so a harness whose
//! assumptions leave no execution passes. The run prints each check as a block: a `Check N: <name>`
//! line whose name holds `.cover.` for a cover, then its `Status:` and `Description:` lines. CBMC's own
//! line `SAT checker: instance is UNSATISFIABLE` is printed on every success and is not a check.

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
            } else if let Some(counts) = line.strip_prefix("** ")
                && let Some((satisfied, rest)) = counts.split_once(" of ")
                && let Some((total, "cover properties satisfied")) = rest.split_once(' ')
                && let (Ok(satisfied), Ok(total)) = (satisfied.parse(), total.parse())
            {
                blocks.summary = Some((satisfied, total));
            } else if let Some(rest) = line.strip_prefix("Complete - ")
                && let Some((_, tail)) = rest.rsplit_once(", ")
                && let Some((count, "total.")) = tail.split_once(' ')
                && let Ok(count) = count.parse()
            {
                run_total = Some(count);
            }
        }
        Self::close(&harness, &blocks, &mut found);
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
        found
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
