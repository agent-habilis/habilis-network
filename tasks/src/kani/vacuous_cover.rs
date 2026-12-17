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
        let mut blocks = 0_usize;
        let mut summary: Option<(usize, usize)> = None;
        let mut in_cover = false;
        let mut cover_status: Option<&str> = None;
        for line in output.lines() {
            let line = line.trim();
            if let Some(name) = line.strip_prefix("Checking harness ") {
                Self::close(&harness, blocks, summary, &mut found);
                name.trim_end_matches("...").clone_into(&mut harness);
                blocks = 0;
                summary = None;
                in_cover = false;
                cover_status = None;
            } else if let Some(check) = line
                .strip_prefix("Check ")
                .and_then(|rest| rest.split_once(": "))
                .map(|(_, check)| check)
            {
                in_cover = check.contains(".cover.");
                cover_status = None;
                blocks += usize::from(in_cover);
            } else if let Some(status) = line.strip_prefix("- Status: ") {
                cover_status = in_cover.then_some(status);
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
                summary = Some((satisfied, total));
            }
        }
        Self::close(&harness, blocks, summary, &mut found);
        found
    }

    /// The end of a harness: its cover checks, and the summary that must agree with them.
    fn close(harness: &str, blocks: usize, summary: Option<(usize, usize)>, found: &mut Vec<Self>) {
        let gap = |description: String, status: &str| Self {
            harness: harness.to_owned(),
            description,
            status: status.to_owned(),
        };
        match summary {
            None if blocks > 0 => found.push(gap(
                format!("{blocks} cover check(s) were read and no summary line"),
                "NO SUMMARY",
            )),
            Some((_, total)) if total != blocks => found.push(gap(
                format!("the summary counts {total} cover(s) and {blocks} were read"),
                "MISCOUNTED",
            )),
            Some(_) | None => {}
        }
    }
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
            ["MISCOUNTED"],
            "a summary of two covers with none read is a change of format"
        );
        let no_summary = "Checking harness demo::proofs::a_harness...\nCheck 1: demo::proofs::a_harness.cover.1\n\t - Status: SATISFIED\n\t - Description: \"a witness\"\n";
        assert_eq!(
            VacuousCover::in_output(no_summary)
                .iter()
                .map(|cover| cover.status.as_str())
                .collect::<Vec<_>>(),
            ["NO SUMMARY"],
            "a cover read with no summary is a change of format"
        );
    }

    /// A real run of two harnesses: the first has one cover, the second has none and no summary.
    #[test]
    fn a_real_run_reads_clean() {
        assert_eq!(
            VacuousCover::in_output(include_str!("real_run.txt")),
            Vec::new(),
            "a captured run of Kani 0.68 has one satisfied cover, and a harness with none is not read as one"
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
