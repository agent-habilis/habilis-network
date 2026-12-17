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
    /// The covers of `output` that are unsatisfiable or unreachable.
    pub(crate) fn in_output(output: &str) -> Vec<Self> {
        let mut found = Vec::new();
        let mut harness: Option<&str> = None;
        let mut status: Option<&str> = None;
        for line in output.lines() {
            let line = line.trim();
            if let Some(name) = line
                .strip_prefix("Check ")
                .and_then(|rest| rest.split_once(": "))
                .map(|(_, name)| name)
            {
                harness = name.split_once(".cover.").map(|(path, _)| path);
                status = None;
            } else if let Some(value) = line.strip_prefix("- Status: ") {
                status = Some(value);
            } else if let Some(value) = line.strip_prefix("- Description: ")
                && let (Some(path), Some(state)) = (harness, status)
                && matches!(state, "UNSATISFIABLE" | "UNREACHABLE")
            {
                found.push(Self {
                    harness: path.to_owned(),
                    description: value.trim_matches('"').to_owned(),
                    status: state.to_owned(),
                });
            }
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::VacuousCover;

    const PASSING: &str = r#"
Check 1: demo::proofs::a_harness.assertion.1
	 - Status: SUCCESS
	 - Description: "the sum is usable"

Check 2: demo::proofs::a_harness.cover.1
	 - Status: SATISFIED
	 - Description: "a sum that saturates"

SAT checker: instance is UNSATISFIABLE
VERIFICATION:- SUCCESSFUL
"#;

    const UNSATISFIABLE: &str = r#"
Check 2: demo::proofs::a_harness.cover.1
	 - Status: SATISFIED
	 - Description: "a reachable witness"

Check 3: demo::proofs::a_harness.cover.2
	 - Status: UNSATISFIABLE
	 - Description: "a witness that no input gives"
"#;

    const UNREACHABLE: &str = r#"
Check 4: std::time::Duration::new.assertion.1
	 - Status: UNREACHABLE
	 - Description: "attempt to divide by zero"

Check 5: demo::proofs::other.cover.1
	 - Status: UNREACHABLE
	 - Description: "code that the assumptions cut off"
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
