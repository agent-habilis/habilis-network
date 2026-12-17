//! `cargo task kani` — run the Kani proofs of the crates that carry them.
//!
//! One `cargo kani` call with a `-p` per proof-bearing crate, so the harnesses share one
//! build. The task is not part of `cargo task ci`: the gate must keep working on a machine with
//! no CBMC, and the CI workflow has its own `kani` job.

use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::scope::Scope;
use crate::util::output;

/// The crates with a `#[cfg(kani)]` proof module. A crate joins the list in the commit that
/// brings its first proof.
const PROOF_CRATES: &[&str] = &[
    "habilis-network-iroh-multihop-transport",
    "habilis-network-iroh-transport-util",
    "habilis-network-protocol",
    "habilis-network-util",
];

/// How to get `cargo kani`, printed when the subcommand is missing.
const INSTALL: &str = "cargo install --locked kani-verifier --version 0.68.0 && cargo kani setup";

/// Run the proofs of the crates in `scope`, with `extra` passed to `cargo kani` as it is.
pub(crate) fn run(sh: &Shell, scope: &Scope, extra: &[String]) -> TaskOutcome {
    let crates = selected(scope.packages());
    if crates.is_empty() {
        output::caution("Skipping", "no crate with Kani proofs in scope");
        return Ok(());
    }
    if cmd!(sh, "cargo kani --version")
        .quiet()
        .ignore_stdout()
        .ignore_stderr()
        .run()
        .is_err()
    {
        return Err(format!("cargo kani is not installed; run: {INSTALL}").into());
    }
    let packages: Vec<&str> = crates.iter().flat_map(|name| ["-p", name]).collect();
    output::status("Proving", &crates.join(", "));
    cmd!(sh, "cargo kani {packages...} {extra...}")
        .quiet()
        .run()?;
    Ok(())
}

/// The proof crates that `packages` keeps: all of them when it names none.
fn selected(packages: &[String]) -> Vec<&'static str> {
    PROOF_CRATES
        .iter()
        .copied()
        .filter(|name| packages.is_empty() || packages.iter().any(|package| package == name))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{PROOF_CRATES, selected};

    #[test]
    fn no_package_selects_every_proof_crate() {
        assert_eq!(selected(&[]), PROOF_CRATES);
    }

    #[test]
    fn a_package_without_proofs_selects_nothing() {
        let kept: Vec<&str> = selected(&["habilis-network-util".to_owned()]);
        let none: Vec<&str> = Vec::new();
        assert_eq!(kept, none);
    }

    #[test]
    fn a_proof_crate_among_others_is_kept() {
        let packages = [
            "habilis-network-util".to_owned(),
            PROOF_CRATES[0].to_owned(),
        ];
        assert_eq!(selected(&packages), [PROOF_CRATES[0]]);
    }
}
