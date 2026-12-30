use super::{Kind, Scope};
use crate::scope::Packages;

pub(crate) struct Step {
    pub(crate) kind: Kind,
    pub(crate) scope: Scope,
    /// Everything after the package selection.
    pub(crate) args: &'static [&'static str],
}

impl Step {
    /// Whether `cargo task ci` leaves this row out: its first clippy row type-checks the same
    /// targets with the same features.
    pub(crate) fn skipped_in_ci(&self) -> bool {
        self.kind == Kind::Check
            && matches!(self.scope, Scope::Workspace)
            && self.args == ["--all-targets"]
    }

    /// The full argument list, ready to hand to cargo.
    pub(crate) fn command(&self, selection: Packages<'_>) -> Vec<String> {
        let mut argv = vec![self.kind.subcommand().to_owned()];

        if self.kind.is_wasm() {
            argv.push("--target".to_owned());
            argv.push("wasm32-unknown-unknown".to_owned());
        }

        match self.scope {
            Scope::Workspace => match selection {
                Packages::Workspace | Packages::Changed(_) => argv.push("--workspace".to_owned()),
                Packages::Named { crates, features } => {
                    argv.extend(
                        crates
                            .iter()
                            .flat_map(|name| ["-p".to_owned(), name.clone()]),
                    );
                    // A row with its own feature set keeps it.
                    let own_set = self
                        .args
                        .iter()
                        .any(|&arg| matches!(arg, "--all-features" | "--no-default-features"));
                    if !own_set && !features.is_empty() {
                        argv.extend(["--features".to_owned(), features.join(",")]);
                    }
                }
            },
            Scope::Crate(name) => {
                argv.push("-p".to_owned());
                argv.push(name.to_owned());
            }
        }

        argv.extend(self.args.iter().map(|&arg| arg.to_owned()));

        if self.kind.denies_warnings() {
            argv.push("--".to_owned());
            argv.push("-D".to_owned());
            argv.push("warnings".to_owned());
        }
        // `clippy.toml` lists the Tokio calls that panic in a browser, and the lint is off in
        // the workspace: a wasm32 row turns it on for every crate it compiles.
        if self.kind == Kind::WasmClippy {
            argv.push("-D".to_owned());
            argv.push("clippy::disallowed_methods".to_owned());
        }

        argv
    }

    /// The crates whose test programs this row runs, when it builds more than them.
    pub(crate) fn runs_only<'a>(&self, selection: Packages<'a>) -> Option<&'a [String]> {
        match (self.scope, selection) {
            (Scope::Workspace, Packages::Changed(names)) => Some(names),
            (Scope::Workspace, Packages::Workspace | Packages::Named { .. })
            | (Scope::Crate(_), _) => None,
        }
    }

    /// The status line: the participle cargo would use, then the part of the
    /// invocation that says which slice of the workspace this row is.
    pub(crate) fn describe(&self, selection: Packages<'_>) -> (&'static str, String) {
        let subject = self
            .command(selection)
            .into_iter()
            .skip(1)
            .collect::<Vec<_>>()
            .join(" ");
        (self.kind.verb(), subject)
    }
}
