//! `-p <crate>` — narrow a task to part of the workspace.
//!
//! One flag, shared by every task that has more than one crate to run against,
//! so `cargo task lint -p habilis-network-chunks` and `cargo task ci -p habilis-network-chunks`
//! mean the same thing by construction.

use clap::Args;
use xshell::Shell;

use crate::selection::{Member, Selection};
use crate::util::{metadata, output};

use xshell::cmd;

use std::error;
#[derive(Args, Clone, Default)]
pub(crate) struct Scope {
    /// Only this crate. Repeatable; omit for the whole workspace.
    ///
    /// The task keeps the steps that concern the named crates and drops the
    /// rest, so `-p habilis-network` still runs the `blob` feature pass and
    /// `-p habilis-network-util` runs neither that nor any wasm pass.
    #[arg(short = 'p', long = "package", value_name = "CRATE")]
    packages: Vec<String>,
    /// Only the crates that the diff touches, and the crates that depend on them.
    ///
    /// The diff is the one against the merge base with `origin/main`, plus the staged, unstaged
    /// and untracked files. A change at the workspace root (`Cargo.toml`, `Cargo.lock`,
    /// `rust-toolchain.toml`, `.cargo/`, `clippy.toml`, `rustfmt.toml`, `.github/workflows/ci.yml`) or under `tasks/` selects
    /// the whole workspace. A diff that touches no crate runs nothing.
    #[arg(long, conflicts_with = "packages")]
    changed: bool,
}

impl Scope {
    pub(crate) fn packages(&self) -> &[String] {
        &self.packages
    }

    /// Whether the scope asks for the diff (`--changed`), before `resolve` turns it into crates.
    pub(crate) const fn is_changed(&self) -> bool {
        self.changed
    }

    /// Package selection for a command that understands `--workspace`.
    pub(crate) fn flags(&self) -> Vec<String> {
        if self.packages.is_empty() {
            return vec!["--workspace".to_owned()];
        }
        self.package_flags()
    }

    /// Package selection for a command that does not — `cargo fmt`.
    pub(crate) fn package_flags(&self) -> Vec<String> {
        self.packages
            .iter()
            .flat_map(|name| ["-p".to_owned(), name.clone()])
            .collect()
    }

    /// The scope that the task runs with: `-p` names validated, or `--changed` turned into the
    /// crates it selects. `None` says that the diff touches no crate, so there is nothing to run.
    pub(crate) fn resolve(&self, sh: &Shell) -> Result<Option<Self>, Box<dyn error::Error>> {
        if !self.changed {
            self.validate(sh)?;
            return Ok(Some(self.clone()));
        }
        let data = metadata(sh)?;
        let members: Vec<Member> = data
            .packages
            .iter()
            .map(|package| {
                let dir = package
                    .manifest_path
                    .parent()
                    .and_then(|parent| parent.strip_prefix(&data.workspace_root).ok())
                    // Git names paths with `/`; a Windows manifest path uses `\`.
                    .map(|rel| rel.to_string_lossy().replace('\\', "/"))
                    .unwrap_or_default();
                Member {
                    name: package.name.clone(),
                    dir,
                    dependencies: package
                        .dependencies
                        .iter()
                        .map(|dependency| dependency.name.clone())
                        .collect(),
                }
            })
            .collect();
        let files = changed_files(sh)?;
        match Selection::of(&members, &files) {
            Selection::Workspace => {
                output::status(
                    "Changed",
                    &format!(
                        "{} files; a root or tasks/ file: the whole workspace",
                        files.len()
                    ),
                );
                Ok(Some(Self::default()))
            }
            Selection::Crates(names) => {
                output::status(
                    "Changed",
                    &format!("{} files select {}", files.len(), names.join(", ")),
                );
                Ok(Some(Self {
                    packages: names,
                    changed: false,
                }))
            }
            Selection::Nothing => {
                output::caution(
                    "Skipping",
                    &format!("{} changed files, none in a workspace crate", files.len()),
                );
                Ok(None)
            }
        }
    }

    /// Reject an unknown crate before any step runs.
    ///
    /// Cargo would reject it too, but only once per step and only after the
    /// steps before it had already built. One typo should cost one error, and
    /// the error should say what the valid names are.
    pub(crate) fn validate(&self, sh: &Shell) -> Result<(), Box<dyn error::Error>> {
        if self.packages.is_empty() {
            return Ok(());
        }
        let members = members(sh)?;
        let unknown: Vec<&str> = self
            .packages
            .iter()
            .map(String::as_str)
            .filter(|name| !members.iter().any(|member| member == name))
            .collect();
        if unknown.is_empty() {
            return Ok(());
        }
        output::detail(&format!("workspace crates: {}", members.join(", ")));
        Err(format!("no such crate in this workspace: {}", unknown.join(", ")).into())
    }
}

/// The workspace member names, from cargo rather than a list here that would
/// drift the first time a crate is added.
fn members(sh: &Shell) -> Result<Vec<String>, Box<dyn error::Error>> {
    let mut names: Vec<String> = metadata(sh)?
        .packages
        .into_iter()
        .map(|pkg| pkg.name)
        .collect();
    names.sort();
    Ok(names)
}

/// The merge base of `HEAD` with `origin/main`: the commit that `--changed` diffs against.
pub(crate) fn merge_base(sh: &Shell) -> Result<String, Box<dyn error::Error>> {
    let base = cmd!(sh, "git merge-base HEAD origin/main")
        .quiet()
        .ignore_stderr()
        .read()
        .map_err(|error| {
            format!("cannot find the merge base with origin/main ({error}); fetch it first")
        })?;
    Ok(base.trim().to_owned())
}

/// The paths that differ from the merge base with `origin/main`, relative to the repository root:
/// the committed, staged and unstaged changes (a rename counts as the delete and the add), then
/// the untracked files that git does not ignore.
fn changed_files(sh: &Shell) -> Result<Vec<String>, Box<dyn error::Error>> {
    let base = merge_base(sh)?;
    let base = base.as_str();
    let tracked = cmd!(sh, "git diff --name-only --no-renames -z {base}")
        .quiet()
        .read()?;
    let untracked = cmd!(sh, "git ls-files --others --exclude-standard -z")
        .quiet()
        .read()?;
    let mut files: Vec<String> = tracked
        .split('\0')
        .chain(untracked.split('\0'))
        .filter(|path| !path.is_empty())
        .map(str::to_owned)
        .collect();
    files.sort();
    files.dedup();
    Ok(files)
}
