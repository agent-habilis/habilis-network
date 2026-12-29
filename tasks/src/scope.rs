//! `-p <crate>` — narrow a task to part of the workspace.
//!
//! One flag, shared by every task that has more than one crate to run against,
//! so `cargo task lint -p habilis-network-chunks` and `cargo task ci -p habilis-network-chunks`
//! mean the same thing by construction.

use clap::Args;
use xshell::Shell;

use crate::selection::{Member, Selection};
use crate::util::{Metadata, metadata, output};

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
    /// and untracked files. A change under `tasks/`, or to a file that no crate holds or includes,
    /// selects the whole workspace. Markdown, `LICENSE`, `docs/`, `scripts/`, `.changeset/` and
    /// the `TypeScript` half (`packages/` and its root files) select nothing.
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
        let members = selection_members(&data);
        let files = changed_files(sh)?;
        match Selection::of(&members, &files) {
            Selection::Workspace => {
                output::status(
                    "Changed",
                    &format!(
                        "{} files; a tasks/ file or one outside every crate: the whole workspace",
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
                    &format!("{} changed files, none that a step reads", files.len()),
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

/// What the selection needs of each member.
fn selection_members(data: &Metadata) -> Vec<Member> {
    data.packages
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
        .collect()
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

#[cfg(test)]
mod tests {
    use std::{fs, slice};

    use xshell::{Shell, cmd};

    use super::selection_members;
    use crate::selection::Selection;
    use crate::util::{metadata, repo_root};

    /// The path, relative to the workspace root, that `literal` names in the file `source`.
    fn resolve(source: &str, literal: &str) -> String {
        let mut parts: Vec<&str> = source.split('/').collect();
        parts.pop();
        for part in literal.split('/') {
            match part {
                ".." => {
                    parts.pop();
                }
                "." => {}
                name => parts.push(name),
            }
        }
        parts.join("/")
    }

    /// The string literals of the include macros of a source text.
    fn included(text: &str) -> Vec<&str> {
        ["include_str", "include_bytes", "include"]
            .iter()
            .flat_map(|name| {
                let after: Vec<&str> = text.split(format!("{name}!(").as_str()).skip(1).collect();
                after
            })
            .filter_map(|rest| rest.trim_start().strip_prefix('"'))
            .filter_map(|rest| rest.split('"').next())
            .collect()
    }

    /// An include can leave the folder of its crate. Then the diff of that file must still select
    /// the crate, or `--changed` is green for a crate that it did not build.
    #[test]
    fn a_file_that_a_crate_includes_selects_that_crate() {
        let _guard = ::habilis_network_test_tracing::init();
        let sh = Shell::new().expect("a shell");
        sh.change_dir(repo_root());
        let members = selection_members(&metadata(&sh).expect("cargo metadata runs"));
        let sources = cmd!(sh, "git ls-files -z -- *.rs")
            .quiet()
            .read()
            .expect("git lists the sources");
        let mut escapes = 0;
        for member in &members {
            let folder = format!("{}/", member.dir);
            for source in sources.split('\0').filter(|path| path.starts_with(&folder)) {
                let text = fs::read_to_string(repo_root().join(source)).expect("a source file");
                for literal in included(&text) {
                    let target = resolve(source, literal);
                    if target.starts_with(&folder) {
                        continue;
                    }
                    escapes += 1;
                    let selected = match Selection::of(&members, slice::from_ref(&target)) {
                        Selection::Workspace => true,
                        Selection::Crates(names) => names.contains(&member.name),
                        Selection::Nothing => false,
                    };
                    assert!(
                        selected,
                        "{source} includes {target}, and a change there does not select {}",
                        member.name
                    );
                }
            }
        }
        assert!(
            escapes > 0,
            "the scan found no include at all, so it proves nothing"
        );
    }
}
