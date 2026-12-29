//! `-p <crate>` — narrow a task to part of the workspace.
//!
//! One flag, shared by every task that has more than one crate to run against,
//! so `cargo task lint -p habilis-network-chunks` and `cargo task ci -p habilis-network-chunks`
//! mean the same thing by construction.

use clap::Args;
use xshell::Shell;

use crate::outside_reads::outside_reads;
use crate::selection::{Member, Selection, owner};
use crate::util::{Metadata, metadata, output};

use xshell::cmd;

use std::{error, fs, io};
#[derive(Args, Clone, Default)]
pub(crate) struct Scope {
    /// Only this crate. Repeatable; omit for the whole workspace.
    ///
    /// The task keeps the steps that concern the named crates and drops the
    /// rest, so `-p habilis-network` still runs the `blob` feature pass and
    /// `-p habilis-network-util` runs neither that nor any wasm pass.
    #[arg(short = 'p', long = "package", value_name = "CRATE")]
    packages: Vec<String>,
    /// Only the crates that the diff touches, the crates that depend on them, and `tasks`.
    ///
    /// The diff is the one against the merge base with `--base`, plus the staged, unstaged
    /// and untracked files. A change under `tasks/`, to a `Cargo.toml`, or to a file that no
    /// crate folder holds, selects the whole workspace. Markdown, `LICENSE`, `docs/`, `scripts/`,
    /// `.changeset/` and the `TypeScript` half (`packages/`, its root files and the
    /// `TypeScript` examples) select nothing, unless a crate includes the file.
    #[arg(long, conflicts_with = "packages")]
    changed: bool,
    /// The commit that `--changed` compares with, through the merge base with `HEAD`. A recent
    /// green commit gives a shorter loop on a long branch.
    #[arg(long, value_name = "REF", requires = "changed")]
    base: Option<String>,
}

impl Scope {
    pub(crate) fn packages(&self) -> &[String] {
        &self.packages
    }

    /// The commit whose diff narrows the mutants, for the scope that `resolve` made from this one.
    /// `None` for the whole workspace: what selected it, such as a lockfile, can change the
    /// outcome of any mutant, and a diff without a line of a crate would run none.
    pub(crate) fn diff_base(&self, resolved: &Self) -> Option<String> {
        (self.changed && !resolved.packages.is_empty()).then(|| self.base().to_owned())
    }

    /// The commit that `--changed` compares with.
    pub(crate) fn base(&self) -> &str {
        self.base.as_deref().unwrap_or("origin/main")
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
        let members = selection_members(sh, &metadata(sh)?)?;
        let files = changed_files(sh, self.base())?;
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
                    ..Self::default()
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
fn selection_members(sh: &Shell, data: &Metadata) -> Result<Vec<Member>, Box<dyn error::Error>> {
    let mut members: Vec<Member> = data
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
                reads: Some(Vec::new()),
            }
        })
        .collect();
    let sources = cmd!(
        sh,
        "git ls-files -z --cached --others --exclude-standard -- *.rs"
    )
    .quiet()
    .read()?;
    for source in sources.split('\0') {
        let Some(name) = owner(&members, source).map(str::to_owned) else {
            continue;
        };
        let text = match fs::read_to_string(sh.current_dir().join(source)) {
            Ok(text) => text,
            // Deleted and not staged: git still lists it, and the diff names it.
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for member in members.iter_mut().filter(|member| member.name == name) {
            let found = outside_reads(source, &member.dir, &text);
            member.reads = member.reads.take().zip(found).map(|(mut reads, found)| {
                reads.extend(found);
                reads
            });
        }
    }
    Ok(members)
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

/// The merge base of `HEAD` with `reference`: the commit that `--changed` diffs against.
pub(crate) fn merge_base(sh: &Shell, reference: &str) -> Result<String, Box<dyn error::Error>> {
    let base = cmd!(sh, "git merge-base HEAD {reference}")
        .quiet()
        .ignore_stderr()
        .read()
        .map_err(|error| {
            format!("cannot find the merge base with {reference} ({error}); fetch it first")
        })?;
    Ok(base.trim().to_owned())
}

/// The paths that differ from the merge base with `reference`, relative to the repository root:
/// the committed, staged and unstaged changes (a rename counts as the delete and the add), then
/// the untracked files that git does not ignore.
fn changed_files(sh: &Shell, reference: &str) -> Result<Vec<String>, Box<dyn error::Error>> {
    let base = merge_base(sh, reference)?;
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

/// The diff against the merge base with `reference`, the untracked files included.
pub(crate) fn diff_text(sh: &Shell, reference: &str) -> Result<String, Box<dyn error::Error>> {
    let base = merge_base(sh, reference)?;
    let mut diff = cmd!(sh, "git diff {base}").quiet().read()?;
    let untracked = cmd!(sh, "git ls-files --others --exclude-standard -z")
        .quiet()
        .read()?;
    for file in untracked.split('\0').filter(|path| !path.is_empty()) {
        // `--no-index` exits with 1 when the two differ, which a new file always does.
        let output = cmd!(sh, "git diff --no-index /dev/null {file}")
            .quiet()
            .ignore_status()
            .output()?;
        if !matches!(output.status.code(), Some(0 | 1)) {
            return Err(format!("cannot diff the untracked file {file}: {}", output.status).into());
        }
        diff.push('\n');
        diff.push_str(String::from_utf8_lossy(&output.stdout).trim_end_matches('\n'));
    }
    Ok(diff)
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::{env, fs, process};

    use xshell::Shell;

    use super::{Scope, changed_files, diff_text, selection_members};
    use crate::selection::Selection;
    use crate::util::{metadata, repo_root};

    /// `habilis-network-protocol` includes a file of `packages/`, which otherwise selects
    /// nothing. So this shows that the reads of the real sources reach the selection.
    #[test]
    fn a_file_that_a_crate_of_the_workspace_includes_selects_that_crate() {
        let _guard = ::habilis_network_test_tracing::init();
        let sh = Shell::new().expect("a shell");
        sh.change_dir(repo_root());
        let data = metadata(&sh).expect("cargo metadata runs");
        let members = selection_members(&sh, &data).expect("the sources read");
        let changed = ["packages/habilis-network-api/src/wordlist.ts".to_owned()];

        let Selection::Crates(names) = Selection::of(&members, &changed) else {
            panic!("the file must select crates, not all or none");
        };

        assert!(
            names.iter().any(|name| name == "habilis-network-protocol"),
            "the crate that includes the file is not selected: {names:?}"
        );
    }

    /// Run `test` again in a process with no `GIT_*` variable, and say so. A git hook sets
    /// `GIT_DIR`, and a git command in a scratch folder then writes to the real repository.
    fn ran_again_without_git_env(test: &str) -> bool {
        let inherited: Vec<_> = env::vars_os()
            .map(|(name, _)| name)
            .filter(|name| name.to_string_lossy().starts_with("GIT_"))
            .collect();
        if inherited.is_empty() {
            return false;
        }
        let mut command = Command::new(env::current_exe().expect("the test program"));
        command.args(["--exact", test]);
        for name in inherited {
            command.env_remove(name);
        }
        let output = command.output().expect("the test program runs");
        let report = String::from_utf8_lossy(&output.stdout);
        // A wrong name runs no test and still succeeds.
        assert!(
            report.contains("1 passed"),
            "{test} in a clean process: {report}"
        );
        true
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(dir)
            // The config of a person can sign each tag, or run hooks.
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .args([
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "commit.gpgsign=false",
            ])
            .args([
                "-c",
                "user.name=test",
                "-c",
                "user.email=test@example.invalid",
            ])
            .args(args)
            .output()
            .expect("git runs");
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    /// An empty repository in a new folder of the temp folder.
    fn scratch_repository(name: &str) -> PathBuf {
        let dir = env::temp_dir().join(format!("tasks-{name}-{}", process::id()));
        fs::create_dir_all(&dir).expect("a scratch folder");
        git(&dir, &["init", "-q"]);
        dir
    }

    fn write(dir: &Path, file: &str, text: &str) {
        fs::write(dir.join(file), text).expect("a scratch file");
    }

    fn commit(dir: &Path, tag: &str) {
        git(dir, &["add", "-A"]);
        git(dir, &["commit", "-q", "-m", tag]);
        git(dir, &["tag", tag]);
    }

    /// With `--in-diff`, a change that selects the workspace but touches no line of a crate
    /// under mutation runs 0 mutants and passes.
    #[test]
    fn a_diff_narrows_the_mutants_only_when_the_selection_is_some_crates() {
        let _guard = ::habilis_network_test_tracing::init();
        let changed = Scope {
            changed: true,
            ..Scope::default()
        };
        let some_crates = Scope {
            packages: vec!["habilis-network-util".to_owned()],
            ..Scope::default()
        };

        assert_eq!(
            changed.diff_base(&some_crates).as_deref(),
            Some("origin/main")
        );
        assert_eq!(
            changed.diff_base(&Scope::default()),
            None,
            "the whole workspace"
        );
        assert_eq!(
            Scope::default().diff_base(&some_crates),
            None,
            "no --changed"
        );
    }

    #[test]
    fn the_changed_files_are_each_kind_of_change_since_the_base() {
        if ran_again_without_git_env(
            "scope::tests::the_changed_files_are_each_kind_of_change_since_the_base",
        ) {
            return;
        }
        let _guard = ::habilis_network_test_tracing::init();
        let dir = scratch_repository("changed");
        write(&dir, ".gitignore", "ignored\n");
        write(&dir, "renamed", "a text that the rename keeps\n");
        write(&dir, "deleted", "deleted\n");
        write(&dir, "committed", "one\n");
        commit(&dir, "base");
        write(&dir, "committed", "two\n");
        commit(&dir, "later");
        git(&dir, &["mv", "renamed", "new-name"]);
        fs::remove_file(dir.join("deleted")).expect("the file goes away");
        write(&dir, "staged", "staged\n");
        git(&dir, &["add", "staged"]);
        write(&dir, "untracked", "untracked\n");
        write(&dir, "ignored", "ignored\n");
        let sh = Shell::new().expect("a shell");
        sh.change_dir(&dir);
        sh.set_var("GIT_CONFIG_GLOBAL", "/dev/null");

        let since_base = changed_files(&sh, "base").expect("git answers");
        let since_later = changed_files(&sh, "later").expect("git answers");
        let diff = diff_text(&sh, "base").expect("git answers");
        fs::remove_dir_all(&dir).expect("the scratch folder goes away");

        let after_later = ["deleted", "new-name", "renamed", "staged", "untracked"];
        assert!(
            diff.contains("+++ b/untracked\n") && diff.contains("\n+untracked"),
            "the diff holds the new file that git does not track: {diff}"
        );
        assert!(!diff.contains("ignored\n+"), "and no ignored file: {diff}");
        assert_eq!(since_later, after_later, "the base is the reference");
        assert_eq!(
            since_base[0], "committed",
            "the commit after the base counts"
        );
        assert_eq!(
            since_base[1..],
            after_later,
            "with each change that is not committed"
        );
    }

    #[test]
    fn the_git_tests_leave_the_repository_of_git_dir_unchanged() {
        if ran_again_without_git_env(
            "scope::tests::the_git_tests_leave_the_repository_of_git_dir_unchanged",
        ) {
            return;
        }
        let _guard = ::habilis_network_test_tracing::init();
        let other = scratch_repository("other");
        write(&other, "own", "own\n");
        commit(&other, "own");
        let state = |dir: &Path| {
            let log = git(dir, &["log", "--all", "--oneline"]);
            [log, git(dir, &["status", "--porcelain"])]
        };
        let before = state(&other);

        let output = Command::new(env::current_exe().expect("the test program"))
            .args([
                "--exact",
                "scope::tests::the_changed_files_are_each_kind_of_change_since_the_base",
            ])
            .env("GIT_DIR", other.join(".git"))
            .output()
            .expect("the test program runs");
        let after = state(&other);
        fs::remove_dir_all(&other).expect("the scratch folder goes away");

        assert_eq!(
            after, before,
            "a git command of the test wrote to the repository of GIT_DIR"
        );
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            text.contains("1 passed"),
            "the git half did not pass: {text}"
        );
    }
}
