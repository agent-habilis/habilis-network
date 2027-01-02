//! `-p <crate>` — narrow a task to part of the workspace.
//!
//! One flag, shared by every task that has more than one crate to run against,
//! so `cargo task lint -p habilis-network-chunks` and `cargo task ci -p habilis-network-chunks`
//! mean the same thing by construction.

use clap::Args;
use xshell::{Cmd, Shell};

use crate::selection::{Member, Selection};
use crate::util::{Metadata, metadata, output};

use xshell::cmd;

use std::{env, error};

/// What a task covers, after [`Scope::resolve`].
#[derive(Clone, Copy)]
pub(crate) enum Packages<'names> {
    Workspace,
    /// The `-p` names: cargo builds these crates only. `features` are the ones that they have
    /// in the whole workspace, as `crate/feature`: with `-p` alone, a test file behind a feature
    /// that another member turns on compiles empty.
    Named {
        crates: &'names [String],
        features: &'names [String],
    },
    /// The crates that `--changed` selects. A `-p` build of them would compile their
    /// dependencies with other features than a run of the whole workspace does.
    Changed(&'names [String]),
}

#[derive(Args, Clone, Default)]
pub(crate) struct Scope {
    /// Only this crate. Repeatable; omit for the whole workspace.
    ///
    /// Cargo builds this crate only, with the features that it has in the whole workspace. It is
    /// the fast loop: the members that the crate depends on can have fewer features, so
    /// `--changed` or the full run decides.
    /// The task keeps the steps that concern the named crates and drops the
    /// rest, so `-p habilis-network` still runs the `blob` feature pass and
    /// `-p habilis-network-util` runs neither that nor any wasm pass.
    #[arg(short = 'p', long = "package", value_name = "CRATE")]
    packages: Vec<String>,
    /// Only the crates that the diff touches, the crates that depend on them, and `tasks`.
    /// Cargo still builds the whole workspace, which compiles only what the diff made stale,
    /// and the task runs the tests of those crates.
    ///
    /// The diff is the one against the merge base with `--base`, plus the staged, unstaged
    /// and untracked files. A Rust file below `crates/` selects its crate. Markdown, `LICENSE`,
    /// `docs/`, `scripts/`, `.changeset/` and the `TypeScript` half (`packages/`, its root
    /// files and the `TypeScript` examples) select nothing, but for the word list that the
    /// protocol crate includes. Each other file selects the whole workspace.
    #[arg(long, conflicts_with = "packages")]
    changed: bool,
    /// What [`Packages::Named`] carries. [`Self::with_features`] reads it from cargo.
    #[arg(skip)]
    features: Vec<String>,
    /// The commit that `--changed` compares with, through the merge base with `HEAD`. A recent
    /// green commit gives a shorter loop on a long branch.
    #[arg(long, value_name = "REF", requires = "changed")]
    base: Option<String>,
}

impl Scope {
    pub(crate) fn packages(&self) -> &[String] {
        &self.packages
    }

    /// The scope with the crates that `--changed` selected. It stays a `--changed` scope, so
    /// that cargo does not build these crates alone.
    fn of_selected(&self, names: Vec<String>) -> Self {
        Self {
            packages: names,
            ..self.clone()
        }
    }

    /// Whether cargo builds less than the whole workspace, so that a test file can compile empty.
    pub(crate) fn builds_less(&self) -> bool {
        matches!(self.selection(), Packages::Named { .. })
    }

    pub(crate) fn selection(&self) -> Packages<'_> {
        match (self.packages.is_empty(), self.changed) {
            (true, _) => Packages::Workspace,
            (false, true) => Packages::Changed(&self.packages),
            (false, false) => Packages::Named {
                crates: &self.packages,
                features: &self.features,
            },
        }
    }

    /// The scope of `-p` with these crates.
    #[cfg(test)]
    pub(crate) fn of_named(names: &[&str]) -> Self {
        Self::default().of_selected(names.iter().map(|&name| name.to_owned()).collect())
    }

    /// The scope of `--changed` that selected these crates.
    #[cfg(test)]
    pub(crate) fn of_changed_selecting(names: &[&str]) -> Self {
        Self::of_changed().of_selected(names.iter().map(|&name| name.to_owned()).collect())
    }

    /// The scope of `--changed` with no `--base`.
    #[cfg(test)]
    pub(crate) fn of_changed() -> Self {
        Self {
            changed: true,
            ..Self::default()
        }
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
        match self.selection() {
            Packages::Workspace | Packages::Changed(_) => vec!["--workspace".to_owned()],
            Packages::Named { .. } => self.package_flags(),
        }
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
        let members = selection_members(&metadata(sh)?);
        let files = changed_files(sh, self.base())?;
        match Selection::of(&members, &files) {
            Selection::Workspace => {
                output::status(
                    "Changed",
                    &format!(
                        "{} files; one that is not a Rust file of a crate: the whole workspace",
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
                Ok(Some(self.of_selected(names)))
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

    /// The scope with the features that a `-p` run passes to its rows. Only a task that builds
    /// calls it: cargo needs the sources of each dependency to name them.
    pub(crate) fn with_features(mut self, sh: &Shell) -> Result<Self, Box<dyn error::Error>> {
        if !self.changed && !self.packages.is_empty() {
            self.features = features_of(&workspace_tree(sh)?, &self.packages)?;
        }
        Ok(self)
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
                .map_or_default(|rel| rel.to_string_lossy().replace('\\', "/"));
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

/// A `git` command that reads the repository of its folder. `GIT_DIR` and its kind, which a
/// git hook sets, win over the folder, and the run is then narrow or empty with no error.
pub(crate) fn git(sh: &Shell) -> Cmd<'_> {
    let mut command = cmd!(sh, "git");
    for (name, _) in env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GIT_") {
            command = command.env_remove(name);
        }
    }
    command
}

/// The merge base of `HEAD` with `reference`: the commit that `--changed` diffs against.
pub(crate) fn merge_base(sh: &Shell, reference: &str) -> Result<String, Box<dyn error::Error>> {
    let base = git(sh)
        .args(["merge-base", "HEAD", reference])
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
    let tracked = git(sh)
        .args(["diff", "--name-only", "--no-renames", "-z", base])
        .quiet()
        .read()?;
    let untracked = git(sh)
        .args(["ls-files", "--others", "--exclude-standard", "-z"])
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
    let mut diff = git(sh)
        .args(["diff", "--src-prefix=a/", "--dst-prefix=b/", &base])
        .quiet()
        .read()?;
    let untracked = git(sh)
        .args(["ls-files", "--others", "--exclude-standard", "-z"])
        .quiet()
        .read()?;
    for file in untracked.split('\0').filter(|path| !path.is_empty()) {
        // `--no-index` exits with 1 when the two differ, which a new file always does.
        let output = git(sh)
            .args(["diff", "--no-index", "--src-prefix=a/", "--dst-prefix=b/"])
            .args(["--", "/dev/null", file])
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

/// 1 line for each member, `name version (path)|features`, with the features that a build of the
/// whole workspace gives it. `cargo metadata` does not say this: it also counts other targets.
fn workspace_tree(sh: &Shell) -> Result<String, xshell::Error> {
    let format = "{p}|{f}";
    cmd!(
        sh,
        "cargo tree --workspace -e normal,build,dev --depth 0 --prefix none --format {format}"
    )
    .quiet()
    .read()
}

/// The features of the named crates in `tree`, as `--features` takes them.
fn features_of(tree: &str, names: &[String]) -> Result<Vec<String>, String> {
    let mut features = Vec::new();
    for name in names {
        let (_, list) = tree
            .lines()
            .filter(|line| line.split(' ').next() == Some(name))
            .find_map(|line| line.rsplit_once('|'))
            .ok_or_else(|| format!("cargo tree has no line for {name}"))?;
        features.extend(
            list.split(',')
                .filter(|feature| !feature.is_empty())
                .map(|feature| format!("{name}/{feature}")),
        );
    }
    Ok(features)
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::{env, fs, process};

    use xshell::Shell;

    use super::{
        Packages, Scope, changed_files, diff_text, features_of, selection_members, workspace_tree,
    };
    use crate::selection::{Member, Selection, owner};
    use crate::util::{metadata, repo_root};

    /// The markers of a read of another file. Each is split, so that the guard does not take
    /// this list for a read.
    const READS: [&str; 5] = [
        concat!("include_str", "!"),
        concat!("include_bytes", "!"),
        concat!("include", "!"),
        concat!("#[", "path"),
        concat!("CARGO_MANIFEST", "_DIR\""),
    ];

    /// The text of the read that starts `text`: the brackets of a macro or an attribute, or the
    /// rest of the statement.
    fn read_expression<'a>(marker: &str, text: &'a str) -> &'a str {
        if marker == READS[4] {
            return text.split(';').next().unwrap_or(text);
        }
        let mut depth = 0_u32;
        for (at, next) in text.char_indices() {
            match next {
                '(' | '[' | '{' => depth += 1,
                ')' | ']' | '}' if depth <= 1 => return &text[..at],
                ')' | ']' | '}' => depth -= 1,
                _ => {}
            }
        }
        text
    }

    /// The paths, from the workspace root, that the source `file` of the crate in `dir` reads.
    /// `None` for a macro or an attribute with no string literal.
    fn targets(dir: &str, file: &str, text: &str) -> Vec<Option<String>> {
        let folder = file.rsplit_once('/').map_or("", |(folder, _)| folder);
        let mut found = Vec::new();
        for marker in READS {
            for (at, _) in text.match_indices(marker) {
                let read = read_expression(marker, &text[at + marker.len()..]);
                let from_crate = marker == READS[4] || read.contains(READS[4]);
                // A `join` chain takes one part per literal, `concat!` glues them.
                let glue = if read.contains(".join(") { "/" } else { "" };
                let literal = read
                    .split('"')
                    .skip(1)
                    .step_by(2)
                    .filter(|part| !READS[4].starts_with(part) || part.is_empty())
                    .collect::<Vec<_>>()
                    .join(glue);
                if literal.is_empty() {
                    // The folder of the crate alone is no read.
                    if marker != READS[4] {
                        found.push(None);
                    }
                    continue;
                }
                let base = if from_crate { dir } else { folder };
                let mut parts: Vec<&str> = Vec::new();
                for part in base.split('/').chain(literal.split('/')) {
                    match part {
                        ".." => drop(parts.pop()),
                        "" | "." => {}
                        name => parts.push(name),
                    }
                }
                found.push(Some(parts.join("/")));
            }
        }
        found
    }

    /// Whether a change of `target` alone leaves out the crate that reads it.
    fn is_missed(members: &[Member], reader: &str, target: &str) -> bool {
        match Selection::of(members, &[target.to_owned()]) {
            Selection::Workspace => false,
            Selection::Crates(names) => !names.iter().any(|name| name == reader),
            Selection::Nothing => true,
        }
    }

    /// The reads of `file` that the path rule cannot be right about.
    fn faults(members: &[Member], reader: &Member, file: &str, text: &str) -> Vec<String> {
        targets(&reader.dir, file, text)
            .into_iter()
            .filter_map(|target| {
                let Some(target) = target else {
                    return Some(format!("{file} has a read with no string literal"));
                };
                // The guard does not scan a source file that no crate folder holds.
                let unscanned = Path::new(&target)
                    .extension()
                    .is_some_and(|extension| extension == "rs")
                    && owner(members, &target).is_none();
                (unscanned || is_missed(members, &reader.name, &target))
                    .then(|| format!("{file} reads {target}"))
            })
            .collect()
    }

    fn rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).expect("a source folder") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                if !path.ends_with("target") && !path.ends_with("node_modules") {
                    rust_files(&path, found);
                }
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                found.push(path);
            }
        }
    }

    /// The path rule of `--changed` does not read the sources. So no crate may read a file that
    /// the rule would not run it for.
    #[test]
    fn no_crate_reads_a_file_whose_change_leaves_it_out() {
        let _guard = ::habilis_network_test_tracing::init();
        let sh = Shell::new().expect("a shell");
        sh.change_dir(repo_root());
        let data = metadata(&sh).expect("cargo metadata runs");
        let members = selection_members(&data);
        let mut missed = Vec::new();
        let mut reads = Vec::new();
        for member in &members {
            let mut files = Vec::new();
            rust_files(&repo_root().join(&member.dir), &mut files);
            for path in files {
                let file = path.strip_prefix(repo_root()).expect("below the root");
                let file = file.to_string_lossy();
                let text = fs::read_to_string(&path).expect("a source file");
                reads.extend(targets(&member.dir, &file, &text).into_iter().flatten());
                missed.extend(faults(&members, member, &file, &text));
            }
        }
        // A scan that finds nothing would also report no fault.
        assert!(
            reads
                .iter()
                .any(|read| read == "packages/habilis-network-api/src/wordlist.ts"),
            "the scan does not find the word list: {reads:#?}"
        );
        assert!(missed.is_empty(), "add a rule for these reads: {missed:#?}");
    }

    /// The guard itself: a read of a Markdown file after another attribute, and a path that
    /// `concat!` glues from the folder of the crate.
    #[test]
    fn the_guard_finds_a_read_that_the_rule_would_miss() {
        let _guard = ::habilis_network_test_tracing::init();
        let text = concat!(
            "#[cfg(test)]\nconst A: &str = include_str",
            "!(\"../README.md\");\nconst B: &str = include_str",
            "!(concat!(env!(\"CARGO_MANIFEST",
            "_DIR\"), \"/../../docs/wo\", \"rds.txt\"));"
        );
        let found = targets("crates/engine", "crates/engine/src/lib.rs", text);
        assert!(
            found.contains(&Some("crates/engine/README.md".to_owned())),
            "{found:?}"
        );
        assert!(
            found.contains(&Some("docs/words.txt".to_owned())),
            "{found:?}"
        );
    }

    /// Neither the path of a macro that the scan cannot read, nor a source file that no crate
    /// folder holds, can be followed.
    #[test]
    fn the_guard_refuses_a_read_that_it_cannot_follow() {
        let _guard = ::habilis_network_test_tracing::init();
        let engine = Member {
            name: "engine".to_owned(),
            dir: "crates/engine".to_owned(),
            dependencies: Vec::new(),
        };
        let members = [engine.clone()];
        for text in [
            concat!("include_str", "!(_path!());"),
            concat!("include", "!(\"../../../shared/table.rs\");"),
        ] {
            let found = faults(&members, &engine, "crates/engine/src/lib.rs", text);
            assert_eq!(found.len(), 1, "{text}: {found:?}");
        }
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let mut command = Command::new("git");
        // A git hook sets `GIT_DIR`, and git then writes to that repository, not to `dir`.
        for (name, _) in env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"GIT_") {
                command.env_remove(name);
            }
        }
        let output = command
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

    #[test]
    fn the_crates_of_a_changed_scope_are_not_the_names_of_a_person() {
        let _guard = ::habilis_network_test_tracing::init();
        let names = vec!["habilis-network-util".to_owned()];

        let resolved = Scope::of_changed().of_selected(names.clone());

        assert!(
            matches!(resolved.selection(), Packages::Changed(selected) if selected == names),
            "a `-p` selection would build the crates alone"
        );
    }

    #[test]
    fn only_the_names_of_a_person_narrow_the_flags_of_a_command() {
        let _guard = ::habilis_network_test_tracing::init();
        let names = vec!["habilis-network-util".to_owned()];
        let by_hand = Scope {
            packages: names.clone(),
            ..Scope::default()
        };

        assert_eq!(
            Scope::of_changed().of_selected(names).flags(),
            ["--workspace"]
        );
        assert_eq!(by_hand.flags(), ["-p", "habilis-network-util"]);
    }

    #[test]
    fn a_named_crate_gets_the_features_of_its_line_in_the_tree() {
        let _guard = ::habilis_network_test_tracing::init();
        let tree = "one v1.0.0 (/a)|default,x\n\ntwo v1.0.0 (/b)|\none-more v1.0.0 (/c)|y\n";
        let names = ["one".to_owned(), "two".to_owned()];

        assert_eq!(
            features_of(tree, &names).expect("both have a line"),
            ["one/default", "one/x"]
        );
        assert!(features_of(tree, &["three".to_owned()]).is_err());
    }

    #[test]
    fn the_tree_of_the_workspace_has_the_features_that_other_members_turn_on() {
        let _guard = ::habilis_network_test_tracing::init();
        let sh = Shell::new().expect("a shell");
        sh.change_dir(repo_root());
        let names = [
            "habilis-network".to_owned(),
            "habilis-network-iroh-webrtc-transport".to_owned(),
        ];

        let features = features_of(&workspace_tree(&sh).expect("cargo tree"), &names)
            .expect("both have a line");

        let has = |feature: &str| features.iter().any(|found| found == feature);
        assert!(has("habilis-network/iroh-test-utils"), "{features:?}");
        assert!(
            has("habilis-network-iroh-webrtc-transport/native"),
            "{features:?}"
        );
        assert!(
            !has("habilis-network-iroh-webrtc-transport/web"),
            "{features:?}"
        );
    }

    #[test]
    fn only_the_names_of_a_person_build_less_than_the_workspace() {
        let _guard = ::habilis_network_test_tracing::init();
        let names = vec!["habilis-network-util".to_owned()];
        let by_hand = Scope {
            packages: names.clone(),
            ..Scope::default()
        };

        assert!(by_hand.builds_less());
        assert!(!Scope::of_changed().of_selected(names).builds_less());
        assert!(!Scope::default().builds_less());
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
        let _guard = ::habilis_network_test_tracing::init();
        let dir = scratch_repository("changed");
        write(&dir, ".gitignore", "ignored\n");
        write(&dir, "renamed", "a text that the rename keeps\n");
        write(&dir, "deleted", "deleted\n");
        write(&dir, "committed", "one\n");
        // A person can have it: the diff then has no `b/` path for `--in-diff`.
        git(&dir, &["config", "diff.noprefix", "true"]);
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
        assert!(
            diff.contains("+++ b/committed\n"),
            "a tracked file has the path that `--in-diff` reads: {diff}"
        );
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
    fn an_untracked_file_that_starts_with_a_dash_is_a_path_in_the_diff() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = scratch_repository("dash");
        write(&dir, "committed", "one\n");
        commit(&dir, "base");
        write(&dir, "--notes", "dashes\n");
        let sh = Shell::new().expect("a shell");
        sh.change_dir(&dir);
        sh.set_var("GIT_CONFIG_GLOBAL", "/dev/null");

        let diff = diff_text(&sh, "base");
        fs::remove_dir_all(&dir).expect("the scratch folder goes away");

        let diff = diff.expect("git takes the name as a path");
        assert!(diff.contains("+++ b/--notes\n"), "the file is new: {diff}");
    }

    /// Each reader of this repository also runs as in a git hook of another repository.
    #[test]
    fn the_git_tests_leave_the_repository_of_git_dir_unchanged() {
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
            .env("GIT_WORK_TREE", &other)
            .output()
            .expect("the test program runs");
        let after = state(&other);
        fs::remove_dir_all(&other).expect("the scratch folder goes away");

        assert_eq!(
            after, before,
            "a git command of the test wrote to the repository of GIT_DIR"
        );
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(text.contains("1 passed"), "a reader did not pass: {text}");
    }
}
