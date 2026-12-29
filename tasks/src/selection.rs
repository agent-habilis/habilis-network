//! Which workspace crates a diff touches: the pure half of `--changed`.
//!
//! Nothing here runs git or cargo. The caller hands in the members (from `cargo metadata`) and
//! the changed paths (from git), so the rules can be tested with literals.

use std::collections::BTreeSet;
use std::path::Path;

/// Each file that a crate includes from outside of its folder, with that crate. A test of
/// `scope.rs` scans the sources, so an include that has no row fails the gate.
const INCLUDED_FILES: &[(&str, &str)] = &[(
    "packages/habilis-network-api/src/wordlist.ts",
    "habilis-network-protocol",
)];
/// Folders that no `cargo task` step reads, outside of every crate.
const UNREAD_DIRS: &[&str] = &[".changeset/", "docs/", "packages/", "scripts/"];
/// Root files that no `cargo task` step reads: the licence, and the setup of the `TypeScript` half.
const UNREAD_FILES: &[&str] = &["LICENSE", "bun.lock", "bunfig.toml", "package.json"];
/// The folder of the task runner. It defines what each step runs, so a change there is a change to
/// every crate.
const TASKS_DIR: &str = "tasks/";

/// One workspace member, as much of it as the selection needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Member {
    pub(crate) name: String,
    /// The folder of the crate, relative to the workspace root, without a trailing slash.
    pub(crate) dir: String,
    /// The names of the packages that this crate depends on, of any kind. Names outside the
    /// workspace are fine: they match no member.
    pub(crate) dependencies: Vec<String>,
}

/// What a diff asks the task to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Selection {
    /// A `tasks/` change, or a path that no rule knows: the whole workspace.
    Workspace,
    /// The changed crates and everything that depends on them, sorted by name.
    Crates(Vec<String>),
    /// No file that a step reads.
    Nothing,
}

impl Selection {
    /// Map the changed paths (relative to the workspace root, `/`-separated) to a selection.
    pub(crate) fn of(members: &[Member], changed: &[String]) -> Self {
        let mut selected: BTreeSet<&str> = BTreeSet::new();
        for path in changed {
            match owner(members, path).or_else(|| includer(path)) {
                _ if path.starts_with(TASKS_DIR) => return Self::Workspace,
                Some(name) => {
                    selected.insert(name);
                }
                None if is_unread(path) => {}
                None => return Self::Workspace,
            }
        }
        // Fixpoint over the reverse edges: a crate joins when it depends on one that is in.
        loop {
            let before = selected.len();
            for member in members {
                if member
                    .dependencies
                    .iter()
                    .any(|name| selected.contains(name.as_str()))
                {
                    selected.insert(&member.name);
                }
            }
            if selected.len() == before {
                break;
            }
        }
        if selected.is_empty() {
            return Self::Nothing;
        }
        Self::Crates(selected.into_iter().map(str::to_owned).collect())
    }
}

/// The crate that includes a file which its folder does not hold.
fn includer(path: &str) -> Option<&'static str> {
    INCLUDED_FILES
        .iter()
        .find(|(file, _)| *file == path)
        .map(|(_, name)| *name)
}

/// Whether no step reads the path. Only a path that no crate holds or includes is asked.
fn is_unread(path: &str) -> bool {
    let extension = Path::new(path).extension();
    extension.is_some_and(|extension| extension == "md")
        || UNREAD_FILES.contains(&path)
        || (path.starts_with("tsconfig") && extension.is_some_and(|extension| extension == "json"))
        || UNREAD_DIRS.iter().any(|dir| path.starts_with(dir))
}

/// The member whose folder holds the path. The longest folder wins, so a crate nested in another
/// owns its own files.
fn owner<'a>(members: &'a [Member], path: &str) -> Option<&'a str> {
    members
        .iter()
        .filter(|member| {
            path.strip_prefix(member.dir.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
        })
        .max_by_key(|member| member.dir.len())
        .map(|member| member.name.as_str())
}

#[cfg(test)]
mod tests {
    use super::{Member, Selection};

    fn member(name: &str, dir: &str, dependencies: &[&str]) -> Member {
        Member {
            name: name.to_owned(),
            dir: dir.to_owned(),
            dependencies: dependencies.iter().map(|dep| (*dep).to_owned()).collect(),
        }
    }

    /// util <- chunks <- engine <- app, plus an unrelated leaf and a crate nested in util.
    fn members() -> Vec<Member> {
        vec![
            member("util", "crates/util", &["serde"]),
            member("chunks", "crates/chunks", &["util"]),
            member("engine", "crates/engine", &["chunks", "tokio"]),
            member("app", "crates/app", &["engine"]),
            member("leaf", "crates/leaf", &[]),
            member("util-inner", "crates/util/inner", &[]),
        ]
    }

    fn paths(list: &[&str]) -> Vec<String> {
        list.iter().map(|path| (*path).to_owned()).collect()
    }

    fn crates(list: &[&str]) -> Selection {
        Selection::Crates(list.iter().map(|name| (*name).to_owned()).collect())
    }

    #[test]
    fn a_file_maps_to_the_member_that_holds_it() {
        let selection = Selection::of(&members(), &paths(&["crates/leaf/src/lib.rs"]));
        assert_eq!(selection, crates(&["leaf"]));
    }

    #[test]
    fn a_nested_crate_owns_its_own_files() {
        let selection = Selection::of(&members(), &paths(&["crates/util/inner/src/lib.rs"]));
        assert_eq!(selection, crates(&["util-inner"]));
    }

    #[test]
    fn a_folder_that_only_shares_a_name_prefix_is_not_the_member() {
        let selection = Selection::of(&members(), &paths(&["crates/utility/src/lib.rs"]));
        assert_eq!(selection, Selection::Workspace);
    }

    #[test]
    fn dependents_join_transitively() {
        let selection = Selection::of(&members(), &paths(&["crates/util/src/lib.rs"]));
        assert_eq!(selection, crates(&["app", "chunks", "engine", "util"]));
    }

    #[test]
    fn a_dependency_does_not_join_when_only_its_dependent_changes() {
        let selection = Selection::of(&members(), &paths(&["crates/chunks/src/lib.rs"]));
        assert_eq!(selection, crates(&["app", "chunks", "engine"]));
    }

    #[test]
    fn two_changes_union_and_a_crate_appears_once() {
        let selection = Selection::of(
            &members(),
            &paths(&["crates/leaf/a.rs", "crates/app/b.rs", "crates/app/c.rs"]),
        );
        assert_eq!(selection, crates(&["app", "leaf"]));
    }

    #[test]
    fn a_dependency_cycle_ends() {
        let cyclic = vec![member("a", "a", &["b"]), member("b", "b", &["a"])];
        let selection = Selection::of(&cyclic, &paths(&["a/src/lib.rs"]));
        assert_eq!(selection, crates(&["a", "b"]));
    }

    #[test]
    fn a_root_file_selects_the_workspace() {
        for root in [
            "Cargo.toml",
            "Cargo.lock",
            "rust-toolchain.toml",
            "clippy.toml",
            "rustfmt.toml",
            ".cargo/config.toml",
            ".github/workflows/ci.yml",
        ] {
            let selection = Selection::of(&members(), &paths(&["crates/leaf/a.rs", root]));
            assert_eq!(selection, Selection::Workspace, "{root}");
        }
    }

    #[test]
    fn the_task_runner_selects_the_workspace() {
        let selection = Selection::of(&members(), &paths(&["tasks/src/scope.rs"]));
        assert_eq!(selection, Selection::Workspace);
    }

    #[test]
    fn a_crate_manifest_is_not_a_root_file() {
        let selection = Selection::of(&members(), &paths(&["crates/leaf/Cargo.toml"]));
        assert_eq!(selection, crates(&["leaf"]));
    }

    /// A crate can include a file from any folder, so a path that no rule knows can be an input
    /// of any crate.
    #[test]
    fn a_path_that_no_rule_knows_selects_the_workspace() {
        for path in ["examples/x/src/main.rs", "a-new-root-file.toml"] {
            let selection = Selection::of(&members(), &paths(&[path]));
            assert_eq!(selection, Selection::Workspace, "{path}");
        }
    }

    #[test]
    fn files_that_no_step_reads_select_nothing() {
        let selection = Selection::of(
            &members(),
            &paths(&[
                "README.md",
                "docs/a.md",
                "scripts/a/a.ts",
                ".changeset/a.md",
                "LICENSE",
                "packages/habilis-network-api/src/index.ts",
                "package.json",
                "bun.lock",
                "bunfig.toml",
                "tsconfig.base.json",
            ]),
        );
        assert_eq!(selection, Selection::Nothing);
        assert_eq!(Selection::of(&members(), &[]), Selection::Nothing);
    }
}
