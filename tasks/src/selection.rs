//! Which workspace crates a diff touches: the pure half of `--changed`.
//!
//! Nothing here runs git or cargo. The caller hands in the members (from `cargo metadata`) and
//! the changed paths (from git), so the rules can be tested with literals.

use std::collections::BTreeSet;

/// A path at the workspace root, or a folder of it, that every crate builds with. A change there
/// selects the whole workspace.
const ROOT_FILES: &[&str] = &[
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    "clippy.toml",
    "rustfmt.toml",
    // The workflow runs the jobs of every task: a change to it can break the Kani job as much as a crate can.
    ".github/workflows/ci.yml",
];
const ROOT_DIRS: &[&str] = &[".cargo/", "tasks/"];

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
    /// A root-level or `tasks/` change: the whole workspace.
    Workspace,
    /// The changed crates and everything that depends on them, sorted by name.
    Crates(Vec<String>),
    /// No file belongs to a member.
    Nothing,
}

impl Selection {
    /// Map the changed paths (relative to the workspace root, `/`-separated) to a selection.
    pub(crate) fn of(members: &[Member], changed: &[String]) -> Self {
        if changed.iter().any(|path| is_root_path(path)) {
            return Self::Workspace;
        }
        let mut selected: BTreeSet<&str> = changed
            .iter()
            .filter_map(|path| owner(members, path))
            .collect();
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

fn is_root_path(path: &str) -> bool {
    ROOT_FILES.contains(&path) || ROOT_DIRS.iter().any(|dir| path.starts_with(dir))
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
        assert_eq!(selection, Selection::Nothing);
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

    #[test]
    fn files_that_no_member_holds_select_nothing() {
        let selection = Selection::of(
            &members(),
            &paths(&["README.md", "docs/a.md", "examples/x/src/main.rs"]),
        );
        assert_eq!(selection, Selection::Nothing);
        assert_eq!(Selection::of(&members(), &[]), Selection::Nothing);
    }
}
