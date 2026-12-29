//! Which workspace crates a diff touches: the pure half of `--changed`.
//!
//! Nothing here runs git or cargo. The caller hands in the members (from `cargo metadata`) and
//! the changed paths (from git), so the rules can be tested with literals.

use std::collections::BTreeSet;
use std::path::Path;

/// Folders that no `cargo task` step reads, outside of every crate.
const UNREAD_DIRS: &[&str] = &[
    ".changeset/",
    "docs/",
    "examples/chat/bun-ffi/",
    "examples/chat/web/",
    "examples/tail/",
    "packages/",
    "scripts/",
];
/// A manifest selects the whole workspace: the `--workspace` rows unify the features of every
/// crate.
const MANIFEST: &str = "Cargo.toml";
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
    /// The paths outside `dir` that the sources of this crate read.
    /// `None` when a source names a read that the scan cannot resolve to a path below the root.
    pub(crate) reads: Option<Vec<String>>,
}

/// What a diff asks the task to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Selection {
    /// The whole workspace: a `tasks/` file, a manifest, a path outside every crate that is not
    /// known as unread, or a source whose reads the scan cannot resolve.
    Workspace,
    /// The changed crates, everything that depends on them and the task runner, sorted by name.
    Crates(Vec<String>),
    /// No file that a step reads.
    Nothing,
}

impl Selection {
    /// Map the changed paths (relative to the workspace root, `/`-separated) to a selection.
    pub(crate) fn of(members: &[Member], changed: &[String]) -> Self {
        let mut selected: BTreeSet<&str> = BTreeSet::new();
        if !changed.is_empty() && members.iter().any(|member| member.reads.is_none()) {
            return Self::Workspace;
        }
        for path in changed {
            let owner = owner(members, path);
            if path.starts_with(TASKS_DIR)
                || Path::new(path)
                    .file_name()
                    .is_some_and(|name| name == MANIFEST)
                || (owner.is_none() && !is_unread(path))
            {
                return Self::Workspace;
            }
            selected.extend(owner.into_iter().chain(readers(members, path)));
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
        // The guard tests of the task runner read the sources of the crates at run time.
        selected.extend(
            members
                .iter()
                .filter(|member| TASKS_DIR.strip_suffix('/') == Some(&member.dir))
                .map(|member| member.name.as_str()),
        );
        Self::Crates(selected.into_iter().map(str::to_owned).collect())
    }
}

/// The members whose sources read the path, which their folders do not hold. A read of a folder
/// covers each file in it.
fn readers<'a>(members: &'a [Member], path: &'a str) -> impl Iterator<Item = &'a str> {
    members
        .iter()
        .filter(move |member| member.reads.iter().flatten().any(|read| holds(read, path)))
        .map(|member| member.name.as_str())
}

/// Whether `path` is `root` or a file under it.
fn holds(root: &str, path: &str) -> bool {
    path.strip_prefix(root)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Whether no step reads the path, unless a crate includes it. Only a path that no crate folder
/// holds is asked.
fn is_unread(path: &str) -> bool {
    let extension = Path::new(path).extension();
    extension.is_some_and(|extension| extension == "md")
        || UNREAD_FILES.contains(&path)
        || (path.starts_with("tsconfig")
            && !path.contains('/')
            && extension.is_some_and(|extension| extension == "json"))
        || UNREAD_DIRS.iter().any(|dir| path.starts_with(dir))
}

/// The member whose folder holds the path. The longest folder wins, so a crate nested in another
/// owns its own files.
pub(crate) fn owner<'a>(members: &'a [Member], path: &str) -> Option<&'a str> {
    members
        .iter()
        .filter(|member| holds(&member.dir, path))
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
            reads: Some(Vec::new()),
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
    fn a_file_that_a_member_reads_selects_the_reader_and_the_owner() {
        let mut members = members();
        members.push(Member {
            reads: Some(paths(&["crates/leaf/words", "packages/words.ts"])),
            ..member("reader", "crates/reader", &[])
        });
        let inside = Selection::of(&members, &paths(&["crates/leaf/words/a.txt"]));
        assert_eq!(inside, crates(&["leaf", "reader"]));
        let outside = Selection::of(&members, &paths(&["packages/words.ts"]));
        assert_eq!(outside, crates(&["reader"]));
    }

    #[test]
    fn a_root_file_that_a_member_reads_still_selects_the_workspace() {
        let mut members = members();
        members.push(Member {
            reads: Some(paths(&[".github/workflows/ci.yml"])),
            ..member("reader", "crates/reader", &[])
        });
        let selection = Selection::of(&members, &paths(&[".github/workflows/ci.yml"]));
        assert_eq!(selection, Selection::Workspace);
    }

    #[test]
    fn a_member_with_an_unknown_read_selects_the_workspace() {
        let mut members = members();
        members.push(Member {
            reads: None,
            ..member("reader", "crates/reader", &[])
        });
        let selection = Selection::of(&members, &paths(&["crates/leaf/src/lib.rs"]));
        assert_eq!(selection, Selection::Workspace);
    }

    #[test]
    fn a_manifest_selects_the_workspace() {
        let selection = Selection::of(&members(), &paths(&["crates/leaf/Cargo.toml"]));
        assert_eq!(selection, Selection::Workspace);
    }

    #[test]
    fn the_typescript_examples_select_nothing() {
        let changed = paths(&[
            "examples/chat/web/src/chat.ts",
            "examples/chat/bun-ffi/src/main.ts",
            "examples/tail/tail.ts",
        ]);
        assert_eq!(Selection::of(&members(), &changed), Selection::Nothing);
    }

    #[test]
    fn a_crate_selection_holds_the_task_runner() {
        let mut members = members();
        members.push(member("tasks", "tasks", &[]));
        let selection = Selection::of(&members, &paths(&["crates/leaf/src/lib.rs"]));
        assert_eq!(selection, crates(&["leaf", "tasks"]));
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
        assert_eq!(
            Selection::of(&members(), &paths(&["tsconfig-tools/schema.json"])),
            Selection::Workspace,
            "only a tsconfig file of the root is unread"
        );
        assert_eq!(Selection::of(&members(), &[]), Selection::Nothing);
    }
}
