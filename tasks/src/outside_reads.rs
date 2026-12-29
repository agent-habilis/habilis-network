//! The files that a source text names outside the folder of its crate. `--changed` needs them:
//! the diff of such a file must select the crate that reads it.

/// The macros whose first string is a path relative to the folder of the source file.
const INCLUDE_MACROS: &[&str] = &["include_str!(", "include_bytes!(", "include!("];
/// The attribute whose string is a path relative to the folder of the source file.
const PATH_ATTRIBUTE: &str = "#[path =";
/// The start of a path relative to the folder of the crate, as `concat!` takes it.
const MANIFEST_DIR: &str = "env!(\"CARGO_MANIFEST_DIR\"),";

/// The paths, relative to the workspace root, that the file `source` of the crate in `dir` names
/// outside of `dir`. `None` when the scan cannot say: a read whose path is not a literal, or one
/// that reaches the workspace root or above it.
pub(crate) fn outside_reads(source: &str, dir: &str, text: &str) -> Option<Vec<String>> {
    let folder = source.rsplit_once('/').map_or("", |(folder, _)| folder);
    let mut reads = Vec::new();
    for marker in INCLUDE_MACROS.iter().chain([&PATH_ATTRIBUTE]) {
        for argument in arguments(text, marker) {
            if let Some(literal) = literal(argument) {
                reads.push(resolve(folder, literal)?);
            } else if argument.starts_with(|first: char| first.is_ascii_alphabetic())
                && !starts_at_the_manifest(argument)
            {
                return None;
            }
        }
    }
    for literal in arguments(text, MANIFEST_DIR).filter_map(literal) {
        reads.push(resolve(dir, literal)?);
    }
    let inside = format!("{dir}/");
    reads.retain(|path| path != dir && !path.starts_with(&inside));
    Some(reads)
}

/// What follows each `marker`, across line breaks.
fn arguments<'a>(text: &'a str, marker: &str) -> impl Iterator<Item = &'a str> {
    text.split(marker).skip(1).map(str::trim_start)
}

/// The string literal that the text starts with.
fn literal(text: &str) -> Option<&str> {
    text.strip_prefix('"')
        .and_then(|rest| rest.split('"').next())
}

/// Whether the argument is a `concat!` from the folder of the crate, which the scan resolves.
fn starts_at_the_manifest(argument: &str) -> bool {
    argument
        .strip_prefix("concat!(")
        .is_some_and(|rest| rest.trim_start().starts_with(MANIFEST_DIR))
}

/// The path that `literal` names from `folder`. `None` at the root or above it.
fn resolve(folder: &str, literal: &str) -> Option<String> {
    let mut parts: Vec<&str> = Vec::new();
    for part in folder.split('/').chain(literal.split('/')) {
        match part {
            ".." => {
                parts.pop()?;
            }
            "" | "." => {}
            name => parts.push(name),
        }
    }
    (!parts.is_empty()).then(|| parts.join("/"))
}

#[cfg(test)]
mod tests {
    use super::outside_reads;

    fn reads(text: &str) -> Option<Vec<String>> {
        outside_reads("crates/engine/lib.rs", "crates/engine", text)
    }

    fn found(path: &str) -> Vec<String> {
        vec![path.to_owned()]
    }

    #[test]
    fn an_include_that_leaves_the_crate_is_read_outside() {
        let text = "include_str!(\"../../packages/api/words.ts\");";
        assert_eq!(reads(text), Some(found("packages/api/words.ts")));
    }

    #[test]
    fn an_include_on_two_lines_is_read_outside() {
        let text = "include_bytes!(\n    \"../other/key.bin\"\n);";
        assert_eq!(reads(text), Some(found("crates/other/key.bin")));
    }

    #[test]
    fn a_path_attribute_that_leaves_the_crate_is_read_outside() {
        let text = "#[path = \"../other/tests/cases.rs\"]\nmod cases;";
        assert_eq!(reads(text), Some(found("crates/other/tests/cases.rs")));
    }

    #[test]
    fn a_path_from_the_manifest_folder_is_read_outside() {
        let text = concat!(
            "include_str!",
            "(concat!(\n    env!(\"CARGO_MANIFEST_DIR\"),\n    \"/../../words\"\n));"
        );
        assert_eq!(reads(text), Some(found("words")));
    }

    #[test]
    fn a_path_inside_the_crate_is_not_read_outside() {
        let text = "include_str!(\"wire-vectors/a.hex\");\nconcat!(env!(\"CARGO_MANIFEST_DIR\"), \"/wire-vectors\")";
        assert_eq!(reads(text), Some(Vec::new()));
    }

    #[test]
    fn an_include_without_a_path_that_the_scan_knows_is_unknown() {
        for text in [
            // Split, so that the scan of this file does not see them.
            concat!("include!", "(concat!(env!(\"OUT_DIR\"), \"/table.rs\"));"),
            concat!("include_str!", "(the_path!());"),
        ] {
            assert_eq!(reads(text), None, "{text}");
        }
    }

    #[test]
    fn a_read_of_the_root_or_above_it_is_unknown() {
        for text in [
            "concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/../..\")",
            "include_str!(\"../../../outside.txt\");",
        ] {
            assert_eq!(reads(text), None, "{text}");
        }
    }
}
