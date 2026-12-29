//! The files that a source text names outside the folder of its crate. `--changed` needs them:
//! the diff of such a file must select the crate that reads it.

/// The macros whose first string is a path relative to the folder of the source file.
const INCLUDE_MACROS: &[&str] = &["include_str!(", "include_bytes!(", "include!("];
/// The attribute whose string is a path relative to the folder of the source file.
const PATH_ATTRIBUTE: &str = "#[path =";
/// The start of a path relative to the folder of the crate, as `concat!` takes it.
const MANIFEST_DIR: &str = "env!(\"CARGO_MANIFEST_DIR\"),";

/// The paths, relative to the workspace root, that the file `source` of the crate in `dir` names
/// outside of `dir`.
pub(crate) fn outside_reads(source: &str, dir: &str, text: &str) -> Vec<String> {
    let folder = source.rsplit_once('/').map_or("", |(folder, _)| folder);
    let from_file = INCLUDE_MACROS
        .iter()
        .chain([&PATH_ATTRIBUTE])
        .flat_map(|marker| literals(text, marker))
        .map(|literal| resolve(folder, literal));
    let from_crate = literals(text, MANIFEST_DIR)
        .into_iter()
        .map(|literal| resolve(dir, literal));
    let inside = format!("{dir}/");
    from_file
        .chain(from_crate)
        .filter(|path| path != dir && !path.starts_with(&inside))
        .collect()
}

/// The string literal that follows each `marker`, across line breaks.
fn literals<'a>(text: &'a str, marker: &str) -> Vec<&'a str> {
    text.split(marker)
        .skip(1)
        .filter_map(|rest| rest.trim_start().strip_prefix('"'))
        .filter_map(|rest| rest.split('"').next())
        .collect()
}

/// The path that `literal` names from `folder`.
fn resolve(folder: &str, literal: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for part in folder.split('/').chain(literal.split('/')) {
        match part {
            ".." => {
                parts.pop();
            }
            "" | "." => {}
            name => parts.push(name),
        }
    }
    parts.join("/")
}

#[cfg(test)]
mod tests {
    use super::outside_reads;

    fn reads(text: &str) -> Vec<String> {
        outside_reads("crates/engine/src/lib.rs", "crates/engine", text)
    }

    #[test]
    fn an_include_that_leaves_the_crate_is_read_outside() {
        let text = r#"const WORDS: &str = include_str!("../../../packages/api/words.ts");"#;
        assert_eq!(reads(text), ["packages/api/words.ts"]);
    }

    #[test]
    fn an_include_on_two_lines_is_read_outside() {
        let text = "const BYTES: &[u8] = include_bytes!(\n    \"../../other/key.bin\"\n);";
        assert_eq!(reads(text), ["crates/other/key.bin"]);
    }

    #[test]
    fn a_path_attribute_that_leaves_the_crate_is_read_outside() {
        let text = "#[path = \"../../other/tests/cases.rs\"]\nmod cases;";
        assert_eq!(reads(text), ["crates/other/tests/cases.rs"]);
    }

    #[test]
    fn a_path_from_the_manifest_folder_is_read_outside() {
        let text = "concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/../../wire-vectors\")";
        assert_eq!(reads(text), ["wire-vectors"]);
    }

    #[test]
    fn a_path_inside_the_crate_is_not_read_outside() {
        let text = concat!(
            "include_str!(\"../wire-vectors/a.hex\");\n",
            "concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/wire-vectors\")",
        );
        assert!(reads(text).is_empty(), "both paths stay in the crate");
    }
}
