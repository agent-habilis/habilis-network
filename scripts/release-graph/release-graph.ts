#!/usr/bin/env bun
// Fails when a package that ships depends on `arbitrary`, which makes values for tests only.

/** The packages that can depend on `arbitrary` with a normal dependency: none of them ships. */
const TEST_ONLY = new Set(["arbitrary", "derive_arbitrary", "habilis-network-property"]);

/** The packages of `cargo tree --prefix none` output that must not be in it. */
export function shipped(tree: string): string[] {
  const names = tree.split("\n").flatMap((line) => {
    const [name] = line.trim().split(" ");
    return name === undefined || name === "" || TEST_ONLY.has(name) ? [] : [name];
  });
  return [...new Set(names)];
}

/** The package and features of each release command of `tasks/src`. A new command adds a row. */
const RELEASES = [
  ["-p", "habilis-network-ffi"], // tasks/src/ffi.rs
  ["-p", "habilis-network-wasm"], // tasks/src/util/wasm.rs
];

if (import.meta.main) {
  // The arguments of this script go to the workspace check, for example `--features`.
  for (const selection of [["--workspace", ...process.argv.slice(2)], ...RELEASES]) {
    const graph = ["--edges", "normal", "--target", "all", "--prefix", "none"];
    // A release package without `arbitrary` has no `--invert` root, so its whole tree is read.
    const workspace = selection[0] === "--workspace";
    const argv = ["cargo", "tree", "--locked", ...selection, ...graph, ...(workspace ? ["--invert", "arbitrary"] : [])];
    const tree = Bun.spawnSync(argv, { stderr: "inherit" });
    if (tree.exitCode !== 0) process.exit(tree.exitCode);
    const output = tree.stdout.toString();
    const found = workspace ? shipped(output) : output.split("\n").filter((line) => line.startsWith("arbitrary "));
    if (found.length > 0) {
      console.error(`\`cargo tree ${selection.join(" ")}\` gets \`arbitrary\` in a release build: ${found.join(", ")}`);
      process.exit(1);
    }
  }
}
