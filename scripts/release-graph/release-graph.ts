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

if (import.meta.main) {
  const argv = ["cargo", "tree", "--locked", "--workspace", "--edges", "normal", "--invert", "arbitrary", "--prefix", "none"];
  const tree = Bun.spawnSync(argv, { stderr: "inherit" });
  if (tree.exitCode !== 0) process.exit(tree.exitCode);
  const found = shipped(tree.stdout.toString());
  if (found.length > 0) {
    console.error(`These packages get \`arbitrary\` in a release build: ${found.join(", ")}`);
    process.exit(1);
  }
}
