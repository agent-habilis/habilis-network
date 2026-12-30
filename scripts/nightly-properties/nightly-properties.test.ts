import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";

import { COMMANDS, passed } from "./nightly-properties";

const ROOT = join(import.meta.dir, "../..");
/** The crate of `Property` itself. Its tests are tests of the runner, not properties of a product. */
const RUNNER = "crates/habilis-network-property";

/** The folder of the crate that holds `source`, from the root of the repository. */
function crateOf(source: string): string {
  let folder = dirname(source);
  while (!existsSync(join(ROOT, folder, "Cargo.toml"))) folder = dirname(folder);
  return folder;
}

function cratesWithAProperty(): string[] {
  const sources = new Bun.Glob("{crates,tasks,examples}/**/*.rs").scanSync({ cwd: ROOT });
  const crates = new Set<string>();
  for (const source of sources) {
    if (source.includes("/target/")) continue;
    if (readFileSync(join(ROOT, source), "utf8").includes("Property::new(")) crates.add(crateOf(source));
  }
  crates.delete(RUNNER);
  return [...crates].sort();
}

test("the passed tests of each binary add up", () => {
  const output = "test result: ok. 9 passed; 0 failed;\nrunning 4 tests\ntest result: ok. 4 passed; 0 failed;\n";
  expect(passed(output)).toBe(13);
});

test("a filter that matches no test counts 0", () => {
  expect(passed("running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 14 filtered out\n")).toBe(0);
});

test("a nightly command names each crate that has a property", () => {
  const named = new Set(COMMANDS.flat());
  const crates = cratesWithAProperty();
  const missed = crates.filter((folder) => {
    const manifest = readFileSync(join(ROOT, folder, "Cargo.toml"), "utf8");
    const name = /^name = "(.+)"$/m.exec(manifest)?.[1] ?? "";
    return !named.has(name) && !named.has(`${folder}/Cargo.toml`);
  });
  expect(crates.length).toBeGreaterThan(0);
  expect(missed).toEqual([]);
});

test("a nightly command runs 1 package, so that a package with 0 tests is red", () => {
  const packages = COMMANDS.map((command) => command.filter((part) => part === "-p" || part === "--manifest-path"));
  expect(packages.map((flags) => flags.length)).toEqual(COMMANDS.map(() => 1));
});
