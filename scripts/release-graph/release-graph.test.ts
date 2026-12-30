import path from "node:path";
import { expect, test } from "bun:test";

import { shipped } from "./release-graph";

test("the runner alone is no fault", () => {
  expect(shipped("arbitrary v1.5.0\nhabilis-network-property v0.11.4 (/repo/crates/p)\n")).toEqual([]);
});

test("a package that ships is a fault, named one time", () => {
  const tree = "arbitrary v1.5.0\nhabilis-network-protocol v0.11.4\nhabilis-network v0.11.4\nhabilis-network-protocol v0.11.4 (*)\n";
  expect(shipped(tree)).toEqual(["habilis-network-protocol", "habilis-network"]);
});

test("empty output is no fault", () => {
  expect(shipped("")).toEqual([]);
});

test("the real command fails when a release build turns the fixtures on", () => {
  const script = path.join(import.meta.dir, "release-graph.ts");
  const argv = [process.execPath, script, "--features", "habilis-network-protocol/test-fixtures"];
  const run = Bun.spawnSync(argv, { cwd: path.join(import.meta.dir, "..", ".."), stderr: "pipe" });
  const errors = run.stderr.toString();
  expect(run.exitCode, errors).toBe(1);
  expect(errors).toContain("in a release build: habilis-network-protocol");
}, 60_000);
