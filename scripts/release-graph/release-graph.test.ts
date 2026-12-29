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
