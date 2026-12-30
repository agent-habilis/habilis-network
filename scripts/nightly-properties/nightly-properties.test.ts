import { expect, test } from "bun:test";

import { passed } from "./nightly-properties";

test("the passed tests of each binary add up", () => {
  const output = "test result: ok. 9 passed; 0 failed;\nrunning 4 tests\ntest result: ok. 4 passed; 0 failed;\n";
  expect(passed(output)).toBe(13);
});

test("a filter that matches no test counts 0", () => {
  expect(passed("running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 14 filtered out\n")).toBe(0);
});
