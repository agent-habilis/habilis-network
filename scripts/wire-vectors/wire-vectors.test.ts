import { describe, expect, test } from "bun:test";
import { addedLines, changedFixtures, tableProblems, unnamed } from "./wire-vectors.ts";

const FIXTURE = "crates/habilis-network-iroh-multihop-transport/wire-vectors/cell-forward2.hex";

describe("G1: an edited fixture is named", () => {
  test("a modified or deleted fixture is a change, an added one is not", () => {
    const status = [`M\t${FIXTURE}`, `D\tcrates/a/wire-vectors/b.json`, `A\tcrates/a/wire-vectors/new.json`, `M\tcrates/a/src/lib.rs`].join("\n");
    expect(changedFixtures(status)).toEqual([
      { status: "M", file: FIXTURE },
      { status: "D", file: "crates/a/wire-vectors/b.json" },
    ]);
  });

  test("a rename is a delete of the old fixture", () => {
    expect(changedFixtures(`R100\tcrates/a/wire-vectors/old.hex\tcrates/a/wire-vectors/new.hex`)).toEqual([
      { status: "D", file: "crates/a/wire-vectors/old.hex" },
    ]);
  });

  test("a change that no added line names is reported, and a line with the file name or the path clears it", () => {
    const changes = changedFixtures(`M\t${FIXTURE}`);
    expect(unnamed(changes, [])).toEqual(changes);
    expect(unnamed(changes, ["2026-12-18 cell-forward2.hex: a field was added"])).toEqual([]);
    expect(unnamed(changes, [`2026-12-18 ${FIXTURE}: why`])).toEqual([]);
    expect(unnamed(changes, ["2026-12-18 cell-forward3.hex: another file"])).toEqual(changes);
  });

  test("only the lines that a diff adds count", () => {
    const diff = ["--- a/WIRE-CHANGES.md", "+++ b/WIRE-CHANGES.md", "@@ -1 +1,2 @@", " old cell-forward2.hex", "+new line"].join("\n");
    expect(addedLines(diff)).toEqual(["new line"]);
  });
});

describe("G4: the table and the folder agree", () => {
  const table = [
    'include_str!("../wire-vectors/message-v18-left.json"),',
    'include_bytes!("../wire-vectors/cell-forward2.hex"),',
  ].join("\n");

  test("a fixture that no row names is an orphan", () => {
    expect(tableProblems(["message-v18-left.json", "cell-forward2.hex", "stray.json"], table)).toEqual({ orphans: ["stray.json"], dead: [] });
  });

  test("a row that names a missing file is dead", () => {
    expect(tableProblems(["message-v18-left.json"], table)).toEqual({ orphans: [], dead: ["cell-forward2.hex"] });
  });

  test("a folder and a table that agree have no problem", () => {
    expect(tableProblems(["cell-forward2.hex", "message-v18-left.json"], table)).toEqual({ orphans: [], dead: [] });
  });
});
