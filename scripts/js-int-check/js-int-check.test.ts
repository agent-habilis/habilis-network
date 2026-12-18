import { describe, expect, test } from "bun:test";
import { blanked, findProblems } from "./js-int-check.ts";

const problems = (text: string) => findProblems([{ path: "crates/demo/src/lib.rs", text }]);

describe("js-int-check", () => {
  test("a raw integer in a type that derives Serialize is a problem", () => {
    const found = problems(`#[derive(Debug, Serialize)]
pub struct Row {
    pub name: String,
    pub count: u64,
}
`);
    expect(found.map((p) => [p.line, p.owner, p.kind])).toEqual([[4, "Row", "raw"]]);
  });

  test("every raw integer name counts, also inside Option, Vec, a tuple and an array", () => {
    const found = problems(`#[derive(serde::Deserialize)]
struct Row {
    a: i64,
    b: u128,
    c: i128,
    d: usize,
    e: isize,
    f: Option<u64>,
    g: Vec<usize>,
    h: (u64, String),
    i: [i64; 4],
}
`);
    expect(found.map((p) => p.line)).toEqual([3, 4, 5, 6, 7, 8, 9, 10, 11]);
  });

  test("a type that derives neither Serialize nor Deserialize is left alone", () => {
    expect(problems("#[derive(Debug, Clone)]\nstruct Row { count: u64 }\n")).toEqual([]);
  });

  test("the types of the newtypes, smaller integers and a path such as u64::MAX are not raw", () => {
    const found = problems(`#[derive(Serialize)]
struct Row {
    a: JsUint,
    b: JsInt,
    c: u32,
    d: i32,
    e: f64,
    f: String,
    #[serde(default = "u64::default")]
    g: bool,
}
`);
    expect(found).toEqual([]);
  });

  test("an enum variant with a raw integer, in a tuple or with named fields, is found", () => {
    const found = problems(`#[derive(Serialize)]
enum Event {
    Quiet {
        secs: u64,
    },
    Count(usize),
    Idle,
}
`);
    expect(found.map((p) => p.line)).toEqual([4, 6]);
  });

  test("a tuple struct and a struct on one line are found", () => {
    const found = problems(`#[derive(Serialize)]
pub struct Epoch(pub u64);

#[derive(Serialize)]
struct Pair { left: u64 }
`);
    expect(found.map((p) => [p.owner, p.line])).toEqual([
      ["Epoch", 2],
      ["Pair", 5],
    ]);
  });

  test("the line above that says js-int with a reason allows the field, over attributes and docs too", () => {
    const found = problems(`#[derive(Serialize)]
struct Row {
    // js-int: a binary codec writes it, no JSON
    a: u64,
    // js-int: the bytes of a frame
    /// A doc line.
    #[serde(skip)]
    b: usize,
    c: u64,
}
`);
    expect(found.map((p) => [p.line, p.kind])).toEqual([[9, "raw"]]);
  });

  test("a js-int comment covers one field: the next one is still a problem", () => {
    const found = problems(`#[derive(Serialize)]
struct Row {
    // js-int: only this one
    a: u64,
    b: u64,
}
`);
    expect(found.map((p) => p.line)).toEqual([5]);
  });

  test("a js-int comment with no reason, and one on a field with no raw integer, are problems", () => {
    const found = problems(`#[derive(Serialize)]
struct Row {
    // js-int:
    a: u64,
    // js-int: left over from a migration
    b: JsUint,
}
`);
    expect(found.map((p) => [p.line, p.kind])).toEqual([
      [4, "reason"],
      [6, "stale"],
    ]);
  });

  test("a derive in cfg_attr, and a derive over several lines, count", () => {
    const found = problems(`#[cfg_attr(feature = "serde", derive(Serialize))]
struct A { n: u64 }

#[derive(
    Debug,
    Deserialize,
)]
struct B { n: i64 }
`);
    expect(found.map((p) => p.owner)).toEqual(["A", "B"]);
  });

  test("a field that serde skips never reaches JSON and needs no comment", () => {
    const found = problems(`#[derive(Serialize)]
struct Row {
    #[serde(skip)]
    a: u64,
    #[serde(skip_serializing, skip_deserializing)]
    b: usize,
    #[serde(skip_serializing)]
    c: u64,
    #[serde(rename = "d", skip)]
    d: i64,
}
`);
    expect(found.map((p) => p.line)).toEqual([8]);
  });

  test("a kani module and a test function hold no wire type, and a hand-written impl is out of scope", () => {
    const found = problems(`#[cfg(kani)]
mod proofs {
    #[derive(Serialize)]
    struct Probe { n: u64 }
}

struct Manual { n: u64 }
impl Serialize for Manual {}
`);
    expect(found).toEqual([]);
  });

  test("a test module holds no wire type", () => {
    const found = problems(`#[cfg(test)]
mod tests {
    #[derive(Serialize)]
    struct Probe { n: u64 }
}

#[derive(Serialize)]
struct Real { n: u64 }
`);
    expect(found.map((p) => p.owner)).toEqual(["Real"]);
  });

  test("a type name in a comment or a string is not a field", () => {
    const found = problems(`#[derive(Serialize)]
struct Row {
    /// The count is a u64 on the wire.
    a: String, // a u64 in a comment
    b: JsUint, /* and usize */
    c: &'static str, // "u64"
}
`);
    expect(found).toEqual([]);
  });

  test("blanked keeps the lines and hides comments, strings and chars", () => {
    expect(blanked('let a = "u64"; // u64\nlet b = \'{\'; /* usize */').map((line) => line.trimEnd())).toEqual([
      'let a = "   ";',
      "let b =    ;",
    ]);
  });
});
