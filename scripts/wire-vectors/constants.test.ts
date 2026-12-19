import { describe, expect, test } from "bun:test";
import { constantProblems, parseAllowlist, scanSource, withoutTestModules } from "./constants.ts";

describe("G3: what the scan reads as wire", () => {
  test("an ALPN, a transport id, a tag and a close code are consts that a table must name", () => {
    const source = [
      'pub(crate) const UNICAST_ALPN: &[u8] = b"habilis-mesh/unicast/2";',
      "pub const WEBRTC_TRANSPORT_ID: u64 = 0x5752_5443;",
      'pub const LOBBY_TAG: &str = "rb_lobby_2";',
      "/// Fetch stream close code: the request named no blob.",
      "pub(crate) const REFUSED: u32 = 1;",
      "/// A limit.",
      "pub const MAX_BYTES: usize = 5;",
    ].join("\n");
    expect(scanSource(source)).toEqual([
      { kind: "const", key: "UNICAST_ALPN" },
      { kind: "const", key: "WEBRTC_TRANSPORT_ID" },
      { kind: "const", key: "LOBBY_TAG" },
      { kind: "const", key: "REFUSED" },
    ]);
  });

  test("a label is a hit, unless it is the value of an ALPN, and a postcard call is a hit", () => {
    const source = [
      'const DOMAIN: &[u8] = b"habilis-mesh/msg";',
      'const FORWARD_ALPN: &[u8] = b"iroh-multihop/forward/2";',
      "let bytes = postcard::to_allocvec(cell)?;",
    ].join("\n");
    expect(scanSource(source)).toEqual([
      { kind: "const", key: "FORWARD_ALPN" },
      { kind: "label", key: "habilis-mesh/msg" },
      { kind: "postcard", key: "postcard::" },
    ]);
  });

  test("a test module and a comment hold no wire constant", () => {
    const source = [
      'const REAL_ALPN: &[u8] = b"habilis-mesh/real/1";',
      '// const COMMENT_ALPN: &[u8] = b"habilis-mesh/comment/1";',
      "#[cfg(test)]",
      "mod tests {",
      '    const HOLD_ALPN: &[u8] = b"habilis-mesh/test-hold/0";',
      '    fn f() { let _ = "}"; }',
      "}",
      "const AFTER_ALPN: &[u8] = b\"habilis-mesh/after/1\";",
    ].join("\n");
    expect(scanSource(source).map((hit) => hit.key)).toEqual(["REAL_ALPN", "AFTER_ALPN"]);
    expect(withoutTestModules(source)).not.toContain("HOLD_ALPN");
  });
});

describe("G3: a hit is named by a table or allowed", () => {
  const hits = [
    { kind: "const" as const, key: "UNICAST_ALPN" },
    { kind: "label" as const, key: "habilis-mesh/msg" },
  ];

  test("a table that names the const and the label clears them", () => {
    expect(constantProblems("a", hits, "UNICAST_ALPN and habilis-mesh/msg", [], [])).toEqual([]);
  });

  test("a hit that nothing names is a problem", () => {
    const problems = constantProblems("a", hits, "UNICAST_ALPN", [], []);
    expect(problems.map((problem) => problem.key)).toEqual(["habilis-mesh/msg"]);
  });

  test("a const is named as a word, not as part of another name", () => {
    const problems = constantProblems("a", [{ kind: "const", key: "ALPN" }], "UNICAST_ALPN", [], []);
    expect(problems).toHaveLength(1);
  });

  test("a line of the allowlist clears a hit, with a reason of the two forms", () => {
    const allowed = parseAllowlist("a\thabilis-mesh/msg\tpinned by msg.hex\na\tUNICAST_ALPN\tnot wire: a test\n");
    expect(constantProblems("a", hits, "", allowed, ["msg.hex"])).toEqual([]);
    expect(constantProblems("b", hits, "", allowed, ["msg.hex"])).toHaveLength(2);
  });

  test("a pinned-by fixture must exist, a reason must be one of the two forms, and a stale line is a problem", () => {
    const allowed = parseAllowlist("a\thabilis-mesh/msg\tpinned by gone.hex\na\tUNICAST_ALPN\twhatever\na\tOLD\tnot wire: old");
    const keys = constantProblems("a", hits, "", allowed, ["msg.hex"]).map((problem) => problem.problem);
    expect(keys.some((text) => text.includes("pinned by gone.hex"))).toBe(true);
    expect(keys.some((text) => text.includes("neither"))).toBe(true);
    expect(keys.some((text) => text.includes("no longer in the source"))).toBe(true);
  });

  test("a fixture of another crate is named as crate/fixture", () => {
    const allowed = parseAllowlist("a\thabilis-mesh/msg\tpinned by b/other.hex\n");
    const others = new Map([["b", ["other.hex"]]]);
    expect(constantProblems("a", [hits[1]!], "", allowed, [], others)).toEqual([]);
  });
});
