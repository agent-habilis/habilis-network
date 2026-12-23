#!/usr/bin/env bun
// JS-safe integers (G1). A struct or an enum that derives Serialize or Deserialize may not hold a field of type u64, i64,
// u128, i128, usize or isize (also inside Option, Vec, a tuple or an array), because JSON writes the value as a number
// that a JavaScript reader rounds above 2^53 - 1. The type is JsUint or JsInt (util::js_number), which refuses the
// value. A field that never reaches JSON (a binary codec, say) says so on the line above: `// js-int: <reason>`.
// A field with `#[serde(skip)]` (or both `skip_serializing` and `skip_deserializing`) never reaches JSON and needs no
// comment. A type with a hand-written `impl Serialize` is out of scope: only the derives are read.
// `js-int-check.test.ts` plants one case of each kind.
//
// Report mode (the default) prints the offending fields and exits 0, so the owners of the migration see what is left.
// `--strict` exits 1 when there is one.

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const RAW_INTEGER = /(?<![\w:])(?:u64|i64|u128|i128|usize|isize)\b(?!\s*::)/;
const ALLOW = /^\s*\/\/ js-int:(.*)$/;
const FIELD_LINE = /^\s*(?:pub(?:\([^)]*\))?\s+)?\w+\s*:|^\s*\w+\s*[({,]|^\s*pub\b/;

export type Problem = { file: string; line: number; owner: string; text: string; kind: "raw" | "stale" | "reason" };

// The text with its comments and the inside of its strings blanked, line for line, so that a brace or a type name in a
// comment or a string is not read as code. A char literal such as '{' is blanked too.
export function blanked(source: string): string[] {
  const out: string[] = [];
  let block = 0;
  for (const line of source.split("\n")) {
    let result = "";
    let inString = false;
    for (let i = 0; i < line.length; i++) {
      const rest = line.slice(i);
      if (block > 0) {
        if (rest.startsWith("*/")) {
          block--;
          i++;
        } else if (rest.startsWith("/*")) {
          block++;
          i++;
        }
        result += " ";
      } else if (inString) {
        if (line[i] === "\\") {
          i++;
          result += "  ";
        } else if (line[i] === '"') {
          inString = false;
          result += '"';
        } else result += " ";
      } else if (rest.startsWith("//")) {
        break;
      } else if (rest.startsWith("/*")) {
        block++;
        i++;
        result += "  ";
      } else if (/^'(?:\\.|[^'\\])'/.test(rest)) {
        const length = rest.match(/^'(?:\\.|[^'\\])'/)![0].length;
        result += " ".repeat(length);
        i += length - 1;
      } else if (line[i] === '"') {
        inString = true;
        result += '"';
      } else result += line[i];
    }
    out.push(result);
  }
  return out;
}

// The line index of the end of the item that opens at `start`: the closing brace of its body, or the semicolon of a tuple
// or unit struct.
function itemEnd(code: string[], start: number): number {
  let depth = 0;
  let opened = false;
  for (let i = start; i < code.length; i++) {
    for (const char of code[i]!) {
      if (char === "{" || char === "(") {
        depth++;
        opened = true;
      } else if (char === "}" || char === ")") {
        depth--;
      } else if (char === ";" && depth === 0) {
        return i;
      }
    }
    if (opened && depth === 0) {
      const next = code[i]!.trimEnd();
      // A tuple struct may carry a where clause or end its parenthesis before the semicolon.
      if (!/\)\s*$/.test(next) || /;\s*$/.test(next) || !/^\s*(?:pub(?:\([^)]*\))?\s+)?struct\b/.test(code[start]!)) return i;
    }
  }
  return code.length - 1;
}

// The attribute text above line `index`, from the nearest `#[` lines. An attribute may run over several lines.
function attributesAbove(code: string[], raw: string[], index: number): { text: string; top: number } {
  let i = index - 1;
  let text = "";
  for (;;) {
    while (i >= 0 && raw[i]!.trim() === "") i--;
    if (i < 0) break;
    const line = raw[i]!.trim();
    if (line.startsWith("///") || line.startsWith("//!")) {
      i--;
      continue;
    }
    if (/\]\s*$/.test(code[i]!)) {
      let start = i;
      while (start >= 0 && !/^\s*#\[/.test(code[start]!)) start--;
      if (start < 0) break;
      text += `${code.slice(start, i + 1).join(" ")} `;
      i = start - 1;
      continue;
    }
    break;
  }
  return { text, top: i };
}

// Whether the attributes of a field keep it out of JSON: `skip`, or `skip_serializing` with `skip_deserializing`.
function skipped(attributes: string): boolean {
  return /serde\([^\]]*\bskip\b/.test(attributes) || (/\bskip_serializing\b/.test(attributes) && /\bskip_deserializing\b/.test(attributes));
}

// The `// js-int:` comment above a line, reading up over attributes and doc lines, or null.
function allowAbove(raw: string[], code: string[], index: number): { reason: string } | null {
  let i = index - 1;
  for (;;) {
    while (i >= 0 && raw[i]!.trim() === "") i--;
    if (i < 0) return null;
    const line = raw[i]!;
    const allow = ALLOW.exec(line);
    if (allow) return { reason: allow[1]!.trim() };
    const trimmed = line.trim();
    if (trimmed.startsWith("///") || trimmed.startsWith("//!")) {
      i--;
      continue;
    }
    if (/\]\s*$/.test(code[i]!)) {
      let start = i;
      while (start >= 0 && !/^\s*#\[/.test(code[start]!)) start--;
      if (start < 0) return null;
      i = start - 1;
      continue;
    }
    return null;
  }
}

// The line ranges of `#[cfg(test)]` and `#[cfg(kani)]` items: a test module, a proof or a test function holds no wire type.
function testRanges(code: string[]): [number, number][] {
  const ranges: [number, number][] = [];
  for (let i = 0; i < code.length; i++) {
    if (!/^\s*#\[cfg\((?:test|kani)\)\]/.test(code[i]!)) continue;
    let item = i + 1;
    while (item < code.length && /^\s*#\[/.test(code[item]!)) item++;
    if (item < code.length) ranges.push([i, itemEnd(code, item)]);
  }
  return ranges;
}

export function findProblems(files: { path: string; text: string }[]): Problem[] {
  const out: Problem[] = [];
  for (const { path: file, text } of files) {
    const raw = text.split("\n");
    const code = blanked(text);
    const tests = testRanges(code);
    for (let i = 0; i < code.length; i++) {
      const decl = /^\s*(?:pub(?:\([^)]*\))?\s+)?(struct|enum)\s+(\w+)/.exec(code[i]!);
      if (!decl || tests.some(([from, to]) => i >= from && i <= to)) continue;
      const { text: attributes } = attributesAbove(code, raw, i);
      if (!/\b(?:Serialize|Deserialize)\b/.test(attributes)) continue;
      const end = itemEnd(code, i);
      const owner = decl[2]!;
      for (let line = i; line <= end; line++) {
        const body = code[line]!;
        const allow = allowAbove(raw, code, line === i ? i : line);
        if (RAW_INTEGER.test(body) && !/^\s*#\[/.test(body)) {
          if (skipped(`${attributesAbove(code, raw, line).text} ${line === i ? "" : body}`)) continue;
          // The declaration line itself holds the type only for a one-line or tuple item; its name is not a field.
          const field = line === i ? body.slice(decl[0].length) : body;
          if (!RAW_INTEGER.test(field)) continue;
          if (allow === null) out.push({ file, line: line + 1, owner, text: raw[line]!.trim(), kind: "raw" });
          else if (allow.reason === "") out.push({ file, line: line + 1, owner, text: raw[line]!.trim(), kind: "reason" });
        } else if (allow !== null && line > i && FIELD_LINE.test(body)) {
          // A js-int comment above a field that holds no raw integer says nothing true.
          out.push({ file, line: line + 1, owner, text: raw[line]!.trim(), kind: "stale" });
        }
      }
    }
  }
  return out;
}

const MESSAGE: Record<Problem["kind"], string> = {
  raw: "holds a raw integer in a type that is serialized: use JsUint or JsInt, or say `// js-int: <reason>` on the line above",
  reason: "has a `// js-int:` comment with no reason",
  stale: "has a `// js-int:` comment but holds no raw integer",
};

if (import.meta.main) {
  const strict = process.argv.includes("--strict");
  const listed = spawnSync("git", ["ls-files", "crates"], { cwd: ROOT, encoding: "utf8" })
    .stdout.split("\n")
    .filter((f) => f.endsWith(".rs") && !/(^|\/)(tests|benches)\//.test(f) && !f.endsWith("/proofs.rs"));
  const files = listed.map((p) => ({ path: p, text: readFileSync(path.join(ROOT, p), "utf8") }));
  const problems = findProblems(files);
  for (const problem of problems) {
    console.log(`js-int-check: ${problem.file}:${problem.line} ${problem.owner}: \`${problem.text}\` ${MESSAGE[problem.kind]}`);
  }
  const crates = new Map<string, number>();
  for (const problem of problems) {
    const crate = problem.file.split("/")[1] ?? problem.file;
    crates.set(crate, (crates.get(crate) ?? 0) + 1);
  }
  for (const [crate, count] of [...crates].sort()) console.log(`js-int-check: ${crate}: ${count}`);
  console.log(`js-int-check: ${problems.length} problem(s)${strict ? "" : " (report mode: exit 0; --strict fails)"}`);
  process.exit(strict && problems.length > 0 ? 1 : 0);
}
