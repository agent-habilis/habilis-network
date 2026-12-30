#!/usr/bin/env bun
// Runs the property tests, and fails when a command runs none: `cargo test` passes on a filter that
// matches no test.

const LIGHT_CYCLES = "crates/habilis-network-netplay/examples/light-cycles";

/** The `cargo test` commands of the properties, 1 for each package. The name of each property
 * starts with `prop_`. */
export const COMMANDS = [
  ...["protocol", "doc", "stream", "iroh-multihop-transport"].map((name) => [
    "-p", `habilis-network-${name}`, "--lib",
  ]),
  // A property behind a feature that is off does not compile, and the count of the command does not show it.
  ["-p", "habilis-network-iroh-webrtc-transport", "--features", "native", "--lib"],
  ["-p", "habilis-network", "--features", "blob", "--lib"],
  ["-p", "habilis-network-netplay", "--test", "convergence"],
  ["--manifest-path", `${LIGHT_CYCLES}/native/game/Cargo.toml`, "--lib"],
  ["--manifest-path", `${LIGHT_CYCLES}/web/wasm/Cargo.toml`, "--lib"],
].map((target) => ["cargo", "test", ...target, "prop_"]);

/** The tests that passed, over every test binary in the output of `cargo test`. */
export function passed(output: string): number {
  let count = 0;
  for (const [, tests] of output.matchAll(/^test result: ok\. (\d+) passed/gm)) count += Number(tests);
  return count;
}

if (import.meta.main) {
  for (const command of COMMANDS) {
    console.log(`$ ${command.join(" ")}`);
    const run = Bun.spawnSync(command, { stderr: "inherit" });
    const output = run.stdout.toString();
    console.log(output);
    if (run.exitCode !== 0) process.exit(run.exitCode);
    const count = passed(output);
    console.log(`property tests of this command: ${count}`);
    if (count === 0) {
      console.error("This command ran no property test.");
      process.exit(1);
    }
  }
}
