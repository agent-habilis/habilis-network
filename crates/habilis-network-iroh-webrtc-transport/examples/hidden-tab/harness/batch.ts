#!/usr/bin/env bun
// Every cell of the diagnosis, 2 windows at a time: bun harness/batch.ts --out out/name [--occlusion off]
//
// It holds the display awake while it runs.

import { spawn, spawnSync } from 'node:child_process'
import path from 'node:path'
import { parseArgs } from 'node:util'

const { values } = parseArgs({
  options: {
    out: { type: 'string', default: path.join(import.meta.dirname, '../out/batch') },
    occlusion: { type: 'string', default: 'default' },
  },
})

const queue: string[][] = []
const cell = (browser: string, variant: string, hidden: number, run: number, control = false) =>
  queue.push([
    ...['--browser', browser, '--variant', variant, '--hidden', String(hidden)],
    ...['--run', String(run), '--control', String(control)],
  ])

for (const run of [1, 2, 3]) {
  for (const browser of ['webkit', 'chrome']) {
    for (const variant of ['A', 'B']) cell(browser, variant, 60, run)
  }
}
for (const browser of ['webkit', 'chrome']) cell(browser, 'A', 60, 1, true)
for (const variant of ['A', 'B']) {
  for (const browser of ['webkit', 'chrome']) cell(browser, variant, 300, 1)
}

const awake = spawn('caffeinate', ['-d'], { stdio: 'ignore' })
const worker = async (slot: number) => {
  for (let next = queue.shift(); next; next = queue.shift()) {
    const flags = [...next, '--slot', String(slot), '--out', values.out!, '--occlusion', values.occlusion!]
    const run = Bun.spawn([process.execPath, path.join(import.meta.dirname, 'run.ts'), ...flags], {
      stdout: 'inherit',
      stderr: 'inherit',
    })
    await run.exited
  }
}
await Promise.all([worker(0), worker(1)])
awake.kill()
spawnSync('bun', [path.join(import.meta.dirname, 'analyze.ts'), values.out!], { stdio: 'inherit' })
