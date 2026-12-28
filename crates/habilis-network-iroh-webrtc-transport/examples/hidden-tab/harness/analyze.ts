#!/usr/bin/env bun
// Read the runs under out/ (or the folder given) and print 1 table row per run, then the events of
// each run as offsets in seconds from the moment the page reported itself hidden.

import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'

type Stamp = [date: number, perf: number, ...rest: number[]]
interface Log {
  events: [number, number, string, string][]
  streams: Record<'timeout' | 'channel' | 'workerArrival' | 'datagram', Stamp[]>
  worker: Stamp[]
  userAgent: string
}

const out = process.argv[2] ?? path.join(import.meta.dirname, '../out')
const rows: string[] = []
const details: string[] = []

const secs = (ms: number) => (ms / 1000).toFixed(1)

// The count of entries while hidden, and the longest time with none, the 2 edges included.
function span(stamps: Stamp[], from: number, to: number): string {
  const inside = stamps.map((entry) => entry[0]).filter((at) => at >= from && at <= to)
  let longest = 0
  let last = from
  for (const at of [...inside, to]) {
    longest = Math.max(longest, at - last)
    last = at
  }
  return `${inside.length} / ${secs(longest)}`
}

for (const name of readdirSync(out).sort()) {
  const dir = path.join(out, name)
  if (!existsSync(path.join(dir, 'harness.json'))) continue
  const harness = JSON.parse(readFileSync(path.join(dir, 'harness.json'), 'utf8'))
  if (!existsSync(path.join(dir, 'page.json'))) {
    rows.push(`| ${name} | no page log: ${harness.failure} |`)
    continue
  }
  const log: Log = JSON.parse(readFileSync(path.join(dir, 'page.json'), 'utf8'))
  const visibility = log.events.filter((event) => event[2] === 'visibilitychange')
  let hidden = visibility.find((event) => event[3] === 'hidden')?.[0]
  let shown = visibility.find((event) => event[3] === 'visible' && event[0] > (hidden ?? 0))?.[0]
  if (harness.control || harness.noVisiblePhase) {
    // No visibility events to go by: the span that the harness hid the window for.
    hidden = harness.hide
    shown = harness.show
  }
  const lockChanged = harness.lockedAtStart !== harness.lockedAtEnd
  if (hidden === undefined || shown === undefined || (!harness.noVisiblePhase && log.events[0]?.[3] !== 'visible') || lockChanged) {
    const why = lockChanged ? 'the screen changed its lock' : 'no visible, hidden, visible sequence'
    rows.push(`| ${name} | does not count: ${why} |`)
    continue
  }
  const setup = `locked=${harness.lockedAtStart ?? '?'} occlusion=${harness.occlusion ?? '?'}${harness.noVisiblePhase ? ' no-visible-phase' : ''}${harness.askedForLog ? ' asked-for-log' : ''}`
  const at = (ms: number) => ((ms - hidden) / 1000).toFixed(1)

  const native: [number, string][] = []
  for (const line of readFileSync(path.join(dir, 'peer.log'), 'utf8').split('\n')) {
    const time = Date.parse(line.slice(0, 27))
    // The harness stops the browser and the peer after the page log, so later lines say nothing.
    if (Number.isNaN(time) || time > (harness.control ? shown - 500 : shown + (harness.afterShowSecs ?? 25) * 1000 - 1000)) continue
    const state = /State change \((.*)\): (\w+) -> (\w+)/.exec(line)
    const session = /webrtc session (closed|failed).*/.exec(line)
    const closed = /data connection closed reason=(.*)$/.exec(line)
    if (state) native.push([time, `ICE ${state[2]} -> ${state[3]} (${state[1]})`])
    else if (session) native.push([time, session[0]])
    else if (closed) native.push([time, `QUIC closed: ${closed[1]}`])
  }
  const ticks = [...readFileSync(path.join(dir, 'peer.log'), 'utf8').matchAll(/^(\S+Z).*tick .*received_since_last=(\d+)/gm)]
  const lastReceived = ticks
    .filter((tick) => Number(tick[2]) > 0 && Date.parse(tick[1]!) < shown)
    .at(-1)

  const pageClosed = log.events.find((event) => event[2] === 'closed')
  const nativeClosed = native.find(([, what]) => what.startsWith('QUIC closed'))
  const sessionEnd = native.find(([, what]) => what.startsWith('webrtc session'))
  const resumed = log.streams.datagram.some((entry) => entry[0] > shown + 10_000)
  // `performance.now` falls behind `Date.now` if the clock of the page stops.
  const drift = (stamp: Stamp) => stamp[0] - stamp[1]
  const before = log.streams.timeout.filter((stamp) => stamp[0] < hidden!).at(-1)
  const after = log.streams.timeout.find((stamp) => stamp[0] > shown!)

  rows.push(
    `| ${name} | ${setup} | ${secs(shown - hidden)} | ${span(log.streams.timeout, hidden, shown)} | ${span(log.streams.channel, hidden, shown)} | ${span(log.worker, hidden, shown)} | ${span(log.streams.workerArrival, hidden, shown)} | ${span(log.streams.datagram, hidden, shown)} | ${harness.control ? '-' : resumed ? 'yes' : 'no'} | ${pageClosed ? `${at(pageClosed[0])}: ${pageClosed[3]}` : 'open'} | ${nativeClosed ? `${at(nativeClosed[0])}: ${nativeClosed[1].slice(13)}` : 'open'} | ${sessionEnd ? at(sessionEnd[0]) : '-'} | ${lastReceived ? at(Date.parse(lastReceived[1]!)) : '-'} | ${after && before ? secs(drift(after) - drift(before)) : '-'} |`,
  )
  const timeline = [
    ...log.events.filter((event) => event[2] !== 'beat').map((event): [number, string] => [event[0], `page ${event[2]} ${event[3]}`]),
    ...native.map(([time, what]): [number, string] => [time, `native ${what}`]),
  ]
    .filter(([time]) => time >= hidden - 1000)
    .sort((left, right) => left[0] - right[0])
  details.push(
    `### ${name}\n${log.userAgent}\n` + timeline.map(([time, what]) => `${at(time).padStart(7)} ${what}`).join('\n'),
  )
}

console.log(
  '| run | setup | hidden s | page setTimeout n / max gap s | MessageChannel | worker own clock | worker ticks in page | datagrams in page | datagrams after return | page QUIC closed at | native QUIC closed at | native session end at | native last received at | clock drift s |',
)
console.log('|---'.repeat(14) + '|')
console.log(rows.join('\n'))
console.log('')
console.log(details.join('\n\n'))
