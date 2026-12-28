#!/usr/bin/env bun
// 1 run of 1 cell: bun harness/run.ts --browser webkit --variant A --hidden 60 --run 1 --slot 0
//
// --occlusion off   preliminary runs with a locked screen: no window counts as covered
// --occlusion restore   WebKit: off while the window is shown, default while it is hidden
// --control true    the window stays shown for the whole time
//
// It starts its own native peer, web server and browser, hides the window for `--hidden` seconds,
// and writes page.json, peer.log and harness.json into out/<cell>/.

import { spawn, spawnSync, type ChildProcess } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { parseArgs } from 'node:util'

const root = path.join(import.meta.dirname, '..')
const { values } = parseArgs({
  options: {
    browser: { type: 'string', default: 'webkit' },
    variant: { type: 'string', default: 'A' },
    hidden: { type: 'string', default: '60' },
    run: { type: 'string', default: '1' },
    slot: { type: 'string', default: '0' },
    occlusion: { type: 'string', default: 'default' },
    control: { type: 'string', default: 'false' },
    'after-show': { type: 'string', default: '25' },
    wake: { type: 'string', default: 'false' },
    out: { type: 'string', default: path.join(root, 'out') },
  },
})
const browser = values.browser!
const variant = values.variant!
const hiddenSecs = Number(values.hidden)
const slot = Number(values.slot)
const occlusion = values.occlusion!
const control = values.control === 'true'
const afterShowSecs = Number(values['after-show'])
const wake = values.wake === 'true'
const cell = `${browser}-${variant}-${hiddenSecs}s${control ? '-control' : ''}-run${values.run}`
const dir = path.join(values.out!, cell)
mkdirSync(dir, { recursive: true })

// Variant A is agent-tunnel: a 10 s idle timeout and a 2 s keep-alive in the page, and the native
// defaults. Variant B is a 5 min idle timeout on both ends.
const page = variant === 'A' ? { idle: 10_000, keepAlive: 2000 } : { idle: 300_000, keepAlive: 2000 }
const peerArgs = variant === 'A' ? [] : ['--idle-secs', '300']

const screenLocked = () =>
  spawnSync('ioreg', ['-n', 'Root', '-d1'], { encoding: 'utf8' }).stdout.includes(
    '"CGSSessionScreenIsLocked"=Yes',
  )
const marks: Record<string, number | string | boolean> = {
  cell,
  hiddenSecs,
  afterShowSecs,
  wake,
  occlusion,
  control,
  lockedAtStart: screenLocked(),
}
// WebKit counts every window of a locked screen as covered: with its occlusion detection on, the page
// is hidden from the load on.
const noVisiblePhase = browser === 'webkit' && occlusion === 'default' && marks.lockedAtStart === true
marks.noVisiblePhase = noVisiblePhase
const children: ChildProcess[] = []
const cleanup: (() => void)[] = []

const deferred = <T>() => Promise.withResolvers<T>()
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
const within = <T>(ms: number, what: string, promise: Promise<T>): Promise<T> =>
  Promise.race([
    promise,
    sleep(ms).then(() => {
      throw new Error(`no ${what} within ${ms} ms`)
    }),
  ])

function startPeer(): Promise<{ id: string; relay: string }> {
  const binary = path.join(root, 'target/release/hidden-tab-peer')
  const peer = spawn(binary, peerArgs, { stdio: ['pipe', 'pipe', 'pipe'] })
  children.push(peer)
  const log: Buffer[] = []
  peer.stderr!.on('data', (chunk) => log.push(chunk))
  cleanup.push(() => writeFileSync(path.join(dir, 'peer.log'), Buffer.concat(log)))
  const ticket = deferred<{ id: string; relay: string }>()
  peer.stdout!.on('data', (chunk) => {
    const found = /ticket (\S+) (\S+)/.exec(String(chunk))
    if (found) ticket.resolve({ id: found[1]!, relay: found[2]! })
  })
  return within(30_000, 'ticket', ticket.promise)
}

const ready = deferred<void>()
const logged = deferred<string>()
const server = Bun.serve({
  port: 0,
  async fetch(request) {
    const { pathname } = new URL(request.url)
    if (pathname === '/ready') {
      ready.resolve()
      return new Response('ok')
    }
    if (pathname === '/log') {
      logged.resolve(await request.text())
      return new Response('ok')
    }
    const relative = pathname === '/' ? 'index.html' : pathname.slice(1)
    const base = relative.startsWith('pkg/')
      ? 'page/dist'
      : relative.endsWith('.js')
        ? 'web/dist'
        : 'web'
    const file = Bun.file(path.join(root, base, relative.replace(/^pkg\//, '')))
    return (await file.exists()) ? new Response(file) : new Response('no', { status: 404 })
  },
})

interface Window {
  hide(): Promise<void>
  show(): Promise<void>
  dump?(): Promise<void>
}

function webkit(url: string): Window {
  const app = path.join(root, 'out/window.app')
  const binary = path.join(app, 'Contents/MacOS/window')
  if (!existsSync(binary)) throw new Error('run `bun build.ts` first')
  const column = slot % 4
  // Longer than the whole run, so that the window never quits under it.
  const lifetime = String(hiddenSecs + afterShowSecs + 300)
  const child = spawn(binary, [url, String(20 + column * 440), '40', occlusion, lifetime], {
    stdio: ['pipe', 'pipe', 'inherit'],
  })
  children.push(child)
  const say = (line: string) => {
    child.stdin!.write(`${line}\n`)
    return within(
      5000,
      `reply to ${line}`,
      new Promise<void>((resolve) => child.stdout!.once('data', () => resolve())),
    )
  }
  return { hide: () => say('hide'), show: () => say('show'), dump: () => say('dump') }
}

async function chrome(url: string): Promise<Window> {
  const profile = mkdtempSync(path.join(tmpdir(), 'hidden-tab-chrome-'))
  const child = spawn(
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    [
      `--user-data-dir=${profile}`,
      '--no-first-run',
      '--no-default-browser-check',
      '--use-mock-keychain',
      '--remote-debugging-port=0',
      // With the switch, no other window hides the page, not a locked screen either. A tab in
      // front still hides it, which is how the harness hides it.
      ...(occlusion === 'off' ? ['--disable-backgrounding-occluded-windows'] : []),
      `--window-position=${20 + (slot % 4) * 440},420`,
      '--window-size=420,340',
      url,
    ],
    { stdio: 'ignore' },
  )
  children.push(child)
  cleanup.push(() => rmSync(profile, { recursive: true, force: true, maxRetries: 5 }))
  const active = path.join(profile, 'DevToolsActivePort')
  for (let waited = 0; !existsSync(active); waited += 100) {
    if (waited > 15_000) throw new Error('Chrome gave no debugging port')
    await sleep(100)
  }
  const [port, socketPath] = readFileSync(active, 'utf8').split('\n')
  marks.chromeVersion = spawnSync(
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    ['--version'],
    { encoding: 'utf8' },
  ).stdout.trim()
  // The browser target only: the harness never attaches to the page.
  const socket = new WebSocket(`ws://127.0.0.1:${port}${socketPath}`)
  await new Promise((resolve, reject) => {
    socket.onopen = resolve
    socket.onerror = reject
  })
  let id = 0
  const call = (method: string, params: object) => {
    const mine = ++id
    socket.send(JSON.stringify({ id: mine, method, params }))
    return within(
      5000,
      method,
      new Promise<{ targetId?: string }>((resolve) => {
        const listen = (event: MessageEvent) => {
          const reply = JSON.parse(String(event.data))
          if (reply.id !== mine) return
          socket.removeEventListener('message', listen)
          resolve(reply.result ?? {})
        }
        socket.addEventListener('message', listen)
      }),
    )
  }
  let front = ''
  return {
    hide: async () => {
      front = (await call('Target.createTarget', { url: 'about:blank' })).targetId!
    },
    show: async () => {
      await call('Target.closeTarget', { targetId: front })
    },
  }
}

// An interrupted run must leave no peer, no window and no browser behind, for these 3 signals. A run
// that is killed harder leaves Chrome and its profile: the peer and the window quit when their stdin
// closes.
for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP'] as const) {
  process.on(signal, () => {
    for (const child of children) child.kill('SIGKILL')
    for (const step of cleanup) step()
    process.exit(1)
  })
}

let failure: unknown
try {
  const ticket = await startPeer()
  const hash = new URLSearchParams({
    id: ticket.id,
    relay: ticket.relay,
    idle: String(page.idle),
    keepAlive: String(page.keepAlive),
    afterShow: String(afterShowSecs * 1000),
    ...(wake ? { wake: '1' } : {}),
    // In a control run the page is never hidden, and without a visible phase it never comes back to
    // view, so it hands its log over after this time.
    ...(control ? { handOver: String((10 + hiddenSecs) * 1000) } : {}),
    ...(noVisiblePhase ? { anyVisibility: '1', handOver: String((30 + hiddenSecs) * 1000) } : {}),
  })
  const url = `http://localhost:${server.port}/#${hash}`
  const window = browser === 'webkit' ? webkit(url) : await chrome(url)
  await within(90_000, 'visible page with data', ready.promise)
  marks.ready = Date.now()
  await sleep(10_000)
  marks.hide = Date.now()
  if (!control) await window.hide()
  await sleep(hiddenSecs * 1000)
  marks.show = Date.now()
  if (!control) await window.show()
  const late = sleep((afterShowSecs + 35) * 1000).then(async () => {
    if (marks.failure !== undefined || !window.dump) return
    marks.askedForLog = Date.now()
    await window.dump()
  })
  writeFileSync(path.join(dir, 'page.json'), await within((afterShowSecs + 65) * 1000, 'page log', logged.promise))
  void late
} catch (error) {
  failure = error
  marks.failure = String(error)
} finally {
  for (const child of children) child.kill('SIGINT')
  await sleep(1500)
  for (const child of children) child.kill('SIGKILL')
  for (const step of cleanup) step()
  marks.lockedAtEnd = screenLocked()
  writeFileSync(path.join(dir, 'harness.json'), JSON.stringify(marks, null, 2))
  server.stop(true)
}
console.log(cell, failure ? `FAILED ${failure}` : 'done')
process.exit(failure ? 1 : 0)
