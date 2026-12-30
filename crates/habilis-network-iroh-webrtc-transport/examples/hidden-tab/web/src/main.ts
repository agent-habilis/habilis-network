// The log of the page. It stays in memory until the page is back in view, because a question from
// outside can wake a hidden page. Each entry is stamped with `Date.now()` and `performance.now()`.

type Stamp = [date: number, perf: number, ...rest: number[]]
interface Link {
  peerConnection(): RTCPeerConnection
  sendDatagram(): string
  closeReason(): string | undefined
  close(): void
}
interface Wasm {
  default(): Promise<unknown>
  join(
    id: string,
    relay: string,
    idleMs: number,
    keepAliveMs: number,
    onEvent: (kind: string, detail: string) => void,
  ): Promise<Link>
}

// The wasm glue is built next to the page, and the bundler leaves it alone.
const glue: string = './pkg/hidden_tab_page.js'
const wasm: Wasm = await import(glue)

const query = new URLSearchParams(location.hash.slice(1))
const stamp = (): [number, number] => [Date.now(), performance.now()]
const events: [number, number, string, string][] = []
const streams: Record<'timeout' | 'channel' | 'workerArrival' | 'datagram', Stamp[]> = {
  timeout: [],
  channel: [],
  workerArrival: [],
  datagram: [],
}
const status = document.querySelector('#status')!

const note = (kind: string, detail = '') => events.push([...stamp(), kind, detail])

const post = (route: string, body: unknown) =>
  fetch(route, { method: 'POST', body: JSON.stringify(body) })

const tickTimeout = () => {
  streams.timeout.push(stamp())
  setTimeout(tickTimeout, 100)
}

const worker = new Worker('./ticker.js')
let workerLog: (log: Stamp[]) => void
worker.onmessage = ({ data }) => {
  if (data.log) workerLog(data.log)
  else streams.workerArrival.push([...stamp(), data.tick[0]])
}

const channel = new MessageChannel()
channel.port1.onmessage = () => streams.channel.push(stamp())
new Worker('./pacer.js').postMessage(null, [channel.port2])

note('visibility', document.visibilityState)
for (const name of ['visibilitychange', 'freeze', 'resume', 'pagehide', 'pageshow']) {
  const target: EventTarget = name.startsWith('page') ? window : document
  target.addEventListener(name, () => note(name, document.visibilityState))
}
tickTimeout()

const onConnection = (kind: string, detail: string) => {
  if (kind === 'datagram') streams.datagram.push([...stamp(), Number(detail)])
  else note(kind, detail)
}

const watchStates = (connection: RTCPeerConnection) => {
  const states = () => `${connection.connectionState}/${connection.iceConnectionState}`
  for (const name of ['connectionstatechange', 'iceconnectionstatechange']) {
    connection.addEventListener(name, () => note(name, states()))
  }
  note('states', states())
}

const handOver = async () => {
  const own = new Promise<Stamp[]>((resolve) => (workerLog = resolve))
  worker.postMessage('log')
  await post('/log', { events, streams, worker: await own, userAgent: navigator.userAgent })
}

// For the harness, when a page that is never visible has not handed over on its own.
Object.assign(window, { handOver })

// With `wake` in the query: 20 s after the page is back, so that a stuck connection shows first, send
// 1 datagram. 60 s after it is back, close the connection if it is still open.
let link: Link | undefined
const wake = () => {
  setTimeout(() => {
    note('wake-send', `${link?.sendDatagram()} closed=${link?.closeReason() ?? 'no'}`)
  }, 20_000)
  setTimeout(() => {
    const reason = link?.closeReason()
    if (reason !== undefined) return note('wake-close', `not called, closed=${reason}`)
    link?.close()
    note('wake-close', `called, closed=${link?.closeReason() ?? 'no'}`)
  }, 60_000)
}

let wasHidden = false
document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'hidden') wasHidden = true
  else if (wasHidden) {
    wasHidden = false
    if (query.has('wake')) wake()
    setTimeout(handOver, Number(query.get('afterShow') ?? 25_000))
  }
})

await wasm.default()
link = await wasm.join(
  query.get('id')!,
  query.get('relay')!,
  Number(query.get('idle')),
  Number(query.get('keepAlive')),
  onConnection,
)
// The page keeps the link for its whole life. Once no code can reach it, WebKit can collect it, its
// finalizer drops both endpoints without closing them, and the connection then never reports a close.
Object.assign(window, { link })
note('joined')
watchStates(link.peerConnection())

let announced = false
const ready = setInterval(() => {
  status.textContent = `${document.visibilityState} datagrams=${streams.datagram.length}`
  const seen = document.visibilityState === 'visible' || query.has('anyVisibility')
  if (!announced && seen && streams.datagram.length >= 5) {
    announced = true
    void post('/ready', {})
    clearInterval(ready)
    if (query.has('handOver')) setTimeout(handOver, Number(query.get('handOver')))
  }
}, 500)
