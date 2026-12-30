/// <reference lib="webworker" />
// Sends on a `MessageChannel` port every 100 ms, with a blocking wait and no timer. A message that
// arrives shows that the page runs its tasks, whatever it does to its timers.
onmessage = ({ ports }) => {
  const port = ports[0]!
  const shared = new WebAssembly.Memory({ initial: 1, maximum: 1, shared: true })
  const cell = new Int32Array(shared.buffer)
  for (;;) {
    Atomics.wait(cell, 0, 0, 100)
    port.postMessage(null)
  }
}
