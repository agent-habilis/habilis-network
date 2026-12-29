/// <reference lib="webworker" />
// A worker timer. It keeps its own log, so a tick that reaches the page late still has its own time.
const ticks: [number, number][] = []
setInterval(() => {
  const tick: [number, number] = [Date.now(), performance.now()]
  ticks.push(tick)
  postMessage({ tick })
}, 100)
onmessage = () => postMessage({ log: ticks })
