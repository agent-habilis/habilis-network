# hidden-tab

Why does a browser tab that is out of view lose its QUIC connection
([habilis-network#160](https://github.com/agent-habilis/habilis-network/issues/160))? This example is
the diagnosis: a page and a native peer with 1 QUIC connection that only a `WebRTC` data channel
carries. A relay is used to swap the JSEP offer and answer, and for nothing else.

## Decision

That the page stops is the browser's doing, and the library adds no keep-alive for it. This example
also showed connections that stayed open for good. In 60 s runs the cause was in the example's own
page, which let go of its link, not in a suspension. That this also explains the 5 min runs, where
the fault was first seen, is inferred (see *The missing close*).

- A page that was visible first: `WKWebView` stops the page and its worker about 244 s after it is
  hidden, until it is shown. The connection is then lost, also with a 5 min QUIC idle timeout.
  Chrome kept it, 6 of 6 at 60 s and 2 of 2 at 5 min. WebKit kept it 6 of 6 at 60 s and lost it 6 of
  6 at 5 min.
- A worker tick cannot help: the worker stops with the page.
- A longer QUIC idle timeout did not help (variant B): the native end ends the `WebRTC` session about
  33 s after the page stops. Longer ICE limits were not measured. Our judgement: longer limits would
  also keep the state of peers that are gone, and hide that they are dead.
- The application has to connect again. Whether `Connection::closed()` reports the loss after the stop
  at 244 s is not shown. The viewer of
  [agent-tunnel](https://github.com/agent-habilis/agent-tunnel) connected again in 6 of 6 runs, 2.6 to
  4.8 s after the window came back, with its content unchanged. In those runs `WebKit` had suspended
  the page 3 to 4 s after it was hidden, on a locked screen, so the page stayed `hidden` after the
  return. A reconnect after the stop at 244 s was not measured.

## Run it

It needs:

- macOS with the Xcode command line tools (`swiftc`), and Google Chrome.
- `bun`, and `llvm` from Homebrew.
- The `wasm-bindgen` command line tool in the version of `wasm-bindgen` in `page/Cargo.lock`.
- Network access to the public relay.

Run the commands from this folder. `bun harness/batch.ts --out out/name` runs every cell, 2 windows
at a time. Of the results below, the locked runs with the detection off came from `batch.ts`. All
other runs were started with `run.ts`, by hand or from a throwaway script.

```sh
bun build.ts
bun harness/run.ts --browser webkit --variant A --hidden 60 --run 1 --slot 0 --out out/first
bun harness/analyze.ts out/first
```

The screen must be unlocked and awake: with a locked screen no window has a visible phase.
Cells can run side by side with different `--slot` values (0 to 3).

| Variant | Page | Native peer |
|---|---|---|
| A | idle 10 s, keep-alive 2 s (agent-tunnel) | iroh's defaults: idle 30 s, keep-alive 5 s |
| B | idle 5 min, keep-alive 2 s | idle 5 min, keep-alive 5 s |

A run waits for a visible page that receives data, waits 10 s more, hides the window, shows it
again, and waits 25 s before the page hands its log over (`--after-show <seconds>` changes that).
The log also holds a beat each second: the UDP datagrams that the connection sent and received, its
round-trip time, and `close_reason()`. The beat sleeps with `n0_future`, the timer of the `QUIC`
connection. The harness never asks a hidden page
anything, but if a `WebKit` page has handed nothing over 60 s after the show, it asks for the log.

- **WebKit**: a floating `WKWebView` window, hidden with `orderOut`. It is not Safari.
- **Chrome**: a real window with its own temporary profile, hidden by a new tab in front, opened
  over the browser's debugging socket. The harness never attaches to the page.

`--occlusion off` is for a locked screen: Chrome then runs with
`--disable-backgrounding-occluded-windows`, and the `WebKit` view has its occlusion detection switched
off. The default leaves both as they are.

## What the page logs

Each entry has `Date.now()` and `performance.now()`. It stays in memory until the page is back.

- `setTimeout` every 100 ms, chained.
- A `MessageChannel` message every 100 ms, sent by a worker that blocks between 2 sends, so no timer
  paces it.
- A worker's own `setInterval` of 100 ms, by the worker's clock, and the time each tick reaches the
  page.
- A QUIC datagram per second from the native peer.
- `visibilitychange`, `freeze`, `resume`, `pagehide`, `pageshow`, the `RTCPeerConnection`
  `connectionState` and `iceConnectionState`, and the reason that the connection closed for.

The native peer logs ICE state changes, the end of the `WebRTC` session and its reason, the QUIC
close reason, and each second how many UDP datagrams arrived.

## Results

Measured on 2026-12-28, Chrome 159, the system WebKit, both ends on 1 Mac.

In the tables, a connection is **lost** when the page received no datagram from 10 s after the return
to the end of its log, and **kept** otherwise. A connection **stays open** when it was not closed to
the end of the log.

### Screen unlocked, default settings

The normal case: macOS 27.3.1, no switch on Chrome or WebKit, and the screen unlocked at the start and
the end of every run. Up to 4 test windows ran at once.

| Browser | Variant | Hidden | Runs | Connection after return | What stopped |
|---|---|---|---|---|---|
| Chrome | A and B | 60 s | 6 | kept, 6 of 6 | nothing: `setTimeout` at 1 Hz, datagrams at 1 Hz |
| Chrome | A and B | 5 min | 2 | kept, 2 of 2 | nothing: longest gap of datagrams 1.2 s |
| WebKit | A and B | 60 s | 6 | kept, 6 of 6 | nothing: `setTimeout` at 1 Hz, datagrams at 1 Hz |
| WebKit | A | 5 min | 3 | lost, 3 of 3 | page and worker stopped about 244 s after the hide, until shown |
| WebKit | B | 5 min | 3 | lost, 3 of 3 | page and worker stopped about 244 s after the hide, until shown |

In both controls (WebKit and Chrome, shown for 60 s) the connection stayed open.

The lost WebKit runs, in seconds after the page reports itself hidden:

| | A (QUIC idle 10 s) | B (QUIC idle 5 min) |
|---|---|---|
| The page and its worker stop | 244 | 244 |
| Last datagram in the page, last packet at the native end | 240, 241 (runs 2, 3) | 240, 241 |
| The native end: QUIC times out | 251 (runs 2, 3), 154 (run 1) | stays open |
| The native end: `WebRTC` session ends (ICE `Disconnected` + 10 s grace) | 277 to 278 | 276 to 277 |
| The page: QUIC close seen | run 1 only; runs 2 and 3 none within 25 s of the return | none |

At the return, the page's ICE state was `failed` (and the connection `closed`) in 3 of the 6 lost runs,
and `disconnected` in the other 3 (run 3 of A turned `disconnected` 5 s after the return).

- A worker does not keep the page alive: it stops with the page.
- A long QUIC idle timeout is not enough: the native end ends the `WebRTC` session about 33 s after
  the page stops.
- In the first pair of runs, side by side, page and worker also stalled once for about 15 s, from
  141 s to 156 s after the hide. That is longer than the 10 s idle timeout, so in run 1 of A the
  native end closed QUIC at 154 s. Run 1 of B went through it. Of the other runs, only run 1 of
  the 3 runs of *The missing close* had such a stall, and the cause is not known.

The one close that the page saw (A, run 1) came from the 15 s stall above, not from the stop at 244 s. So
after that stop the page saw no close in any run of A, up to 25 s after the return, where its log ends.
These runs used a page that did not keep its link, so this says nothing about `closed()` (see *The
missing close*).

### The missing close

3 more runs of A, with the beat and 180 s from the return to the end of the log, on macOS 27.3.1 with
the screen locked and `--occlusion restore`. They ran before 2 call chains in `page/src/link.rs`
were split, a change of style only.

| Run | After the return, for 180 s |
|---|---|
| 2 and 3 | the beat runs again; `close_reason()` stays empty; the sent and received datagram counts do not change; the round-trip time is 1 ms |
| 1 | not comparable: the connection closed at 40 s after the hide, see below |

In runs 2 and 3 the native end closed at 251 s. So:

- The connection was not closed: no close came late in those 180 s, and `close_reason()` showed none
  that `closed()` had failed to deliver.
- The idle timeout was not moved far out by a late acknowledgement: nothing arrived, and the
  round-trip time did not grow.
- It did not close and it sent nothing, although its idle timeout had passed and the `n0_future`
  sleep of the beat fired.

In runs 2 and 3 the page received nothing after 240 s (its datagram log, the connection's receive
count and the native end's count agree) and ran on to 244 s. In that time it sent 1 datagram, which
the native end did not get.

In run 1 the page stalled for 13 s, about 11 s after the hide, and saw `timed out` 40 s after the hide
(1 run, screen locked). So a close is delivered while the page runs, and a hidden page can lose its
connection well before 244 s, as with the 15 s stall above.

#### The cause: the page let go of its link

The page of these runs, and of every run before the code of the wake test was added, did not use its
`link` after the join. `WebKit` can then collect it. The finalizer that `wasm-bindgen` registers for it frees
the Rust value, which drops both endpoints without `close()`. A dropped endpoint refuses every send,
and `noq`'s connection driver returns on that error without ending the connection. A connection that
has another handle, as the one of the beat, then never reports a close. Measured: the finalizer ran,
the driver exited on the send error, and no close came. Read in the code: the free drops both
endpoints, a dropped endpoint refuses sends, and the driver returns without ending the connection. On
wasm the abort of iroh's runtime does nothing, so the driver lives on to meet the send error.
Natively it is cancelled.

Measured on 2026-12-30, `WKWebView`, variant A, 60 s, the screen locked, transparent windows that
reported the page `visible`, the page as it was before the code of the wake test, with logging added to
`noq` and a probe that notes the finalizer, batches of 4 that alternated between the 2 pages:

| Page | Connects | Stuck | Link finalized |
|---|---|---|---|
| as it was | 12 | 6 | 6, the same 6 |
| one statement more, which keeps `link` | 12 | 0 | 0 |

A connect is stuck when the beats go on, the sent datagram count does not move over the last 8 s, and
there is no close. In the 6 stuck connects the connection driver had exited on the send error. Headless
Chrome did not finalize the link in 24 connects, with garbage collection forced.

The 6 of 12 belongs to these conditions (logging in `noq`, the probe, transparent windows, a locked
screen) and is not the rate of the example: the same page kept its connection in the earlier 60 s
runs of this document, 6 of 6, 6 of 6 and 3 of 3. When `WebKit` collects the link is not shown.

That this is also why the connections of the runs above stayed open is an inference. 1 attempt to run
the 5 min test with both pages decided nothing: the 2 pages as they were never reached a visible page
with data, and the 2 that kept the link closed with `timed out` while still hidden, 30 to 35 s after
the hide.

### Screen locked, occlusion detection off

Earlier runs, on macOS 27.2.1. The page had a real visible phase, then was hidden. Chrome ran with
`--disable-backgrounding-occluded-windows`, WebKit with the view's occlusion detection switched off.

| Browser | Variant | Hidden | Runs | Connection after return | What stopped |
|---|---|---|---|---|---|
| Chrome | A and B | 60 s | 6 | kept, 6 of 6 | nothing: `setTimeout` at 1 Hz, datagrams at 1 Hz |
| Chrome | A and B | 5 min | 2 | kept, 2 of 2 | nothing |
| WebKit | A and B | 60 s | 6 | kept, 6 of 6 | nothing: `setTimeout` at 1 Hz, datagrams at 1 Hz |
| WebKit | A | 5 min | 1 | lost | page and worker stopped 244 s after the hide, until shown |
| WebKit | B | 5 min | 1 | lost | page and worker stopped 244 s after the hide, until shown |

In both controls (WebKit and Chrome, shown for 60 s) the timers ran at 10 Hz.

The 2 lost WebKit runs, in seconds after the hide:

| | A (QUIC idle 10 s) | B (QUIC idle 5 min) |
|---|---|---|
| The page and its worker stop | 244 | 244 |
| The native end: QUIC times out | 250 | stays open |
| The native end: ICE `Disconnected` | 267 | 267 |
| The native end: `WebRTC` session ends (10 s grace) | 277 | 276 to 277 |
| The page is shown: ICE `failed`, connection `closed` | 300 | 300 |

So in these runs:

- A worker does not keep the page alive: it stops with the page.
- A long QUIC idle timeout is not enough: the native end gives up on ICE about 33 s after the page
  stops, and ends the session.

### Screen locked, occlusion detection back on while hidden

`--occlusion restore`, WebKit, variant A: the switch is off while the window is shown and back on from
the hide, so the hidden phase is what WebKit does by itself.

| Hidden | Runs | Connection after return | What stopped |
|---|---|---|---|
| 60 s | 3 | kept, 3 of 3 | nothing: longest gap of `setTimeout` 1.2 s |
| 5 min | 1 | lost | page and worker stopped about 244 s after the hide: QUIC timed out at 251 s, the native session ended at 277 s |

With the detection at its default from the load on, the page is hidden from the start with a locked
screen. 4 of 4 runs never joined within 90 s (the native end timed out the JSEP round), so those runs
say nothing about a connection.

### The wake test

2 more runs of A with `--occlusion restore` and `--wake true`, on macOS 27.3.1, at commit
`6a4244a60` plus the wake code, which `d7540f5c6` then committed (both on the branch `feat-hidden-tab`). 20 s after the return the page sends
1 datagram, and 60 s after the return it closes the connection if it is still open.

It did not test what it was for. In both runs the connection closed with `timed out` at once when the
page ran again, so there was no stuck connection to wake. In both, datagrams reached the page until it
stopped, at 244 s, and it had sent nothing unanswered. The screen was unlocked
during the first of the 2, so that run does not count by the rule of the harness. It was unlocked from
the start to the end of the second.

In all runs with a beat or a datagram log, then:

| Last datagram in the page, page stops | After the return |
|---|---|
| 240 s, 244 s | no close as far as the log goes (A: unlocked runs 2 and 3, locked, restore, and runs 2 and 3 above) |
| 244 s, 244 s | closed at once (the 2 wake runs) |

So in all 6 stuck runs the page had received nothing for about 4 s when it stopped, and had data
unanswered: the counts show it in 2, and in the other 4 we infer it from the 2 s keep-alive. In the 2
runs that closed it had none. The 6 ran a page that did not keep its link, and the 2 ran one that did,
through the wake code. So we infer that this, and not the timing of the datagrams, is what tells them
apart (see *The cause* above).

### Which row of the issue's table

From the unlocked runs.

| Browser | 60 s hidden | 5 min hidden |
|---|---|---|
| Chrome | the connection survived | the connection survived (1 run per variant) |
| WebKit | the connection survived | the page ran nothing from about 244 s (3 runs per variant) |

The table of the issue names longer limits as the remedy for a page that runs nothing. For QUIC they
did not help (variant B).

### The 2 losses that opened the issue

The loss after a page was hidden for 28 to 36 s did **not** happen in any run here. For the 2 runs that
reported it, the macOS system log (`log show`, category `ProcessSuspension` of `com.apple.WebKit`)
shows that `WebKit` suspended the page of the probe 3 s after it was hidden, for 33 s and for 25 s.
Both are longer than the 10 s QUIC idle timeout.

The screen was locked, so the window of the probe was never visible. That this is why `WebKit`
suspended the page so early is an inference: no run shows a locked and an unlocked case side by side.
Another explanation fits too: other locked runs of the probe that kept the connection held `WebKit`'s
activity `Page updates its title`, and the suspended ones did not.

### Not measured

- Safari itself, iOS, a Mac that sleeps.
- A page hidden for between 60 s and 5 min, or for more than 5 min.
- Longer ICE limits.
- Chrome hidden for 5 min more than twice. The issue asks for 5 runs.
- A return to a lost connection with the screen unlocked.
- Both ends in hidden tabs, and a download in flight.
- A hidden browser tab in `WebKit` that is the **provider**. If it stops, it may stop serving every
  peer.
- Why `WebKit` stops a page after about 244 s.
- The 5 min test with a page that keeps its link, to a result. So it is not shown that `closed()`
  resolves in every run after the stop at 244 s.

The raw logs of a run are `page.json`, `peer.log` and `harness.json` under `out/`, which git ignores.
