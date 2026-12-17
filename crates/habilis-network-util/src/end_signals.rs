//! The signals that ask a program to end.

use std::task::Poll;
use std::{future, io};

use tokio::signal::unix::{Signal, SignalKind, signal};

use crate::process::ignores_signal;

/// A signal that asks the process to end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EndSignal {
    /// SIGINT, which Ctrl-C sends.
    Interrupt,
    /// SIGTERM, which `kill` sends.
    Terminate,
    /// SIGHUP, which a closed terminal or a parent that ends sends.
    Hangup,
    /// SIGQUIT, which Ctrl-\ sends.
    Quit,
}

impl EndSignal {
    fn kind(self) -> SignalKind {
        match self {
            Self::Interrupt => SignalKind::interrupt(),
            Self::Terminate => SignalKind::terminate(),
            Self::Hangup => SignalKind::hangup(),
            Self::Quit => SignalKind::quit(),
        }
    }

    /// 128 plus the number of the signal: the status that a shell reports for a process that the
    /// signal ended.
    #[must_use]
    pub fn exit_code(self) -> i32 {
        128 + self.kind().as_raw_value()
    }
}

/// The end signals of the process.
///
/// A signal that the process ignores at the start gets no handler, so `nohup` keeps its meaning.
/// A handler stays installed for the life of the process. So a program that takes 1 signal and then
/// does slow work must take the second one too, or only SIGKILL ends it.
///
/// SIGHUP can be the first signal and never a later one. A closed terminal can send it 2 times, from
/// the shell and from the system, and nobody waits there for the program to end at once.
///
/// # Examples
///
/// ```no_run
/// use habilis_network_util::end_signals::EndSignals;
///
/// # async fn run() -> std::io::Result<()> {
/// let mut signals = EndSignals::listen()?;
/// signals.recv().await;
/// tokio::spawn(async move { std::process::exit(signals.recv().await.exit_code()) });
/// // The graceful end of the program goes here.
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct EndSignals {
    streams: Vec<(EndSignal, Signal)>,
    gave_one: bool,
}

impl EndSignals {
    /// Registers the handlers before it returns, so a signal that comes after it is not lost.
    /// Call it inside a tokio runtime.
    ///
    /// # Errors
    /// A handler cannot be registered.
    pub fn listen() -> io::Result<Self> {
        let mut streams = Vec::new();
        for end in [
            EndSignal::Interrupt,
            EndSignal::Terminate,
            EndSignal::Hangup,
            EndSignal::Quit,
        ] {
            if !ignores_signal(end.kind().as_raw_value()) {
                streams.push((end, signal(end.kind())?));
            }
        }
        Ok(Self {
            streams,
            gave_one: false,
        })
    }

    /// The next end signal: the first call gives the first one, the next call gives the second one.
    /// The second one is never [`EndSignal::Hangup`]. It never returns when the process ignores all
    /// of the signals that it waits for. Cancel safe.
    pub async fn recv(&mut self) -> EndSignal {
        future::poll_fn(|context| {
            for (end, stream) in &mut self.streams {
                // A skipped hangup is read, and the stream is polled again, so that it has a waker.
                while stream.poll_recv(context) == Poll::Ready(Some(())) {
                    if !(self.gave_one && *end == EndSignal::Hangup) {
                        self.gave_one = true;
                        return Poll::Ready(*end);
                    }
                }
            }
            Poll::Pending
        })
        .await
    }
}
