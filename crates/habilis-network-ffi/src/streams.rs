//! Blocking stream handles for a foreign caller: a node, the producers it
//! creates, and the readers it opens. Every handle holds the node's tokio
//! runtime, so they can be closed in any order.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use habilis_network_stream::{Producer, Reader, StreamHash, StreamNode, StreamOpts};

use n0_future::time;
use tokio::runtime::{Builder, Runtime, Runtime as tokio_Runtime};
/// A stream node, driven synchronously from a foreign caller's thread.
#[derive(Clone)]
pub(crate) struct Streams {
    /// `None` after [`Streams::close`].
    node: Option<StreamNode>,
    /// Last in every handle here: fields drop in order, and what the handle
    /// holds must go while the runtime it needs still runs.
    runtime: Arc<tokio_Runtime>,
}

impl Streams {
    /// Stand up a node with `opts`.
    ///
    /// # Errors
    /// Invalid options, or an endpoint that fails to bind.
    pub(crate) fn bind(options: &StreamOpts) -> Result<Self> {
        let runtime = runtime()?;
        let node = runtime.block_on(StreamNode::bind(options))?;
        Ok(Self {
            // the readers and writers of the stream keep the runtime alive
            runtime: Arc::new(runtime),
            node: Some(node),
        })
    }

    /// Stand up a node that can reach the producer of `hash`.
    ///
    /// # Errors
    /// `hash` does not decode, or the endpoint fails to bind.
    pub(crate) fn bind_for(hash: &str) -> Result<Self> {
        let hash: StreamHash = hash.parse()?;
        let runtime = runtime()?;
        let node = runtime.block_on(StreamNode::bind_for(&hash))?;
        Ok(Self {
            // the readers and writers of the stream keep the runtime alive
            runtime: Arc::new(runtime),
            node: Some(node),
        })
    }

    /// Open a new stream for one consumer.
    ///
    /// # Errors
    /// The node is closed.
    pub(crate) fn create(&self) -> Result<Writer> {
        let producer = self.runtime.block_on(self.node()?.create());
        let hash = producer.hash().encode();
        Ok(Writer {
            runtime: Arc::clone(&self.runtime),
            producer: Some(producer),
            hash,
        })
    }

    /// Take the consumer slot of the stream behind `hash`.
    ///
    /// # Errors
    /// `hash` does not decode, the producer cannot be reached, or it refuses.
    pub(crate) fn open(&self, hash: &str) -> Result<ReadEnd> {
        let hash: StreamHash = hash.parse()?;
        let reader = self.runtime.block_on(self.node()?.open(&hash))?;
        Ok(ReadEnd {
            runtime: Arc::clone(&self.runtime),
            reader,
            leftover: Bytes::new(),
            ended: false,
        })
    }

    /// Shut the node down. Every stream still open is abandoned.
    pub(crate) fn close(&mut self) {
        if let Some(node) = self.node.take() {
            self.runtime.block_on(node.close());
        }
    }

    fn node(&self) -> Result<&StreamNode> {
        self.node.as_ref().context("this stream node is closed")
    }
}

/// A producer, driven synchronously.
pub(crate) struct Writer {
    /// `None` after [`Writer::close`].
    producer: Option<Producer>,
    hash: String,
    // the writer shares the runtime that its stream runs on
    runtime: Arc<tokio_Runtime>,
}

impl Writer {
    /// The hash the one consumer opens this stream with.
    #[must_use]
    pub(crate) fn hash(&self) -> &str {
        &self.hash
    }

    /// Write all of `bytes`. `Ok(false)` when no consumer attached within
    /// `timeout`: nothing was written. Once one has, the write runs to the
    /// end, paced by the consumer.
    ///
    /// # Errors
    /// The stream is closed, or the consumer went away.
    pub(crate) fn write(&mut self, bytes: &[u8], timeout: Duration) -> Result<bool> {
        let producer = self.producer.as_mut().context("this stream is closed")?;
        self.runtime.block_on(async {
            match time::timeout(timeout, producer.attached()).await {
                Err(_elapsed) => Ok(false),
                Ok(attached) => {
                    attached?;
                    producer.write(bytes).await?;
                    Ok(true)
                }
            }
        })
    }

    /// End the stream. With a consumer attached, it reads everything written
    /// and then the end of stream. With none, the stream is abandoned rather
    /// than waited on, and a later consumer is refused as unknown.
    ///
    /// # Errors
    /// The consumer went away before the end of stream reached it.
    pub(crate) fn close(&mut self) -> Result<()> {
        match self.producer.take() {
            Some(producer) => self
                .runtime
                .block_on(producer.close_or_abandon())
                .map_err(anyhow::Error::from),
            None => Ok(()),
        }
    }
}

/// What [`ReadEnd::read`] produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum Read {
    /// This many bytes are in the caller's buffer.
    Bytes(usize),
    /// Nothing arrived before the deadline.
    Timeout,
    /// The producer closed the stream; nothing more will come.
    End,
}

/// A reader, driven synchronously. Bytes that do not fit the caller's buffer
/// are kept for the next read, as `read(2)` does.
pub(crate) struct ReadEnd {
    reader: Reader,
    leftover: Bytes,
    ended: bool,
    // the reader shares the runtime that its stream runs on
    runtime: Arc<tokio_Runtime>,
}

impl ReadEnd {
    /// Fill `buf` with the next bytes, waiting at most `timeout` for them in all, however many chunks
    /// it takes to find one with bytes in it.
    ///
    /// # Errors
    /// The producer refused or abandoned the stream, or the link was lost.
    pub(crate) fn read(&mut self, buffer: &mut [u8], timeout: Duration) -> Result<Read> {
        let reader = &mut self.reader;
        let runtime = &self.runtime;
        read_with(
            &mut self.leftover,
            &mut self.ended,
            buffer,
            timeout,
            |remaining| {
                let began = Instant::now();
                // Inside `block_on`: the timer registers with the runtime's reactor
                // when it is created, and there is none out here.
                let next =
                    runtime.block_on(async { time::timeout(remaining, reader.read()).await });
                let fetched = match next {
                    Err(_elapsed) => Fetched::TimedOut,
                    Ok(chunk) => chunk?.map_or(Fetched::Closed, Fetched::Chunk),
                };
                Ok((fetched, began.elapsed()))
            },
        )
    }
}

/// What one wait for the next chunk gave.
#[derive(Debug)]
enum Fetched {
    /// A chunk, which can have no bytes in it.
    Chunk(Bytes),
    /// The producer closed the stream.
    Closed,
    /// Nothing came within the time given.
    TimedOut,
}

/// A read over the bytes kept from the last chunk, and a way to wait for the next, which says what it
/// found and how long it waited. The whole call waits at most `timeout`: a chunk with no bytes in it
/// is waited past, and what it took comes off what is left.
fn read_with<Failure>(
    leftover: &mut Bytes,
    ended: &mut bool,
    buffer: &mut [u8],
    timeout: Duration,
    mut fetch: impl FnMut(Duration) -> Result<(Fetched, Duration), Failure>,
) -> Result<Read, Failure> {
    let mut remaining = timeout;
    loop {
        match next_step(ReadState::of(leftover.len(), *ended)) {
            Step::Fetch => {
                let (fetched, spent) = fetch(remaining)?;
                remaining = remaining.saturating_sub(spent);
                match fetched {
                    Fetched::TimedOut => return Ok(Read::Timeout),
                    Fetched::Closed => *ended = true,
                    Fetched::Chunk(chunk) => {
                        *leftover = chunk;
                        if leftover.is_empty() && remaining.is_zero() {
                            return Ok(Read::Timeout);
                        }
                    }
                }
            }
            Step::End => return Ok(Read::End),
            Step::Drain => {
                let taken = leftover.len().min(buffer.len());
                buffer[..taken].copy_from_slice(&leftover.split_to(taken));
                return Ok(Read::Bytes(taken));
            }
        }
    }
}

/// Where a read stands between calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadState {
    /// Bytes kept from the last chunk wait to be handed over.
    HasBytes,
    /// Nothing is kept, and the stream is open.
    Waiting,
    /// Nothing is kept, and the stream is closed.
    Ended,
}

impl ReadState {
    /// The state of a read that keeps `kept` bytes, on a stream that is closed or not.
    fn of(kept: usize, ended: bool) -> Self {
        if kept > 0 {
            Self::HasBytes
        } else if ended {
            Self::Ended
        } else {
            Self::Waiting
        }
    }
}

/// What a read does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// Wait for the next chunk.
    Fetch,
    /// Hand over the kept bytes.
    Drain,
    /// Nothing is kept and nothing more will come.
    End,
}

/// The next step of a read: kept bytes go first, then the stream ends if it is closed, else more are
/// fetched. A chunk with no bytes in it leaves the read waiting, so it is never taken for the end.
fn next_step(state: ReadState) -> Step {
    match state {
        ReadState::HasBytes => Step::Drain,
        ReadState::Ended => Step::End,
        ReadState::Waiting => Step::Fetch,
    }
}

fn runtime() -> Result<Runtime> {
    Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building the stream runtime")
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;

    use super::{Fetched, Read, read_with};

    /// A producer that sends nothing but chunks with no bytes in them, each taking 400 ms to arrive: the call
    /// still ends at its own timeout, and does not wait a fresh timeout for each chunk.
    #[test]
    fn empty_chunks_do_not_hold_a_read_past_its_one_timeout() {
        let mut leftover = Bytes::new();
        let mut ended = false;
        let mut buffer = [0u8; 8];
        let mut fetches = 0usize;

        let outcome: Result<Read, ()> = read_with(
            &mut leftover,
            &mut ended,
            &mut buffer,
            Duration::from_secs(1),
            |_remaining| {
                fetches += 1;
                assert!(
                    fetches < 100,
                    "the read never ends: each chunk was given a new timeout"
                );
                Ok((Fetched::Chunk(Bytes::new()), Duration::from_millis(400)))
            },
        );

        assert!(
            matches!(outcome, Ok(Read::Timeout)),
            "the read times out: {outcome:?}"
        );
        assert_eq!(fetches, 3, "three chunks of 400 ms use up 1 s");
    }

    /// An empty chunk is waited past, not taken for the end of the stream, and the bytes after it are read.
    #[test]
    fn an_empty_chunk_is_not_the_end_and_the_bytes_after_it_are_read() {
        let mut leftover = Bytes::new();
        let mut ended = false;
        let mut buffer = [0u8; 8];
        let mut script = vec![
            Fetched::Chunk(Bytes::from_static(b"abc")),
            Fetched::Chunk(Bytes::new()),
        ];

        let outcome: Result<Read, ()> = read_with(
            &mut leftover,
            &mut ended,
            &mut buffer,
            Duration::from_secs(1),
            |_remaining| Ok((script.pop().unwrap_or(Fetched::Closed), Duration::ZERO)),
        );

        assert!(
            matches!(outcome, Ok(Read::Bytes(3))),
            "the bytes after the empty chunk come: {outcome:?}"
        );
        assert_eq!(
            &buffer[..3],
            b"abc",
            "and they are the bytes that were sent"
        );
    }

    /// Bytes that do not fit the buffer are kept for the next read, in order.
    #[test]
    fn bytes_that_do_not_fit_are_kept_in_order_for_the_next_read() {
        let mut leftover = Bytes::new();
        let mut ended = false;
        let mut script = vec![Fetched::Chunk(Bytes::from_static(b"abcdef"))];
        let mut first = [0u8; 4];
        let mut second = [0u8; 4];

        let one: Result<Read, ()> = read_with(
            &mut leftover,
            &mut ended,
            &mut first,
            Duration::from_secs(1),
            |_remaining| Ok((script.pop().unwrap_or(Fetched::Closed), Duration::ZERO)),
        );
        let two: Result<Read, ()> = read_with(
            &mut leftover,
            &mut ended,
            &mut second,
            Duration::from_secs(1),
            |_remaining| Ok((script.pop().unwrap_or(Fetched::Closed), Duration::ZERO)),
        );

        assert!(matches!(one, Ok(Read::Bytes(4))), "{one:?}");
        assert!(matches!(two, Ok(Read::Bytes(2))), "{two:?}");
        assert_eq!(&first, b"abcd", "the first read is the start");
        assert_eq!(&second[..2], b"ef", "the second read is the rest");
    }
}
