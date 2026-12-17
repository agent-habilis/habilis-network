//! Blocking stream handles for a foreign caller: a node, the producers it
//! creates, and the readers it opens. Every handle holds the node's tokio
//! runtime, so they can be closed in any order.

use std::sync::Arc;
use std::time::Duration;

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
    /// Fill `buf` with the next bytes, waiting at most `timeout` for them.
    ///
    /// # Errors
    /// The producer refused or abandoned the stream, or the link was lost.
    pub(crate) fn read(&mut self, buffer: &mut [u8], timeout: Duration) -> Result<Read> {
        loop {
            match next_step(self.leftover.is_empty(), self.ended) {
                Step::Fetch => {
                    let reader = &mut self.reader;
                    // Inside `block_on`: the timer registers with the runtime's reactor
                    // when it is created, and there is none out here.
                    let next = self
                        .runtime
                        .block_on(async { time::timeout(timeout, reader.read()).await });
                    match next {
                        Err(_elapsed) => return Ok(Read::Timeout),
                        Ok(chunk) => match chunk? {
                            Some(chunk) => self.leftover = chunk,
                            None => self.ended = true,
                        },
                    }
                }
                Step::End => return Ok(Read::End),
                Step::Drain => {
                    let taken = self.leftover.len().min(buffer.len());
                    buffer[..taken].copy_from_slice(&self.leftover.split_to(taken));
                    return Ok(Read::Bytes(taken));
                }
            }
        }
    }
}

/// What a read does next, given whether the bytes kept from the last chunk are used up and whether the
/// producer has closed the stream.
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
/// fetched. A chunk with no bytes in it is fetched past, so it is never taken for the end.
fn next_step(leftover_is_empty: bool, ended: bool) -> Step {
    match (leftover_is_empty, ended) {
        (false, _) => Step::Drain,
        (true, true) => Step::End,
        (true, false) => Step::Fetch,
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
