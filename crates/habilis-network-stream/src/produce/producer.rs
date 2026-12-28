//! One stream's writing end: the [`Producer`].

use std::sync::Arc;

use habilis_network::iroh::endpoint::{ApplicationClose, ConnectionError, StoppedError, VarInt};
use tokio::sync::oneshot;

use super::registry::{Link, Registry};
use crate::code;
use crate::error::StreamError;
use crate::hash::StreamHash;

/// One stream's writing end. It admits exactly one consumer.
///
/// Dropped without [`close`](Self::close), the stream is abandoned: a consumer
/// not yet attached is refused as unknown, and one already reading gets an
/// error instead of an end of stream.
///
/// # Examples
///
/// A producer writes bytes to its stream, and it closes the stream when it is done. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_stream::{StreamError, StreamNode, StreamOpts};
///
/// # async fn demo(node: &StreamNode) -> Result<(), StreamError> {
/// let mut producer = node.create().await;
/// let hash = producer.hash().encode();
/// producer.write(hash.as_bytes()).await?;
/// producer.close().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
#[must_use]
pub struct Producer {
    hash: StreamHash,
    // the producer shares the registry with the node
    registry: Arc<Registry>,
    attach: Option<oneshot::Receiver<Link>>,
    link: Option<Link>,
    closed: bool,
}

impl Producer {
    // the node and each producer share the registry
    pub(crate) fn new(hash: StreamHash, registry: Arc<Registry>) -> Self {
        let attach = registry.open(hash.id, hash.secret.clone());
        Self {
            hash,
            registry,
            attach: Some(attach),
            link: None,
            closed: false,
        }
    }

    /// The hash a consumer opens this stream with.
    #[must_use]
    pub fn hash(&self) -> &StreamHash {
        &self.hash
    }

    /// Wait until the consumer is admitted.
    ///
    /// # Errors
    /// # Errors
    /// [`StreamError::Closed`] when the stream is closed, or
    /// [`StreamError::NodeClosed`] when the node closed before a consumer arrived.
    pub async fn attached(&mut self) -> Result<(), StreamError> {
        if self.link.is_some() {
            return Ok(());
        }
        let attach = self.attach.as_mut().ok_or(StreamError::Closed)?;
        let link = attach.await.map_err(|_| StreamError::NodeClosed)?;
        self.attach = None;
        self.link = Some(link);
        Ok(())
    }

    /// Write `bytes`, waiting first for the consumer to attach and then for
    /// room: QUIC flow control paces the producer to the consumer.
    ///
    /// # Errors
    /// # Errors
    /// [`StreamError::NodeClosed`] or [`StreamError::Closed`] as for
    /// [`attached`](Self::attached), or [`StreamError::ConsumerGone`] when the consumer went away.
    pub async fn write(&mut self, bytes: &[u8]) -> Result<(), StreamError> {
        self.attached().await?;
        let link = self.link.as_mut().ok_or(StreamError::Closed)?;
        link.send
            .write_all(bytes)
            .await
            .map_err(|error| StreamError::ConsumerGone(error.into()))
    }

    /// End the stream: the consumer reads everything written, then the end of
    /// stream. Waits for a consumer if none has attached yet, so an empty
    /// stream still reaches one.
    ///
    /// It succeeds when the consumer acknowledged each byte and the end, or when its close says that it read them. The
    /// wait has no limit of its own: with a silent consumer, it lasts as long as the idle timeout of the connection.
    ///
    /// # Errors
    /// [`StreamError::NodeClosed`] or [`StreamError::Closed`] as for
    /// [`attached`](Self::attached), or [`StreamError::ConsumerGone`] when the consumer went away.
    pub async fn close(mut self) -> Result<(), StreamError> {
        self.attached().await?;
        let link = self.link.as_mut().ok_or(StreamError::Closed)?;
        link.send
            .finish()
            .map_err(|error| StreamError::ConsumerGone(error.into()))?;
        let end = link.send.stopped().await;
        link.connection.close(code::DONE.into(), code::DONE_REASON);
        self.closed = true;
        delivered(end)
    }
}

impl Producer {
    /// End the stream if a consumer has claimed it, as [`close`](Self::close)
    /// does; otherwise abandon it at once instead of waiting for one. A
    /// consumer that arrives later is refused as unknown.
    ///
    /// # Errors
    /// # Errors
    /// As [`close`](Self::close), once a consumer has claimed the stream.
    pub async fn close_or_abandon(self) -> Result<(), StreamError> {
        if self.link.is_none() && self.registry.forget_unless_claimed(&self.hash.id) {
            return Ok(());
        }
        self.close().await
    }
}

/// The end of the stream: a success if the consumer acknowledged each byte and the end, or if it closed with its end
/// mark. The mark can come without the last acknowledgment.
fn delivered(end: Result<Option<VarInt>, StoppedError>) -> Result<(), StreamError> {
    match end {
        Ok(None) => Ok(()),
        Ok(Some(code)) => Err(StreamError::ConsumerGone(
            format!("the consumer stopped the stream with code {code}").into(),
        )),
        Err(StoppedError::ConnectionLost(ConnectionError::ApplicationClosed(close)))
            if is_end_mark(&close) =>
        {
            Ok(())
        }
        Err(error) => Err(StreamError::ConsumerGone(error.into())),
    }
}

/// Whether a close of the consumer says that it read each byte and the end. Only
/// [`Reader::read`](crate::Reader::read) sends it. An [`ApplicationClose`] comes from the other side: the producer hears
/// its own close as [`ConnectionError::LocallyClosed`].
fn is_end_mark(close: &ApplicationClose) -> bool {
    close.error_code == code::DONE.into() && close.reason == code::DONE_REASON
}

#[cfg(test)]
mod tests;

impl Drop for Producer {
    fn drop(&mut self) {
        self.registry.forget(&self.hash.id);
        if self.closed {
            return;
        }
        // A link can wait in the hand-off when nothing polled `attached()`.
        // Dropped there, its send half finishes, and the consumer would read
        // an empty, cleanly ended stream instead of an abandoned one.
        let slot = self.attach.as_mut();
        let waiting = slot.and_then(|attach| attach.try_recv().ok());
        if let Some(link) = self.link.as_ref().or(waiting.as_ref()) {
            link.connection.close(code::ABANDONED.into(), b"abandoned");
        }
    }
}
