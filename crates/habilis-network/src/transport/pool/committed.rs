//! A frame that the sender committed, and the end that it waits for.

use iroh::endpoint::{ReadToEndError, RecvStream};

use super::send_fault::{AfterCause, SendFault};
use super::uncommitted_stream::UncommittedStream;

/// The proof that a frame was committed. Only [`Committed::commit`] makes one, here, so no fault that the sender cannot be sure of is
/// built before the commit.
#[derive(Debug, Clone, Copy)]
pub(super) struct CommitToken(());

/// A frame whose stream the sender finished. The peer ends its side of the stream after it handed
/// the frame to its loop, so the end is the acknowledgement. Only [`OutgoingFrame::commit`] makes one.
///
/// [`OutgoingFrame::commit`]: super::outgoing_frame::OutgoingFrame::commit
#[derive(Debug)]
pub(super) struct Committed {
    held: RecvStream,
    token: CommitToken,
}

impl Committed {
    /// Finish `stream`, the commit, and hold the end that the peer ends after it handed the frame to its loop. The finish is the
    /// only way to a committed frame, so the token that it carries cannot be made without it.
    pub(super) fn commit(stream: UncommittedStream, held: RecvStream) -> Result<Self, SendFault> {
        stream.commit()?;
        Ok(Self {
            held,
            token: CommitToken(()),
        })
    }

    /// The fault of a send that failed after this commit: the only way to build one, so it is not certain.
    pub(super) fn fault(&self, cause: AfterCause) -> SendFault {
        SendFault::after(self.token, cause)
    }

    /// Wait for the end of the side of the peer. Bytes where the end should be are no end.
    pub(super) async fn delivered(&mut self) -> Result<(), ReadToEndError> {
        self.held.read_to_end(0).await.map(|_| ())
    }

    /// Stop reading: the sender gave up on the end.
    pub(super) fn stop(&mut self) {
        let _ = self.held.stop(0u32.into());
    }
}
