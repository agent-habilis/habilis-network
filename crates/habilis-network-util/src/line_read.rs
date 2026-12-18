//! Bounded line reads — cap a single `read_line` so no input can grow an
//! unbounded buffer (the "all I/O is bounded" invariant). Used for stdin
//! and the IPC socket.

use tokio::io::{self, AsyncBufRead, AsyncBufReadExt};

/// Outcome of [`read_bounded_line`].
///
/// # Examples
///
/// A read yields a line, the end of input, or a line that was too long.
///
/// ```
/// use habilis_network_util::line_read::LineRead;
///
/// let line = LineRead::Line("hello".to_owned());
/// assert!(matches!(line, LineRead::Line(ref text) if text == "hello"));
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum LineRead {
    /// Stream closed with nothing buffered.
    Eof,
    /// A complete line (trailing `\n` excluded), within the cap.
    Line(String),
    /// The line exceeded `max` bytes. It was drained through its newline
    /// so the stream stays aligned to the next line, then dropped.
    TooLong,
}

/// Read one `\n`-terminated line, accumulating at most `max` bytes. Uses
/// `fill_buf`/`consume`, so peak memory is `max` + one buffered chunk:
/// once `max` is reached before the newline, further bytes are consumed
/// and discarded until the newline, then `TooLong` is returned.
/// # Errors
/// Propagates the reader's I/O errors.
///
/// # Examples
///
/// It reads from an async input. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_util::line_read::read_bounded_line;
///
/// # async fn demo() -> std::io::Result<()> {
/// let mut reader = tokio::io::BufReader::new(&b"hello\n"[..]);
/// let line = read_bounded_line(&mut reader, 1024).await?;
/// # Ok(())
/// # }
/// ```
pub async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max: usize,
) -> io::Result<LineRead> {
    let mut buffer: Vec<u8> = Vec::new();
    let mut overflow = false;
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            // EOF.
            if overflow {
                return Ok(LineRead::TooLong);
            }
            if buffer.is_empty() {
                return Ok(LineRead::Eof);
            }
            return Ok(finish(&buffer));
        }
        let step = absorb(&mut buffer, &mut overflow, chunk, max);
        reader.consume(step.consumed);
        if step.line_ended {
            return Ok(if overflow {
                LineRead::TooLong
            } else {
                finish(&buffer)
            });
        }
    }
}

/// What [`absorb`] took from a chunk.
struct Absorbed {
    /// The bytes to consume from the reader: through the newline, or the whole chunk.
    consumed: usize,
    /// Whether the chunk held the newline that ends the line.
    line_ended: bool,
}

/// Take the part of `chunk` that belongs to the current line: up to and through the first newline,
/// or all of it. The bytes join `buffer` while the line fits in `max`, and a line that does not
/// fit sets `overflow` and leaves `buffer` as it was, so the rest of the line is only consumed.
fn absorb(buffer: &mut Vec<u8>, overflow: &mut bool, chunk: &[u8], max: usize) -> Absorbed {
    let (piece, consumed, line_ended) = match chunk.iter().position(|&byte| byte == b'\n') {
        Some(position) => (&chunk[..position], position + 1, true),
        None => (chunk, chunk.len(), false),
    };
    if !*overflow && would_overflow(buffer, piece, max) {
        *overflow = true;
    }
    Absorbed {
        consumed,
        line_ended,
    }
}

/// Append `piece` to `buf` if it fits within `max`; otherwise leave `buf`
/// untouched and report the overflow. Split out of [`read_bounded_line`] so
/// the overflow-check/extend branch isn't nested inside its `if let`/`if`.
fn would_overflow(buffer: &mut Vec<u8>, piece: &[u8], max: usize) -> bool {
    let remaining = max.saturating_sub(buffer.len());
    if piece.len() > remaining {
        return true;
    }
    buffer.extend_from_slice(piece);
    false
}

fn finish(buffer: &[u8]) -> LineRead {
    // Callers `.trim()`; lossy keeps us robust to non-UTF-8 input.
    LineRead::Line(String::from_utf8_lossy(buffer).into_owned())
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{LineRead, io, read_bounded_line};

    #[test]
    fn reads_lines_then_eof() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let data = b"hello\nworld\n";
            let mut reader = io::BufReader::new(&data[..]);
            assert!(
                matches!(
                    read_bounded_line(&mut reader, 100).await.expect("the in-memory reader does not fail"),
                    LineRead::Line(line) if line == "hello"
                ),
                "the first line is read"
            );
            assert!(
                matches!(
                    read_bounded_line(&mut reader, 100).await.expect("the in-memory reader does not fail"),
                    LineRead::Line(line) if line == "world"
                ),
                "the second line is read"
            );
            assert!(
                matches!(
                    read_bounded_line(&mut reader, 100)
                        .await
                        .expect("the in-memory reader does not fail"),
                    LineRead::Eof
                ),
                "the stream ends after the last line"
            );
        });
    }

    #[test]
    fn over_long_line_dropped_then_stream_realigns() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let data = b"thisaverylongline\nok\n";
            let mut reader = io::BufReader::new(&data[..]);
            assert!(
                matches!(
                    read_bounded_line(&mut reader, 4)
                        .await
                        .expect("the in-memory reader does not fail"),
                    LineRead::TooLong
                ),
                "an over-long line is dropped and the stream realigns"
            );
            assert!(
                matches!(read_bounded_line(&mut reader, 100).await.expect("the in-memory reader does not fail"), LineRead::Line(line) if line == "ok"),
                "the next line must be read intact after dropping the oversize one"
            );
        });
    }

    #[test]
    fn final_line_without_newline_is_delivered() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let data = b"tail";
            let mut reader = io::BufReader::new(&data[..]);
            assert!(
                matches!(
                    read_bounded_line(&mut reader, 100).await.expect("the in-memory reader does not fail"),
                    LineRead::Line(line) if line == "tail"
                ),
                "a final line without a newline is delivered"
            );
        });
    }
}

#[cfg(test)]
mod overflow_tests {
    use super as line_read;

    /// A piece that fills the room exactly fits and is kept, and a piece one byte over does not and leaves the buffer as it was.
    #[test]
    fn a_piece_of_exactly_the_room_fits_and_one_byte_more_does_not() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut buffer = vec![1_u8, 2];
        assert!(
            !line_read::would_overflow(&mut buffer, &[3, 4], 4),
            "two bytes fit the room of two"
        );
        assert_eq!(buffer, [1, 2, 3, 4], "the piece is kept");
        let mut full = vec![1_u8, 2];
        assert!(
            line_read::would_overflow(&mut full, &[3, 4, 5], 4),
            "three bytes do not fit the room of two"
        );
        assert_eq!(
            full,
            [1, 2],
            "a piece that does not fit leaves the buffer as it was"
        );
    }
}
