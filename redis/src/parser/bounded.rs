//! Reading replies while holding at most a set number of bytes of each one.

use std::{io, num::NonZeroUsize, str};

use combine::{
    parser::combinator::AnySendSyncPartialState,
    stream::{MaybePartialStream, easy},
};
use tokio::io::{AsyncRead, AsyncReadExt as _};

use super::{MAX_RECURSE_DEPTH, value};
use crate::errors::{ParsingError, RedisError};
use crate::types::{RedisResult, Value};

/// The most bytes the length line of a blob or an aggregate may take after its type byte,
/// `\r\n` included. A length is a signed 64-bit integer.
const MAX_LENGTH_LINE: usize = 64;

/// How many bytes one read asks for when it is not finishing a blob of known length.
const READ_CHUNK: usize = 8 * 1024;

/// A reply read by a [`BoundedReplyReader`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum BoundedReply {
    /// A complete reply no longer than the reader's maximum.
    Value(Value),
    /// A reply longer than the reader's maximum.
    ///
    /// The reader discarded its bytes as they arrived, without holding the reply whole, and the
    /// next read starts at the reply after it.
    #[non_exhaustive]
    Oversized {
        /// The reply's length in bytes.
        size: u64,
    },
}

/// Reads replies from an async byte stream while holding at most a set number of bytes of each.
///
/// A reply longer than the maximum is not parsed. The reader discards its bytes as they arrive,
/// reports it as [`BoundedReply::Oversized`] once it ends, and goes on with the next reply, so the
/// connection stays usable. The maximum counts every byte of a reply as the server sends it: type
/// bytes, lengths and `\r\n` terminators included.
///
/// While a reply arrives, the reader holds at most the maximum plus one read of 8 KiB. While it
/// parses a complete reply, it also holds the parsed [`Value`].
///
/// [`read_reply`](Self::read_reply) is cancel safe: dropping its future loses nothing, and the
/// next call continues the same reply.
#[derive(Debug)]
pub struct BoundedReplyReader {
    max_reply_size: NonZeroUsize,
    /// Received bytes not handed over yet. While the current reply is within the maximum, they
    /// start with that reply. Once it is oversized, they start with its first byte not yet
    /// discarded.
    buffer: Vec<u8>,
    /// How many bytes at the start of `buffer` belong to the current reply and were scanned.
    scanned: usize,
    /// The current reply's length so far, discarded bytes included.
    reply_len: u64,
    /// Whether the current reply is longer than the maximum, so its bytes are discarded.
    oversized: bool,
    /// How many values each open aggregate still expects, innermost last.
    open: Vec<u64>,
    /// What the next bytes of the current reply are.
    expect: Expect,
}

/// The part of a reply the reader expects next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// The type byte of a value.
    TypeByte,
    /// The rest of a value that ends with its line, such as a simple string.
    Line,
    /// The rest of the line giving the length of a blob or an aggregate.
    Length(LengthKind),
    /// The rest of a blob and its terminating `\r\n`.
    Blob { remaining: u64 },
}

/// A value whose type byte is followed by a length line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LengthKind {
    /// `$`: a bulk string, or null when the length is negative.
    BulkString,
    /// `!` and `=`: a blob error or a verbatim string.
    Blob,
    /// `*` and `~`: an array or a set, or null when the length is negative.
    Sequence,
    /// `>`: a push, empty when the length is not positive.
    Push,
    /// `%`: a map of key-value pairs.
    Map,
    /// `|`: attribute key-value pairs followed by the value they describe.
    Attribute,
}

impl BoundedReplyReader {
    /// Creates a reader that parses replies of at most `max_reply_size` bytes and reads past
    /// longer ones.
    pub fn new(max_reply_size: NonZeroUsize) -> Self {
        Self {
            max_reply_size,
            buffer: Vec::new(),
            scanned: 0,
            reply_len: 0,
            oversized: false,
            open: Vec::new(),
            expect: Expect::TypeByte,
        }
    }

    /// The longest reply this reader parses, in bytes.
    pub fn max_reply_size(&self) -> NonZeroUsize {
        self.max_reply_size
    }

    /// How many received bytes the reader holds.
    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }

    /// Reads the next reply from `read`.
    ///
    /// The stream ending before a reply does, even between replies, is an
    /// [`io::ErrorKind::UnexpectedEof`] error. Bytes that are not a reply are a parsing error,
    /// after which the stream cannot be read further.
    pub async fn read_reply<R>(&mut self, read: &mut R) -> RedisResult<BoundedReply>
    where
        R: AsyncRead + Unpin + ?Sized,
    {
        loop {
            if let Some(reply) = self.scan()? {
                return Ok(reply);
            }
            self.buffer.reserve_exact(self.wanted());
            if read.read_buf(&mut self.buffer).await? == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
        }
    }

    /// How many bytes the next read asks for.
    fn wanted(&self) -> usize {
        match self.expect {
            // A blob within the maximum fits what is left of it.
            Expect::Blob { remaining } if !self.oversized => usize::try_from(remaining)
                .unwrap_or(READ_CHUNK)
                .max(READ_CHUNK),
            _ => READ_CHUNK,
        }
    }

    /// Goes through the received bytes and returns the current reply if it ended.
    fn scan(&mut self) -> RedisResult<Option<BoundedReply>> {
        loop {
            let value_ended = match self.expect {
                Expect::TypeByte => {
                    let Some(&byte) = self.buffer.get(self.scanned) else {
                        return Ok(None);
                    };
                    if self.open.len() >= MAX_RECURSE_DEPTH {
                        return Err(parsing_error("Maximum recursion depth exceeded"));
                    }
                    self.expect = match byte {
                        b'+' | b':' | b'-' | b'_' | b',' | b'#' | b'(' => Expect::Line,
                        b'$' => Expect::Length(LengthKind::BulkString),
                        b'!' | b'=' => Expect::Length(LengthKind::Blob),
                        b'*' | b'~' => Expect::Length(LengthKind::Sequence),
                        b'>' => Expect::Length(LengthKind::Push),
                        b'%' => Expect::Length(LengthKind::Map),
                        b'|' => Expect::Length(LengthKind::Attribute),
                        _ => return Err(parsing_error(format!("Unexpected type byte {byte}"))),
                    };
                    self.take(1);
                    false
                }
                Expect::Line => {
                    let unscanned = &self.buffer[self.scanned..];
                    match find_crlf(unscanned) {
                        Some(at) => {
                            self.take(at + 2);
                            true
                        }
                        None => {
                            // A `\r` at the end may start the terminator, so it is scanned again
                            // with the next bytes.
                            let line = unscanned.len() - usize::from(unscanned.ends_with(b"\r"));
                            self.take(line);
                            self.check_size(0);
                            return Ok(None);
                        }
                    }
                }
                Expect::Length(kind) => {
                    let unscanned = &self.buffer[self.scanned..];
                    let window = &unscanned[..unscanned.len().min(MAX_LENGTH_LINE)];
                    let Some(at) = find_crlf(window) else {
                        if unscanned.len() >= MAX_LENGTH_LINE {
                            return Err(parsing_error("Length line too long"));
                        }
                        return Ok(None);
                    };
                    let length = parse_length(&window[..at])?;
                    self.take(at + 2);
                    self.after_length(kind, length)?
                }
                Expect::Blob { remaining } => {
                    let available = self.buffer.len() - self.scanned;
                    let step = usize::try_from(remaining).map_or(available, |r| r.min(available));
                    self.take(step);
                    let remaining = remaining - step as u64;
                    self.expect = Expect::Blob { remaining };
                    self.check_size(0);
                    if remaining > 0 {
                        return Ok(None);
                    }
                    true
                }
            };
            self.check_size(0);
            if value_ended && let Some(reply) = self.value_ended()? {
                return Ok(Some(reply));
            }
        }
    }

    /// Takes the length line of a value of kind `kind` and returns whether the value ended.
    fn after_length(&mut self, kind: LengthKind, length: i64) -> RedisResult<bool> {
        let values = match kind {
            LengthKind::BulkString => {
                return Ok(match u64::try_from(length) {
                    Ok(length) => {
                        self.start_blob(length);
                        false
                    }
                    // A negative length is a null.
                    Err(_) => true,
                });
            }
            LengthKind::Blob => {
                let length =
                    u64::try_from(length).map_err(|_| parsing_error("Blob length is negative"))?;
                self.start_blob(length);
                return Ok(false);
            }
            // A negative length is a null, and a push without a positive length is empty.
            LengthKind::Sequence | LengthKind::Push => u64::try_from(length).unwrap_or(0),
            LengthKind::Map => u64::try_from(length)
                .ok()
                .and_then(|pairs| pairs.checked_mul(2))
                .ok_or_else(|| parsing_error("Map key-value length is too large"))?,
            LengthKind::Attribute => u64::try_from(length)
                .ok()
                .and_then(|pairs| pairs.checked_mul(2))
                .and_then(|values| values.checked_add(1))
                .ok_or_else(|| parsing_error("Attribute key-value length is too large"))?,
        };
        if values == 0 {
            return Ok(true);
        }
        self.open.push(values);
        self.expect = Expect::TypeByte;
        Ok(false)
    }

    /// Starts a blob of `length` bytes and its terminator.
    fn start_blob(&mut self, length: u64) {
        let remaining = length.saturating_add(2);
        self.expect = Expect::Blob { remaining };
        self.check_size(remaining);
    }

    /// Counts the next `count` received bytes as scanned bytes of the current reply.
    fn take(&mut self, count: usize) {
        self.scanned += count;
        self.reply_len = self.reply_len.saturating_add(count as u64);
    }

    /// Starts discarding the current reply if it is longer than the maximum, or would be with
    /// `coming` more bytes, and discards what was scanned once it is.
    fn check_size(&mut self, coming: u64) {
        let max = self.max_reply_size.get() as u64;
        if self.reply_len.saturating_add(coming) > max {
            self.oversized = true;
        }
        if self.oversized {
            self.buffer.drain(..self.scanned);
            self.scanned = 0;
        }
    }

    /// Counts one ended value against the open aggregates and returns the reply once it ended.
    fn value_ended(&mut self) -> RedisResult<Option<BoundedReply>> {
        while let Some(left) = self.open.last_mut() {
            *left -= 1;
            if *left > 0 {
                self.expect = Expect::TypeByte;
                return Ok(None);
            }
            self.open.pop();
        }
        let reply = if self.oversized {
            Ok(BoundedReply::Oversized {
                size: self.reply_len,
            })
        } else {
            parse_complete(&self.buffer[..self.scanned]).map(BoundedReply::Value)
        };
        self.buffer.drain(..self.scanned);
        self.scanned = 0;
        self.reply_len = 0;
        self.oversized = false;
        self.expect = Expect::TypeByte;
        reply.map(Some)
    }
}

/// The position of the first `\r\n` in `bytes`.
fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|pair| pair == b"\r\n")
}

/// Reads a length line the way the parser reads integers.
fn parse_length(line: &[u8]) -> RedisResult<i64> {
    str::from_utf8(line)
        .ok()
        .and_then(|line| line.trim().parse::<i64>().ok())
        .ok_or_else(|| parsing_error("Expected integer, got garbage"))
}

/// Parses `bytes`, which hold exactly one complete reply.
fn parse_complete(bytes: &[u8]) -> RedisResult<Value> {
    let mut stream = easy::Stream(MaybePartialStream(bytes, false));
    let mut state = AnySendSyncPartialState::default();
    match combine::stream::decode(value(None), &mut stream, &mut state) {
        Ok((Some(value), _)) => Ok(value),
        Ok((None, _)) => Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
        Err(err) => {
            let err = err
                .map_position(|position| position.translate_position(bytes))
                .map_range(|range| format!("{range:?}"))
                .to_string();
            Err(RedisError::from(ParsingError::from(err)))
        }
    }
}

fn parsing_error(description: impl Into<String>) -> RedisError {
    RedisError::from(ParsingError::from(description.into()))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        pin::Pin,
        task::{Context, Poll},
    };

    use tokio::io::ReadBuf;

    use super::*;
    use crate::errors::{Repr, ServerError, ServerErrorKind};
    use crate::types::PushKind;

    /// A stream that hands out its chunks one read at a time, then ends.
    struct Chunks {
        chunks: VecDeque<Vec<u8>>,
    }

    impl Chunks {
        fn new(chunks: impl IntoIterator<Item = Vec<u8>>) -> Self {
            Self {
                chunks: chunks.into_iter().collect(),
            }
        }

        fn of_bytes(bytes: &[u8], size: usize) -> Self {
            Self::new(bytes.chunks(size).map(<[u8]>::to_vec))
        }
    }

    impl AsyncRead for Chunks {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if let Some(mut chunk) = self.chunks.pop_front() {
                let taken = chunk.len().min(buf.remaining());
                buf.put_slice(&chunk[..taken]);
                if taken < chunk.len() {
                    chunk.drain(..taken);
                    self.chunks.push_front(chunk);
                }
            }
            Poll::Ready(Ok(()))
        }
    }

    fn bounded(max: usize) -> BoundedReplyReader {
        BoundedReplyReader::new(NonZeroUsize::new(max).unwrap())
    }

    fn read_all(reader: &mut BoundedReplyReader, stream: &mut Chunks) -> Vec<BoundedReply> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut replies = Vec::new();
        while !stream.chunks.is_empty() || reader.buffered() > 0 {
            replies.push(runtime.block_on(reader.read_reply(stream)).unwrap());
        }
        replies
    }

    fn message(channel: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut frame = format!("*3\r\n$7\r\nmessage\r\n${}\r\n", channel.len()).into_bytes();
        frame.extend_from_slice(channel);
        frame.extend_from_slice(format!("\r\n${}\r\n", payload.len()).as_bytes());
        frame.extend_from_slice(payload);
        frame.extend_from_slice(b"\r\n");
        frame
    }

    fn bulk(bytes: &[u8]) -> Value {
        Value::BulkString(bytes.to_vec())
    }

    /// A reply of every RESP2 and RESP3 type, including nulls, empty aggregates and nesting.
    const EVERY_TYPE: &[&[u8]] = &[
        b"+OK\r\n",
        b"+PONG\r\n",
        b":-42\r\n",
        b"$5\r\nhello\r\n",
        b"$0\r\n\r\n",
        b"$-1\r\n",
        b"*2\r\n$1\r\na\r\n*1\r\n:1\r\n",
        b"*0\r\n",
        b"*-1\r\n",
        b"%1\r\n+key\r\n,1.5\r\n",
        b"%0\r\n",
        b"|1\r\n+ttl\r\n:3\r\n$1\r\nv\r\n",
        b"~2\r\n#t\r\n#f\r\n",
        b"~-1\r\n",
        b"-ERR bad thing\r\n",
        b"!11\r\nNOPERM none\r\n",
        b"=9\r\ntxt:hello\r\n",
        b"(12345678901234567890\r\n",
        b"_\r\n",
        b">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$1\r\np\r\n",
        b">0\r\n",
    ];

    #[test]
    fn every_type_reads_as_the_parser_reads_it_whatever_the_reads() {
        let expected = EVERY_TYPE
            .iter()
            .map(|frame| BoundedReply::Value(crate::parse_redis_value(frame).unwrap()))
            .collect::<Vec<_>>();
        let bytes = EVERY_TYPE.concat();
        for size in 1..=bytes.len() {
            let mut reader = bounded(1024);
            let replies = read_all(&mut reader, &mut Chunks::of_bytes(&bytes, size));
            assert_eq!(replies, expected, "reads of {size} bytes");
        }
    }

    #[test]
    fn a_reply_of_exactly_the_maximum_is_parsed_and_one_byte_more_is_oversized() {
        let frame = message(b"events", b"0123456789");
        let exact = frame.len();

        let mut at_max = bounded(exact);
        let replies = read_all(&mut at_max, &mut Chunks::of_bytes(&frame, 3));
        assert_eq!(
            replies,
            [BoundedReply::Value(Value::Array(vec![
                bulk(b"message"),
                bulk(b"events"),
                bulk(b"0123456789"),
            ]))]
        );

        let mut below_max = bounded(exact - 1);
        let replies = read_all(&mut below_max, &mut Chunks::of_bytes(&frame, 3));
        assert_eq!(replies, [BoundedReply::Oversized { size: exact as u64 }]);
    }

    #[test]
    fn an_oversized_payload_is_discarded_as_it_arrives_and_the_next_reply_still_parses() {
        let max = 64;
        let payload = vec![b'x'; 1 << 20];
        let mut bytes = message(b"events", b"before");
        let oversized = message(b"events", &payload);
        bytes.extend_from_slice(&oversized);
        bytes.extend_from_slice(&message(b"events", b"after"));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut reader = bounded(max);
        let mut stream = Chunks::of_bytes(&bytes, 4096);
        let mut replies = Vec::new();
        let mut most_held = 0;
        while !stream.chunks.is_empty() || reader.buffered() > 0 {
            let reply = runtime.block_on(reader.read_reply(&mut stream)).unwrap();
            most_held = most_held.max(reader.buffer.capacity());
            replies.push(reply);
        }

        assert_eq!(
            replies,
            [
                BoundedReply::Value(Value::Array(vec![
                    bulk(b"message"),
                    bulk(b"events"),
                    bulk(b"before"),
                ])),
                BoundedReply::Oversized {
                    size: oversized.len() as u64
                },
                BoundedReply::Value(Value::Array(vec![
                    bulk(b"message"),
                    bulk(b"events"),
                    bulk(b"after"),
                ])),
            ]
        );
        assert!(
            most_held <= max + READ_CHUNK,
            "held {most_held} bytes for a maximum of {max}"
        );
    }

    #[test]
    fn a_reply_announcing_a_blob_beyond_the_maximum_is_oversized_before_its_body_arrives() {
        let mut reader = bounded(32);
        // The stream ends right after the length line, so the reader never sees the body.
        let mut stream = Chunks::new([b"$1000000\r\n".to_vec()]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let error = runtime
            .block_on(reader.read_reply(&mut stream))
            .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Io);
        assert!(reader.oversized);
        assert_eq!(reader.buffered(), 0);
    }

    #[test]
    fn a_long_line_and_an_aggregate_of_many_small_values_are_oversized_too() {
        let mut bytes = format!("+{}\r\n", "y".repeat(500)).into_bytes();
        bytes.extend_from_slice(b"*100\r\n");
        for _ in 0..100 {
            bytes.extend_from_slice(b":1\r\n");
        }
        bytes.extend_from_slice(b"+OK\r\n");

        for size in [1, 7, 64, bytes.len()] {
            let mut reader = bounded(64);
            let replies = read_all(&mut reader, &mut Chunks::of_bytes(&bytes, size));
            assert_eq!(
                replies,
                [
                    BoundedReply::Oversized { size: 503 },
                    BoundedReply::Oversized { size: 406 },
                    BoundedReply::Value(Value::Okay),
                ],
                "reads of {size} bytes"
            );
        }
    }

    #[test]
    fn a_resp3_push_and_server_errors_are_values() {
        let mut bytes = b">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$3\r\nabc\r\n".to_vec();
        bytes.extend_from_slice(b"-NOPERM no permission\r\n");
        let mut reader = bounded(256);
        let replies = read_all(&mut reader, &mut Chunks::of_bytes(&bytes, 5));
        assert_eq!(
            replies,
            [
                BoundedReply::Value(Value::Push {
                    kind: PushKind::Message,
                    data: vec![bulk(b"ch"), bulk(b"abc")],
                }),
                BoundedReply::Value(Value::ServerError(ServerError(Repr::Known {
                    kind: ServerErrorKind::NoPerm,
                    detail: Some(arcstr::literal!("no permission")),
                }))),
            ]
        );
    }

    #[test]
    fn nesting_beyond_the_parser_depth_is_refused() {
        let mut deepest = b"*1\r\n".repeat(MAX_RECURSE_DEPTH - 1);
        deepest.extend_from_slice(b":1\r\n");
        let mut reader = bounded(4096);
        assert!(matches!(
            read_all(&mut reader, &mut Chunks::of_bytes(&deepest, 3)).as_slice(),
            [BoundedReply::Value(Value::Array(_))]
        ));

        let mut too_deep = b"*1\r\n".repeat(MAX_RECURSE_DEPTH);
        too_deep.extend_from_slice(b":1\r\n");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut reader = bounded(4096);
        let error = runtime
            .block_on(reader.read_reply(&mut Chunks::of_bytes(&too_deep, 3)))
            .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Parse);
    }

    #[test]
    fn malformed_lengths_and_types_are_refused() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for bytes in [
            &b"$abc\r\n"[..],
            b"!-1\r\n",
            b"=-3\r\n",
            b"%-1\r\n",
            b"|-1\r\n",
            b"?1\r\n",
            b"*0000000000000000000000000000000000000000000000000000000000000001\r\n",
        ] {
            let mut reader = bounded(4096);
            let error = runtime
                .block_on(reader.read_reply(&mut Chunks::of_bytes(bytes, 2)))
                .unwrap_err();
            assert_eq!(error.kind(), crate::ErrorKind::Parse, "{bytes:?}");
        }
    }

    #[test]
    fn a_stream_ending_inside_or_between_replies_is_an_unexpected_end() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for bytes in [&b""[..], b"$5\r\nhel", b"*2\r\n:1\r\n"] {
            let mut reader = bounded(4096);
            let error = runtime
                .block_on(reader.read_reply(&mut Chunks::of_bytes(bytes, 1)))
                .unwrap_err();
            assert_eq!(error.kind(), crate::ErrorKind::Io, "{bytes:?}: {error:?}");
        }
    }
}
