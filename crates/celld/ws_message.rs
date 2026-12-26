// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! Read the messages of a WebSocket, each within a limit.
//!
//! fastwebsockets has a limit for a frame, but none for the fragments of one
//! message. Its buffer also grows to the largest frame that came and stays so
//! for as long as the socket is open, so an idle client would keep 32 MiB. This
//! reader collects a message in a buffer of its own, which leaves with the
//! message, and takes memory for the bytes that came, not for the length that
//! the peer announced. Writing stays with fastwebsockets.

use std::future::Future;
use std::sync::Arc;

use fastwebsockets::{Frame, OpCode, WebSocketError};
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};

use crate::ws_memory::{Peer, WsAccount, WsLimit, WS_MESSAGE_MAX_BYTES};
use crate::ws_registry::WsIn;

/// A buffer up to this size is not worth an entry in the account.
const SMALL_BYTES: usize = 8 << 10;
/// RFC 6455 5.5: a control frame carries at most this much.
const CONTROL_MAX_BYTES: usize = 125;

pub enum WsRead {
    Message(WsIn),
    /// The payload of the close.
    Close(Vec<u8>),
}

pub struct WsMessageReader<R> {
    stream: BufReader<Peer<R>>,
    account: Arc<WsAccount>,
    /// Whether to answer a close here, and not after the application.
    auto_close: Box<dyn Fn() -> bool + Send>,
    /// The kind of the message whose fragments are in `buffer`.
    fragments: Option<OpCode>,
    buffer: Vec<u8>,
    /// What the account counts for `buffer`.
    counted: usize,
}

struct Header {
    last: bool,
    opcode: OpCode,
    length: usize,
    mask: Option<[u8; 4]>,
}

impl<R: AsyncRead + Unpin> WsMessageReader<R> {
    pub fn new(
        stream: R,
        account: Arc<WsAccount>,
        auto_close: impl Fn() -> bool + Send + 'static,
    ) -> Self {
        Self {
            stream: BufReader::new(Peer::new(stream, account.clone())),
            account,
            auto_close: Box::new(auto_close),
            fragments: None,
            buffer: Vec::new(),
            counted: 0,
        }
    }

    /// The next message, or the close. Pings are answered through `reply`. A
    /// socket whose read failed is over. Not cancel-safe.
    pub async fn read<F, W>(&mut self, mut reply: F) -> Result<WsRead, WebSocketError>
    where
        F: FnMut(Frame<'static>) -> W,
        W: Future<Output = Result<(), WebSocketError>>,
    {
        // The application has the message before this one.
        self.count(0)?;
        loop {
            let header = self.header().await?;
            match header.opcode {
                OpCode::Ping | OpCode::Pong | OpCode::Close => {
                    if !header.last {
                        return Err(WebSocketError::ControlFrameFragmented);
                    }
                    if header.length > CONTROL_MAX_BYTES {
                        return Err(WebSocketError::PingFrameTooLarge);
                    }
                    let mut payload = vec![0; header.length];
                    self.stream.read_exact(&mut payload).await?;
                    if let Some(mask) = header.mask {
                        fastwebsockets::unmask(&mut payload, mask);
                    }
                    match header.opcode {
                        OpCode::Ping => reply(Frame::pong(payload.into())).await?,
                        OpCode::Close => {
                            if (self.auto_close)() {
                                let answer = close_answer(&payload)?;
                                let valid = answer.is_some();
                                let answer =
                                    answer.unwrap_or_else(|| Frame::close(1002, &payload[2..]));
                                reply(answer).await?;
                                if !valid {
                                    return Err(WebSocketError::InvalidCloseCode);
                                }
                            }
                            return Ok(WsRead::Close(payload));
                        }
                        _ => {}
                    }
                }
                OpCode::Text | OpCode::Binary | OpCode::Continuation => {
                    let opcode = match (header.opcode, self.fragments) {
                        (OpCode::Continuation, Some(opcode)) => opcode,
                        (OpCode::Continuation, None) => {
                            return Err(WebSocketError::InvalidContinuationFrame)
                        }
                        (_, Some(_)) => return Err(WebSocketError::InvalidFragment),
                        (opcode, None) => opcode,
                    };
                    self.payload(&header).await?;
                    if !header.last {
                        self.fragments = Some(opcode);
                        continue;
                    }
                    self.fragments = None;
                    let message = std::mem::take(&mut self.buffer);
                    return Ok(WsRead::Message(match opcode {
                        OpCode::Text => WsIn::Text(
                            String::from_utf8(message).map_err(|_| WebSocketError::InvalidUTF8)?,
                        ),
                        _ => WsIn::Binary(message),
                    }));
                }
            }
        }
    }

    /// Read what still comes and forget it, until the peer hangs up. A
    /// connection that closes with unread bytes is reset, and the reset can
    /// overtake the close frame.
    pub async fn discard(&mut self) {
        self.buffer = Vec::new();
        let _ = tokio::io::copy_buf(&mut self.stream, &mut tokio::io::sink()).await;
    }

    async fn header(&mut self) -> Result<Header, WebSocketError> {
        let first = self.stream.read_u8().await?;
        if first & 0x70 != 0 {
            return Err(WebSocketError::ReservedBitsNotZero);
        }
        let opcode = match first & 0x0f {
            0x0 => OpCode::Continuation,
            0x1 => OpCode::Text,
            0x2 => OpCode::Binary,
            0x8 => OpCode::Close,
            0x9 => OpCode::Ping,
            0xa => OpCode::Pong,
            _ => return Err(WebSocketError::InvalidValue),
        };
        let second = self.stream.read_u8().await?;
        let length = match second & 0x7f {
            126 => u64::from(self.stream.read_u16().await?),
            127 => self.stream.read_u64().await?,
            length => u64::from(length),
        };
        let mask = if second & 0x80 != 0 {
            let mut mask = [0; 4];
            self.stream.read_exact(&mut mask).await?;
            Some(mask)
        } else {
            None
        };
        Ok(Header {
            last: first & 0x80 != 0,
            opcode,
            length: usize::try_from(length).unwrap_or(usize::MAX),
            mask,
        })
    }

    /// Add the payload of a frame to the message.
    async fn payload(&mut self, header: &Header) -> Result<(), WebSocketError> {
        let start = self.buffer.len();
        let end = start.saturating_add(header.length);
        if end > WS_MESSAGE_MAX_BYTES {
            self.account.end(WsLimit::Message);
            return Err(WebSocketError::FrameTooLarge);
        }
        while self.buffer.len() < end {
            if self.buffer.len() == self.buffer.capacity() {
                let room = (self.buffer.capacity() * 2).clamp(SMALL_BYTES, WS_MESSAGE_MAX_BYTES);
                // The end of the message is known with its last frame.
                let room = if header.last { room.min(end) } else { room };
                self.count(room)?;
                self.buffer.reserve_exact(room - self.buffer.len());
            }
            let left = (end - self.buffer.len()) as u64;
            let mut stream = (&mut self.stream).take(left);
            if stream.read_buf(&mut self.buffer).await? == 0 {
                return Err(WebSocketError::UnexpectedEOF);
            }
        }
        if let Some(mask) = header.mask {
            fastwebsockets::unmask(&mut self.buffer[start..], mask);
        }
        Ok(())
    }

    fn count(&mut self, bytes: usize) -> Result<(), WebSocketError> {
        let bytes = if bytes > SMALL_BYTES { bytes } else { 0 };
        if bytes != self.counted {
            self.counted = bytes;
            if !self.account.reading(bytes) {
                return Err(WebSocketError::ConnectionClosed);
            }
        }
        Ok(())
    }
}

/// The answer to a close, as fastwebsockets gives it. `None` for a code that no
/// close frame may carry.
fn close_answer(payload: &[u8]) -> Result<Option<Frame<'static>>, WebSocketError> {
    if let [first, second, reason @ ..] = payload {
        if std::str::from_utf8(reason).is_err() {
            return Err(WebSocketError::InvalidUTF8);
        }
        let code = u16::from_be_bytes([*first, *second]);
        if !fastwebsockets::CloseCode::from(code).is_allowed() {
            return Ok(None);
        }
    } else if !payload.is_empty() {
        return Err(WebSocketError::InvalidCloseFrame);
    }
    Ok(Some(Frame::close_raw(payload.to_vec().into())))
}
