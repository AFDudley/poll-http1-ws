//! Zero-dependency Linux `poll(2)` HTTP/1.1 and RFC 6455 WebSocket server with Lean 4 emitted
//! protocol codecs and POSIX C shim.
//!
//! Designed for services deployed behind a TLS-terminating edge reverse proxy (Caddy, nginx,
//! Cloudflare Tunnel) where a minimal, auditable, crate-free HTTP/1.1 + WebSocket transport is
//! preferred over a large async runtime stack.

pub mod http1;
pub mod posix_net;
pub mod reactor;
pub mod ws;

use std::fmt;

pub use http1::{format_http_response, parse_http_request, HttpProtoError, HttpRequest};
pub use reactor::{
    ConnId, Handler, HttpResponse, Server, ServerConfig, ServerHandle, Waker, WsAction,
};
pub use ws::{
    decode_ws_client_frame, encode_ws_server_frame, ws_accept_key, WsFrame, WsProtoError,
};

/// RFC 6455 continuation frame opcode.
pub const WS_OPCODE_CONTINUATION: u8 = 0;
/// RFC 6455 UTF-8 text frame opcode.
pub const WS_OPCODE_TEXT: u8 = 1;
/// RFC 6455 binary frame opcode.
pub const WS_OPCODE_BINARY: u8 = 2;
/// RFC 6455 connection close control frame opcode.
pub const WS_OPCODE_CLOSE: u8 = 8;
/// RFC 6455 ping control frame opcode.
pub const WS_OPCODE_PING: u8 = 9;
/// RFC 6455 pong control frame opcode.
pub const WS_OPCODE_PONG: u8 = 10;

/// RFC 6455 §7.4.1 normal closure.
pub const WS_CLOSE_NORMAL: u16 = 1000;
/// RFC 6455 §7.4.1 protocol error.
pub const WS_CLOSE_PROTOCOL_ERROR: u16 = 1002;
/// RFC 6455 §7.4.1 invalid frame payload data (e.g. non-UTF-8 text frame).
pub const WS_CLOSE_INVALID_PAYLOAD: u16 = 1007;
/// RFC 6455 §7.4.1 policy violation.
pub const WS_CLOSE_POLICY_VIOLATION: u16 = 1008;
/// RFC 6455 §7.4.1 message too big.
pub const WS_CLOSE_MESSAGE_TOO_BIG: u16 = 1009;

impl fmt::Display for HttpProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            Self::Incomplete => "incomplete HTTP/1.1 request",
            Self::HeaderTooLarge => "HTTP/1.1 request header exceeds 8192 bytes",
            Self::BodyTooLarge => "HTTP/1.1 request body exceeds configured limit",
            Self::Smuggling => "HTTP/1.1 request rejected as potential smuggling",
            Self::BadRequest => "malformed HTTP/1.1 request",
        };
        f.write_str(msg)
    }
}

impl std::error::Error for HttpProtoError {}

impl fmt::Display for WsProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            Self::Incomplete => "incomplete WebSocket frame",
            Self::FrameTooLarge => "WebSocket frame exceeds configured limit",
            Self::UnmaskedClient => "client WebSocket frame is not masked",
            Self::BadFrame => "malformed WebSocket frame",
        };
        f.write_str(msg)
    }
}

impl std::error::Error for WsProtoError {}

impl HttpRequest {
    /// Returns the first value matching header `name` (ASCII case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find_map(|(k, v)| k.eq_ignore_ascii_case(name).then_some(v.as_str()))
    }

    /// Returns whether any comma-separated item in header `name` equals `token` (ASCII
    /// case-insensitive).
    pub fn header_contains_token(&self, name: &str, token: &str) -> bool {
        self.headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name))
            .flat_map(|(_, v)| v.split(','))
            .any(|item| item.trim().eq_ignore_ascii_case(token))
    }

    /// Returns the request path portion of `target` (everything before `'?'`).
    pub fn path(&self) -> &str {
        self.target
            .split_once('?')
            .map_or(self.target.as_str(), |(path, _)| path)
    }

    /// Returns the query string portion of `target` (everything after `'?'`), if present.
    pub fn query(&self) -> Option<&str> {
        self.target.split_once('?').map(|(_, q)| q)
    }
}

impl WsFrame {
    /// Returns `true` if this is a UTF-8 text data frame (`opcode == 1`).
    pub fn is_text(&self) -> bool {
        self.opcode == WS_OPCODE_TEXT
    }

    /// Returns `true` if this is a binary data frame (`opcode == 2`).
    pub fn is_binary(&self) -> bool {
        self.opcode == WS_OPCODE_BINARY
    }

    /// Returns the payload as UTF-8 text if this is a text frame with valid UTF-8.
    pub fn as_text(&self) -> Option<&str> {
        self.is_text()
            .then(|| std::str::from_utf8(&self.payload).ok())
            .flatten()
    }
}
