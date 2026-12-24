//! Single-threaded `poll(2)` server for HTTP/1.1 and RFC 6455 WebSocket connections.
//!
//! Handlers run inline on the reactor thread. Each connection produces its next response or frame
//! only after the previous outbox has been flushed to the kernel, so a slow reader naturally
//! applies backpressure to itself instead of growing unbounded server memory.

use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddrV4;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

use crate::http1::{format_http_response, parse_http_request, HttpProtoError, HttpRequest};
use crate::posix_net::{self, OwnedFd, PollFd, POLLIN, POLLOUT};
use crate::ws::{
    decode_ws_client_frame, encode_ws_server_frame, ws_accept_key, WsFrame, WsProtoError,
};
use crate::{
    WS_CLOSE_INVALID_PAYLOAD, WS_CLOSE_MESSAGE_TOO_BIG, WS_CLOSE_PROTOCOL_ERROR, WS_OPCODE_BINARY,
    WS_OPCODE_CLOSE, WS_OPCODE_CONTINUATION, WS_OPCODE_PING, WS_OPCODE_PONG, WS_OPCODE_TEXT,
};

/// Monotonically assigned identifier for a live connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnId(pub u64);

/// Configurable limits and timeouts for [`Server`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerConfig {
    /// TCP listen backlog passed to `listen(2)`.
    pub listen_backlog: i32,
    /// Maximum concurrent connections before pausing `accept4(2)`.
    pub max_connections: usize,
    /// Maximum HTTP request body size in bytes.
    pub max_body_bytes: usize,
    /// Maximum reassembled WebSocket client message size in bytes.
    pub max_ws_message_bytes: usize,
    /// Idle timeout for HTTP connections in milliseconds (WebSocket connections have no idle cap).
    pub http_idle_timeout_ms: u64,
    /// Linger duration in milliseconds when closing after a refusal or server-initiated WS close.
    pub close_linger_ms: u64,
    /// Pause duration in milliseconds after `accept4(2)` fails (e.g. `EMFILE`).
    pub accept_backoff_ms: u64,
    /// Shared per-reactor read scratch buffer size in bytes.
    pub read_chunk_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_backlog: 1024,
            max_connections: 896,
            max_body_bytes: 2 * 1024 * 1024,
            max_ws_message_bytes: 1024 * 1024,
            http_idle_timeout_ms: 60_000,
            close_linger_ms: 1_000,
            accept_backoff_ms: 100,
            read_chunk_bytes: 64 * 1024,
        }
    }
}

/// Complete HTTP/1.1 response returned by [`Handler::handle_http`] or [`Handler::on_ws_upgrade`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub reason: String,
    pub content_type: String,
    pub extra_headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    /// Creates a response with explicit status, reason phrase, `Content-Type`, and body bytes.
    pub fn new(
        status: u16,
        reason: impl Into<String>,
        content_type: impl Into<String>,
        body: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            status,
            reason: reason.into(),
            content_type: content_type.into(),
            extra_headers: Vec::new(),
            body: body.into(),
        }
    }

    /// Creates a `200 OK` response.
    pub fn ok(content_type: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Self::new(200, "OK", content_type, body)
    }

    /// Creates a UTF-8 `text/plain; charset=utf-8` response.
    pub fn text(status: u16, reason: impl Into<String>, body: impl Into<String>) -> Self {
        Self::new(
            status,
            reason,
            "text/plain; charset=utf-8",
            body.into().into_bytes(),
        )
    }

    /// Creates an `application/json` response from a pre-formatted JSON string.
    pub fn json(status: u16, reason: impl Into<String>, body: impl Into<String>) -> Self {
        Self::new(status, reason, "application/json", body.into().into_bytes())
    }

    /// Creates a `404 Not Found` plain-text response.
    pub fn not_found() -> Self {
        Self::text(404, "Not Found", "not found")
    }

    /// Creates a `400 Bad Request` plain-text response.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::text(400, "Bad Request", message)
    }

    /// Creates a `405 Method Not Allowed` response carrying an `Allow` header.
    pub fn method_not_allowed(allow: &str) -> Self {
        Self::text(405, "Method Not Allowed", "method not allowed").with_header("Allow", allow)
    }

    /// Appends an additional response header (callers must not repeat `Content-Type` or
    /// `Content-Length`, which are always emitted by [`format_http_response`]).
    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((name.into(), value.into()));
        self
    }

    /// Encodes the response to HTTP/1.1 wire bytes. When `head_only` is true, headers describe the
    /// full body length while the body bytes themselves are omitted.
    pub fn encode(&self, head_only: bool) -> Vec<u8> {
        let headers: Vec<(&str, &str)> = self
            .extra_headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let mut wire = format_http_response(
            self.status,
            &self.reason,
            &self.content_type,
            &headers,
            &self.body,
        );
        if head_only {
            wire.truncate(wire.len() - self.body.len());
        }
        wire
    }
}

/// Outbound action returned by [`Handler::on_ws_frame`] or [`Handler::poll_ws_outbound`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsAction {
    /// Send nothing and keep the WebSocket open.
    None,
    /// Send an unmasked UTF-8 text frame (`opcode = 1`).
    Text(String),
    /// Send an unmasked binary frame (`opcode = 2`).
    Binary(Vec<u8>),
    /// Send an unmasked raw server frame with the given opcode and payload.
    Raw { opcode: u8, payload: Vec<u8> },
    /// Send multiple actions in order; stops after the first `Close`.
    Many(Vec<WsAction>),
    /// Initiate a WebSocket close handshake with RFC 6455 status `code` and UTF-8 `reason`.
    Close { code: u16, reason: String },
}

/// Application callback interface for HTTP/1.1 requests and RFC 6455 WebSocket sessions.
pub trait Handler: Send + 'static {
    /// Handles a standard HTTP/1.1 request. Also called for `HEAD`; the server omits the body.
    fn handle_http(&self, req: &HttpRequest) -> HttpResponse;

    /// Decides whether to accept a validated RFC 6455 WebSocket upgrade request.
    ///
    /// Return `Ok(())` to send `101 Switching Protocols` and upgrade the connection, or
    /// `Err(response)` to reject with a regular HTTP response. Defaults to `404 Not Found`.
    fn on_ws_upgrade(&self, _conn: ConnId, _req: &HttpRequest) -> Result<(), HttpResponse> {
        Err(HttpResponse::not_found())
    }

    /// Handles one complete client WebSocket data frame (text or binary, reassembled if
    /// fragmented). Control frames (ping, pong, close) and UTF-8 validation of text frames are
    /// handled automatically by the reactor.
    fn on_ws_frame(&self, _conn: ConnId, _frame: WsFrame) -> WsAction {
        WsAction::None
    }

    /// Polled when an upgraded WebSocket connection has no complete inbound frame buffered and
    /// its outbox is empty. Call [`Waker::wake`] from another thread to trigger a poll turn for
    /// server-initiated pushes.
    fn poll_ws_outbound(&self, _conn: ConnId) -> WsAction {
        WsAction::None
    }

    /// Invoked when an upgraded WebSocket connection closes or is dropped.
    fn on_ws_close(&self, _conn: ConnId) {}
}

/// Cloneable handle that wakes a blocked `poll(2)` reactor loop from any thread.
#[derive(Clone, Debug)]
pub struct Waker {
    tx: Arc<UnixStream>,
}

/// Reports unexpected wakeup errors; `WouldBlock` means a wakeup is already queued and
/// `BrokenPipe` means the reactor has already exited and dropped its read end.
fn report_wake_error(err: io::Error) {
    if !matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::BrokenPipe) {
        eprintln!("poll-http1-ws: waker write failed: {err}");
    }
}

impl Waker {
    /// Wakes the reactor loop so it re-evaluates shutdown state and [`Handler::poll_ws_outbound`].
    pub fn wake(&self) {
        while let Err(err) = (&*self.tx).write(&[1]) {
            if err.kind() != ErrorKind::Interrupted {
                report_wake_error(err);
                return;
            }
        }
    }
}

/// What to do with a connection once its pending outbox finishes flushing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterFlush {
    Continue,
    Close,
    /// Discard input until the peer closes or the linger timer expires.
    DiscardInput,
    /// Wait for the peer's next bytes (such as its WebSocket close acknowledgement).
    AwaitPeer,
}

struct Emit {
    bytes: Vec<u8>,
    after: AfterFlush,
}

impl Emit {
    fn send(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            after: AfterFlush::Continue,
        }
    }
}

struct PartialWs {
    opcode: u8,
    payload: Vec<u8>,
}

struct WsState {
    partial: Option<PartialWs>,
}

impl WsState {
    fn new() -> Self {
        Self { partial: None }
    }

    fn step<H: Handler>(
        &mut self,
        conn_id: ConnId,
        inbox: &mut Vec<u8>,
        handler: &H,
        max_ws_message_bytes: usize,
    ) -> Option<Emit> {
        match decode_ws_client_frame(inbox, max_ws_message_bytes) {
            Ok((frame, used)) => {
                inbox.drain(..used);
                Some(self.on_frame(conn_id, frame, handler, max_ws_message_bytes))
            }
            Err(WsProtoError::Incomplete) => {
                let action = handler.poll_ws_outbound(conn_id);
                if matches!(action, WsAction::None) {
                    None
                } else {
                    Some(encode_ws_action_emit(action))
                }
            }
            Err(WsProtoError::FrameTooLarge) => Some(ws_close(
                WS_CLOSE_MESSAGE_TOO_BIG,
                "message too large",
                Vec::new(),
            )),
            Err(WsProtoError::UnmaskedClient | WsProtoError::BadFrame) => Some(ws_close(
                WS_CLOSE_PROTOCOL_ERROR,
                "malformed frame",
                Vec::new(),
            )),
        }
    }

    fn on_frame<H: Handler>(
        &mut self,
        conn_id: ConnId,
        frame: WsFrame,
        handler: &H,
        max_ws_message_bytes: usize,
    ) -> Emit {
        match frame.opcode {
            WS_OPCODE_PING => Emit::send(encode_ws_server_frame(WS_OPCODE_PONG, &frame.payload)),
            WS_OPCODE_PONG => Emit::send(Vec::new()),
            WS_OPCODE_CLOSE => acknowledge_ws_close(&frame.payload),
            _ => match self.assemble(frame, max_ws_message_bytes) {
                Ok(Some(complete)) => encode_ws_action_emit(handler.on_ws_frame(conn_id, complete)),
                Ok(None) => Emit::send(Vec::new()),
                Err(close_emit) => close_emit,
            },
        }
    }

    fn assemble(
        &mut self,
        frame: WsFrame,
        max_ws_message_bytes: usize,
    ) -> Result<Option<WsFrame>, Emit> {
        let mut partial = match (self.partial.take(), frame.opcode) {
            (Some(partial), WS_OPCODE_CONTINUATION) => partial,
            (None, opcode @ (WS_OPCODE_TEXT | WS_OPCODE_BINARY)) => PartialWs {
                opcode,
                payload: Vec::new(),
            },
            _ => {
                return Err(ws_close(
                    WS_CLOSE_PROTOCOL_ERROR,
                    "unexpected fragment",
                    Vec::new(),
                ));
            }
        };
        if partial.payload.len().saturating_add(frame.payload.len()) > max_ws_message_bytes {
            return Err(ws_close(
                WS_CLOSE_MESSAGE_TOO_BIG,
                "message too large",
                Vec::new(),
            ));
        }
        partial.payload.extend_from_slice(&frame.payload);
        if !frame.fin {
            self.partial = Some(partial);
            return Ok(None);
        }
        if partial.opcode == WS_OPCODE_TEXT && std::str::from_utf8(&partial.payload).is_err() {
            return Err(ws_close(
                WS_CLOSE_INVALID_PAYLOAD,
                "invalid UTF-8",
                Vec::new(),
            ));
        }
        Ok(Some(WsFrame {
            fin: true,
            opcode: partial.opcode,
            payload: partial.payload,
        }))
    }
}

fn encode_ws_action(action: WsAction, out: &mut Vec<u8>) -> AfterFlush {
    match action {
        WsAction::None => AfterFlush::Continue,
        WsAction::Text(text) => {
            out.extend(encode_ws_server_frame(WS_OPCODE_TEXT, text.as_bytes()));
            AfterFlush::Continue
        }
        WsAction::Binary(bytes) => {
            out.extend(encode_ws_server_frame(WS_OPCODE_BINARY, &bytes));
            AfterFlush::Continue
        }
        WsAction::Raw { opcode, payload } => {
            out.extend(encode_ws_server_frame(opcode, &payload));
            AfterFlush::Continue
        }
        WsAction::Close { code, reason } => {
            let mut payload = Vec::with_capacity(2 + reason.len());
            payload.extend_from_slice(&code.to_be_bytes());
            payload.extend_from_slice(reason.as_bytes());
            out.extend(encode_ws_server_frame(WS_OPCODE_CLOSE, &payload));
            AfterFlush::AwaitPeer
        }
        WsAction::Many(actions) => {
            let mut after = AfterFlush::Continue;
            for item in actions {
                after = encode_ws_action(item, out);
                if after != AfterFlush::Continue {
                    break;
                }
            }
            after
        }
    }
}

fn encode_ws_action_emit(action: WsAction) -> Emit {
    let mut bytes = Vec::new();
    let after = encode_ws_action(action, &mut bytes);
    Emit { bytes, after }
}

fn ws_close(code: u16, reason: &str, mut bytes: Vec<u8>) -> Emit {
    let mut payload = Vec::with_capacity(2 + reason.len());
    payload.extend_from_slice(&code.to_be_bytes());
    payload.extend_from_slice(reason.as_bytes());
    bytes.extend(encode_ws_server_frame(WS_OPCODE_CLOSE, &payload));
    Emit {
        bytes,
        after: AfterFlush::AwaitPeer,
    }
}

fn acknowledge_ws_close(payload: &[u8]) -> Emit {
    if payload.len() == 1 {
        return ws_close(WS_CLOSE_PROTOCOL_ERROR, "malformed close", Vec::new());
    }
    let code = payload.get(..2).unwrap_or_default();
    Emit {
        bytes: encode_ws_server_frame(WS_OPCODE_CLOSE, code),
        after: AfterFlush::Close,
    }
}

enum Protocol {
    Http { continue_sent: bool },
    WebSocket(WsState),
    Closing { until_next_read: bool },
}

struct Connection {
    id: ConnId,
    fd: OwnedFd,
    inbox: Vec<u8>,
    outbox: Vec<u8>,
    protocol: Protocol,
    was_ws: bool,
    after_flush: AfterFlush,
    peer_eof: bool,
    deadline_ms: Option<u64>,
}

struct Turn<'a, H: Handler> {
    handler: &'a H,
    config: &'a ServerConfig,
    now_ms: u64,
}

impl Connection {
    fn new(id: ConnId, fd: OwnedFd, now_ms: u64, http_idle_timeout_ms: u64) -> Self {
        Self {
            id,
            fd,
            inbox: Vec::new(),
            outbox: Vec::new(),
            protocol: Protocol::Http {
                continue_sent: false,
            },
            was_ws: false,
            after_flush: AfterFlush::Continue,
            peer_eof: false,
            deadline_ms: Some(now_ms.saturating_add(http_idle_timeout_ms)),
        }
    }

    fn poll_fd(&self) -> PollFd {
        self.fd.poll_fd(if self.outbox.is_empty() {
            POLLIN
        } else {
            POLLOUT
        })
    }

    fn service<H: Handler>(&mut self, revents: i16, scratch: &mut [u8], turn: &Turn<'_, H>) -> bool {
        if revents & !(POLLIN | POLLOUT) != 0 {
            return false;
        }
        if revents & POLLIN != 0 && !self.fill(scratch) {
            return false;
        }
        let idle = revents == 0 && !matches!(self.protocol, Protocol::WebSocket(_));
        let pumped = if idle { Ok(true) } else { self.pump(turn) };
        match pumped {
            Ok(keep) => keep && self.deadline_ms.is_none_or(|at| turn.now_ms < at),
            Err(_) => false,
        }
    }

    fn fill(&mut self, scratch: &mut [u8]) -> bool {
        match posix_net::read(&self.fd, scratch) {
            Ok(0) => {
                self.peer_eof = true;
                true
            }
            Ok(count) => {
                self.inbox.extend_from_slice(&scratch[..count]);
                !matches!(
                    self.protocol,
                    Protocol::Closing {
                        until_next_read: true
                    }
                )
            }
            Err(err) => err.kind() == ErrorKind::WouldBlock,
        }
    }

    fn pump<H: Handler>(&mut self, turn: &Turn<'_, H>) -> io::Result<bool> {
        loop {
            self.write_outbox(turn.now_ms, turn.config.http_idle_timeout_ms)?;
            if !self.outbox.is_empty() {
                return Ok(true);
            }
            match std::mem::replace(&mut self.after_flush, AfterFlush::Continue) {
                AfterFlush::Continue => {}
                AfterFlush::Close => return Ok(false),
                AfterFlush::DiscardInput => {
                    self.linger(false, turn.now_ms, turn.config.close_linger_ms)
                }
                AfterFlush::AwaitPeer => {
                    self.linger(true, turn.now_ms, turn.config.close_linger_ms)
                }
            }
            let Some(emit) = self.step(turn) else {
                return Ok(!self.peer_eof);
            };
            self.outbox = emit.bytes;
            self.after_flush = emit.after;
        }
    }

    fn linger(&mut self, until_next_read: bool, now_ms: u64, linger_ms: u64) {
        self.protocol = Protocol::Closing { until_next_read };
        self.deadline_ms = Some(now_ms.saturating_add(linger_ms));
    }

    fn write_outbox(&mut self, now_ms: u64, http_idle_timeout_ms: u64) -> io::Result<()> {
        let mut written = 0;
        while written < self.outbox.len() {
            match posix_net::write(&self.fd, &self.outbox[written..]) {
                Ok(count) => written += count,
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) => return Err(err),
            }
        }
        if written > 0 {
            self.outbox.drain(..written);
            self.deadline_ms = self
                .deadline_ms
                .map(|_| now_ms.saturating_add(http_idle_timeout_ms));
        }
        Ok(())
    }

    fn step<H: Handler>(&mut self, turn: &Turn<'_, H>) -> Option<Emit> {
        match &mut self.protocol {
            Protocol::Http { continue_sent } => {
                match parse_http_request(&self.inbox, turn.config.max_body_bytes) {
                    Ok((req, used)) => {
                        *continue_sent = false;
                        self.inbox.drain(..used);
                        Some(self.respond(&req, turn))
                    }
                    Err(HttpProtoError::Incomplete) => {
                        if *continue_sent || !awaits_continue(&self.inbox) {
                            return None;
                        }
                        *continue_sent = true;
                        Some(Emit::send(b"HTTP/1.1 100 Continue\r\n\r\n".to_vec()))
                    }
                    Err(err) => Some(refuse_malformed(err)),
                }
            }
            Protocol::WebSocket(ws) => ws.step(
                self.id,
                &mut self.inbox,
                turn.handler,
                turn.config.max_ws_message_bytes,
            ),
            Protocol::Closing { .. } => {
                self.inbox.clear();
                None
            }
        }
    }

    fn respond<H: Handler>(&mut self, req: &HttpRequest, turn: &Turn<'_, H>) -> Emit {
        let response = if req.method == "GET" && req.header_contains_token("upgrade", "websocket") {
            match validate_ws_upgrade(req) {
                Ok(accept_key) => match turn.handler.on_ws_upgrade(self.id, req) {
                    Ok(()) => return self.upgrade(accept_key),
                    Err(resp) => resp,
                },
                Err(resp) => resp,
            }
        } else {
            turn.handler.handle_http(req)
        };

        let head_only = req.method == "HEAD";
        if req.header_contains_token("connection", "close") {
            return Emit {
                bytes: response.with_header("Connection", "close").encode(head_only),
                after: AfterFlush::Close,
            };
        }
        Emit::send(response.encode(head_only))
    }

    /// Switches to WebSocket framing. `101 Switching Protocols` is formatted directly because
    /// RFC 9110 forbids `Content-Length` on 1xx informational responses.
    fn upgrade(&mut self, accept_key: String) -> Emit {
        self.protocol = Protocol::WebSocket(WsState::new());
        self.was_ws = true;
        self.deadline_ms = None;
        let head = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept_key}\r\n\r\n"
        );
        Emit::send(head.into_bytes())
    }
}

fn validate_ws_upgrade(req: &HttpRequest) -> Result<String, HttpResponse> {
    if !req.header_contains_token("connection", "upgrade") {
        return Err(HttpResponse::bad_request(
            "missing Connection: Upgrade header",
        ));
    }
    if req.header("sec-websocket-version") != Some("13") {
        return Err(
            HttpResponse::bad_request("unsupported Sec-WebSocket-Version")
                .with_header("Sec-WebSocket-Version", "13"),
        );
    }
    let key = req
        .header("sec-websocket-key")
        .filter(|k| !k.is_empty())
        .ok_or_else(|| HttpResponse::bad_request("missing Sec-WebSocket-Key"))?;
    Ok(ws_accept_key(key))
}

fn awaits_continue(inbox: &[u8]) -> bool {
    let head = inbox
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .and_then(|end| std::str::from_utf8(&inbox[..end]).ok())
        .unwrap_or_default();
    head.lines()
        .filter_map(|line| line.split_once(':'))
        .any(|(name, value)| {
            name.eq_ignore_ascii_case("expect") && value.trim().eq_ignore_ascii_case("100-continue")
        })
}

fn refuse_malformed(err: HttpProtoError) -> Emit {
    let response = match err {
        HttpProtoError::HeaderTooLarge => HttpResponse::text(
            431,
            "Request Header Fields Too Large",
            "request head too large",
        ),
        HttpProtoError::BodyTooLarge => {
            HttpResponse::text(413, "Payload Too Large", "request body too large")
        }
        HttpProtoError::Incomplete | HttpProtoError::Smuggling | HttpProtoError::BadRequest => {
            HttpResponse::bad_request("malformed HTTP request")
        }
    };
    Emit {
        bytes: response.with_header("Connection", "close").encode(false),
        after: AfterFlush::DiscardInput,
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    if let Some(msg) = payload.downcast_ref::<&str>() {
        msg
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        msg.as_str()
    } else {
        "non-string panic payload"
    }
}

fn report_ws_close_panic(conn_id: ConnId, payload: &(dyn std::any::Any + Send)) {
    let msg = panic_message(payload);
    eprintln!("poll-http1-ws: on_ws_close panicked for conn {}: {msg}", conn_id.0);
}

fn notify_ws_close<H: Handler>(handler: &H, conn_id: ConnId) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| handler.on_ws_close(conn_id))) {
        report_ws_close_panic(conn_id, &*payload);
    }
}

struct Reactor<H: Handler> {
    listener: OwnedFd,
    connections: Vec<Connection>,
    next_conn_id: u64,
    handler: H,
    config: ServerConfig,
    wake_rx: UnixStream,
    stop: Arc<AtomicBool>,
    accept_after_ms: u64,
    scratch: Vec<u8>,
}

impl<H: Handler> Reactor<H> {
    fn run(mut self) -> io::Result<()> {
        let result = loop {
            if self.stop.load(Ordering::SeqCst) {
                break Ok(());
            }
            if let Err(err) = self.turn() {
                break Err(err);
            }
        };
        for conn in &self.connections {
            if conn.was_ws {
                notify_ws_close(&self.handler, conn.id);
            }
        }
        result
    }

    fn turn(&mut self) -> io::Result<()> {
        let before_ms = posix_net::monotonic_ms()?;
        let mut fds = self.poll_set(before_ms);
        posix_net::poll(&mut fds, self.poll_timeout(before_ms))?;
        let now_ms = posix_net::monotonic_ms()?;
        let mut revents = fds.iter().map(|entry| entry.revents);
        if revents.next().is_some_and(|ready| ready != 0) {
            self.drain_wakes();
        }
        let accept_ready = revents.next().is_some_and(|ready| ready != 0);

        let turn = Turn {
            handler: &self.handler,
            config: &self.config,
            now_ms,
        };
        let scratch = &mut self.scratch;
        let handler = &self.handler;
        self.connections.retain_mut(|connection| {
            let ready = revents.next().unwrap_or(0);
            let keep = catch_unwind(AssertUnwindSafe(|| {
                connection.service(ready, scratch, &turn)
            }))
            .unwrap_or(false);
            if !keep && connection.was_ws {
                notify_ws_close(handler, connection.id);
            }
            keep
        });
        if accept_ready {
            self.accept_pending(now_ms);
        }
        Ok(())
    }

    fn poll_set(&self, now_ms: u64) -> Vec<PollFd> {
        let wake = PollFd {
            fd: self.wake_rx.as_raw_fd(),
            events: POLLIN,
            revents: 0,
        };
        let mut listener = self.listener.poll_fd(POLLIN);
        if self.connections.len() >= self.config.max_connections || now_ms < self.accept_after_ms {
            listener.fd = -1;
        }
        [wake, listener]
            .into_iter()
            .chain(self.connections.iter().map(Connection::poll_fd))
            .collect()
    }

    fn poll_timeout(&self, now_ms: u64) -> i32 {
        let accept_resumes = Some(self.accept_after_ms).filter(|at| *at > now_ms);
        self.connections
            .iter()
            .filter_map(|connection| connection.deadline_ms)
            .chain(accept_resumes)
            .min()
            .map_or(-1, |at| {
                i32::try_from(at.saturating_sub(now_ms)).unwrap_or(i32::MAX)
            })
    }

    fn drain_wakes(&mut self) {
        let mut buf = [0u8; 256];
        while self.wake_rx.read(&mut buf).is_ok_and(|count| count > 0) {}
    }

    fn accept_pending(&mut self, now_ms: u64) {
        while self.connections.len() < self.config.max_connections {
            match posix_net::accept(&self.listener) {
                Ok(fd) => {
                    let id = ConnId(self.next_conn_id);
                    self.next_conn_id = self.next_conn_id.wrapping_add(1);
                    self.connections.push(Connection::new(
                        id,
                        fd,
                        now_ms,
                        self.config.http_idle_timeout_ms,
                    ));
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => return,
                Err(err) if err.kind() == ErrorKind::ConnectionAborted => {}
                Err(_) => {
                    self.accept_after_ms = now_ms.saturating_add(self.config.accept_backoff_ms);
                    return;
                }
            }
        }
    }
}

/// Builder for a single-threaded `poll(2)` HTTP/1.1 + WebSocket server.
pub struct Server<H: Handler> {
    addr: SocketAddrV4,
    handler: H,
    config: ServerConfig,
}

impl<H: Handler> Server<H> {
    /// Creates a new server configured to bind `addr` with default [`ServerConfig`].
    pub fn new(addr: SocketAddrV4, handler: H) -> Self {
        Self {
            addr,
            handler,
            config: ServerConfig::default(),
        }
    }

    /// Replaces the server's [`ServerConfig`].
    #[must_use]
    pub fn with_config(mut self, config: ServerConfig) -> Self {
        self.config = config;
        self
    }

    fn build_reactor(self) -> io::Result<(Reactor<H>, SocketAddrV4, Arc<AtomicBool>, Waker)> {
        let listener = posix_net::listen_ipv4(
            *self.addr.ip(),
            self.addr.port(),
            self.config.listen_backlog,
        )?;
        let local_addr = SocketAddrV4::new(*self.addr.ip(), posix_net::local_port(&listener)?);
        let (wake_tx, wake_rx) = UnixStream::pair()?;
        wake_tx.set_nonblocking(true)?;
        wake_rx.set_nonblocking(true)?;
        let waker = Waker {
            tx: Arc::new(wake_tx),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let chunk_size = self.config.read_chunk_bytes.max(1);
        let reactor = Reactor {
            listener,
            connections: Vec::new(),
            next_conn_id: 1,
            handler: self.handler,
            config: self.config,
            wake_rx,
            stop: Arc::clone(&stop),
            accept_after_ms: 0,
            scratch: vec![0u8; chunk_size],
        };
        Ok((reactor, local_addr, stop, waker))
    }

    /// Binds `addr` and spawns the single-threaded reactor on a dedicated background thread.
    pub fn spawn(self) -> io::Result<ServerHandle> {
        let (reactor, local_addr, stop, waker) = self.build_reactor()?;
        let thread = std::thread::Builder::new()
            .name("poll-http1-ws".into())
            .spawn(move || reactor.run())?;
        Ok(ServerHandle {
            local_addr,
            stop,
            waker,
            thread: Some(thread),
        })
    }

    /// Binds `addr` and runs the reactor loop on the calling thread until an I/O error occurs.
    pub fn run(self) -> io::Result<()> {
        let (reactor, _, _, _) = self.build_reactor()?;
        reactor.run()
    }
}

/// Handle to a running background [`Server`]. Dropping it requests shutdown without blocking.
#[must_use = "dropping ServerHandle stops the server"]
pub struct ServerHandle {
    local_addr: SocketAddrV4,
    stop: Arc<AtomicBool>,
    waker: Waker,
    thread: Option<JoinHandle<io::Result<()>>>,
}

impl ServerHandle {
    /// Returns the bound address, including the kernel-assigned port when port `0` was requested.
    pub fn local_addr(&self) -> SocketAddrV4 {
        self.local_addr
    }

    /// Returns a cloneable [`Waker`] that wakes the reactor loop from any thread.
    pub fn waker(&self) -> Waker {
        self.waker.clone()
    }

    /// Wakes the reactor loop immediately.
    pub fn wake(&self) {
        self.waker.wake();
    }

    /// Requests a stop without waiting for the reactor thread to exit.
    pub fn cancel(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.waker.wake();
    }

    /// Blocks until the reactor thread exits.
    pub fn wait(mut self) -> io::Result<()> {
        match self.thread.take().map(JoinHandle::join) {
            Some(Ok(result)) => result,
            Some(Err(_)) => Err(io::Error::other("reactor thread panicked")),
            None => Ok(()),
        }
    }

    /// Requests shutdown, closes the listener and all connections, and waits for clean exit.
    pub fn shutdown(self) -> io::Result<()> {
        self.cancel();
        self.wait()
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.cancel();
    }
}
