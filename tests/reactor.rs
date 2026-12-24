//! Live loopback TCP/HTTP/1.1/WebSocket integration tests for the `poll(2)` reactor.

use std::collections::{HashMap, VecDeque};
use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddrV4, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use poll_http1_ws::{
    ConnId, Handler, HttpRequest, HttpResponse, Server, ServerConfig, ServerHandle, WsAction,
    WsFrame, WS_CLOSE_POLICY_VIOLATION,
};

#[derive(Default, Clone)]
struct SharedState {
    outbound: Arc<Mutex<HashMap<ConnId, VecDeque<WsAction>>>>,
    active_ws: Arc<Mutex<Vec<ConnId>>>,
    closed_ws_count: Arc<AtomicUsize>,
}

impl SharedState {
    fn push_all(&self, action: WsAction) {
        let ids: Vec<ConnId> = self.active_ws.lock().unwrap().clone();
        let mut out = self.outbound.lock().unwrap();
        for id in ids {
            out.entry(id).or_default().push_back(action.clone());
        }
    }
}

struct TestHandler {
    state: SharedState,
}

impl Handler for TestHandler {
    fn handle_http(&self, req: &HttpRequest) -> HttpResponse {
        match (req.method.as_str(), req.path()) {
            ("GET" | "HEAD", "/health") => HttpResponse::json(200, "OK", r#"{"ok":true}"#),
            ("POST", "/echo") => {
                let ct = req
                    .header("content-type")
                    .unwrap_or("application/octet-stream");
                HttpResponse::ok(ct, req.body.clone())
            }
            ("GET", "/big") => {
                let big: Vec<u8> = (0..2_500_000_u32).map(|i| i.to_le_bytes()[0]).collect();
                HttpResponse::ok("application/octet-stream", big)
            }
            ("GET", "/panic") => panic!("intentional http handler panic"),
            (_, "/health") => HttpResponse::method_not_allowed("GET, HEAD"),
            (_, "/echo") => HttpResponse::method_not_allowed("POST"),
            _ => HttpResponse::not_found(),
        }
    }

    fn on_ws_upgrade(&self, conn: ConnId, req: &HttpRequest) -> Result<(), HttpResponse> {
        match req.path() {
            "/ws" => {
                self.state.active_ws.lock().unwrap().push(conn);
                Ok(())
            }
            "/ws/forbidden" => Err(HttpResponse::text(403, "Forbidden", "forbidden")),
            _ => Err(HttpResponse::not_found()),
        }
    }

    fn on_ws_frame(&self, _conn: ConnId, frame: WsFrame) -> WsAction {
        if let Some(text) = frame.as_text() {
            match text {
                "panic" => panic!("intentional ws handler panic"),
                "reject" => WsAction::Many(vec![
                    WsAction::Text("denied".to_owned()),
                    WsAction::Close {
                        code: WS_CLOSE_POLICY_VIOLATION,
                        reason: "policy".to_owned(),
                    },
                ]),
                other => WsAction::Text(format!("echo:{other}")),
            }
        } else {
            WsAction::Binary(frame.payload)
        }
    }

    fn poll_ws_outbound(&self, conn: ConnId) -> WsAction {
        self.state
            .outbound
            .lock()
            .unwrap()
            .get_mut(&conn)
            .and_then(VecDeque::pop_front)
            .unwrap_or(WsAction::None)
    }

    fn on_ws_close(&self, conn: ConnId) {
        self.state.active_ws.lock().unwrap().retain(|id| *id != conn);
        self.state.outbound.lock().unwrap().remove(&conn);
        self.state.closed_ws_count.fetch_add(1, Ordering::SeqCst);
    }
}

fn start_with_config(config: ServerConfig) -> (ServerHandle, SharedState) {
    let state = SharedState::default();
    let handler = TestHandler {
        state: state.clone(),
    };
    let handle = Server::new(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0), handler)
        .with_config(config)
        .spawn()
        .expect("start server");
    (handle, state)
}

fn start() -> (ServerHandle, SharedState) {
    start_with_config(ServerConfig::default())
}

struct Response {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.head
            .lines()
            .filter_map(|line| line.split_once(": "))
            .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then_some(value))
    }
}

struct Client {
    stream: TcpStream,
    inbox: Vec<u8>,
}

impl Client {
    fn connect(server: &ServerHandle) -> Self {
        let stream = TcpStream::connect(server.local_addr()).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("read timeout");
        Self {
            stream,
            inbox: Vec::new(),
        }
    }

    fn send(&mut self, bytes: impl AsRef<[u8]>) {
        self.stream.write_all(bytes.as_ref()).expect("client write");
    }

    fn fill(&mut self) -> bool {
        let mut buf = [0u8; 65536];
        let count = self.stream.read(&mut buf).expect("client read");
        self.inbox.extend_from_slice(&buf[..count]);
        count > 0
    }

    fn take(&mut self, count: usize) -> Vec<u8> {
        while self.inbox.len() < count {
            assert!(self.fill(), "connection closed early");
        }
        self.inbox.drain(..count).collect()
    }

    fn read_head(&mut self) -> String {
        loop {
            if let Some(end) = self.inbox.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = self.take(end + 4);
                return String::from_utf8(head).expect("UTF-8 head");
            }
            assert!(self.fill(), "connection closed before response head");
        }
    }

    fn read_response(&mut self, has_body: bool) -> Response {
        let head = self.read_head();
        let status = head[9..12].parse().expect("status code");
        let mut response = Response {
            status,
            head,
            body: Vec::new(),
        };
        if has_body {
            let len = response.header("content-length").expect("content length");
            response.body = self.take(len.parse().expect("numeric length"));
        }
        response
    }

    fn get(&mut self, target: &str) -> Response {
        self.send(format!("GET {target} HTTP/1.1\r\nHost: localhost\r\n\r\n"));
        self.read_response(true)
    }

    fn assert_closed_after_eof(&mut self) {
        self.stream.shutdown(Shutdown::Write).expect("half-close");
        self.assert_closed();
    }

    fn assert_closed(&mut self) {
        while self.fill() {}
        assert_eq!(self.inbox, b"", "unexpected trailing bytes before close");
    }

    fn upgrade(server: &ServerHandle, path: &str) -> Self {
        let mut client = Self::connect(server);
        client.send(format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive, Upgrade\r\n\
             Upgrade: WebSocket\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
        ));
        let response = client.read_response(false);
        assert_eq!(response.status, 101, "{}", response.head);
        assert_eq!(
            response.header("sec-websocket-accept"),
            Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
        );
        assert_eq!(response.header("content-length"), None);
        client
    }

    fn read_frame(&mut self) -> (u8, Vec<u8>) {
        let head = self.take(2);
        assert_eq!(head[1] & 0x80, 0, "server frames must be unmasked");
        let len = match head[1] {
            126 => self.take(2),
            127 => self.take(8),
            short => vec![short],
        };
        let len = len.iter().fold(0, |n, b| (n << 8) | usize::from(*b));
        (head[0], self.take(len))
    }

    fn read_close(&mut self) -> u16 {
        let (head, payload) = self.read_frame();
        assert_eq!(head, 0x88, "expected a close frame");
        u16::from_be_bytes([payload[0], payload[1]])
    }
}

fn masked_frame(head: u8, payload: &[u8]) -> Vec<u8> {
    let mask = [0x12, 0x34, 0x56, 0x78];
    let mut out = vec![head];
    match payload.len() {
        n @ 0..=125 => out.push(0x80 | n as u8),
        n @ 126..=0xffff => {
            out.push(0x80 | 126);
            out.extend((n as u16).to_be_bytes());
        }
        n => {
            out.push(0x80 | 127);
            out.extend((n as u64).to_be_bytes());
        }
    }
    out.extend(mask);
    out.extend(payload.iter().zip(mask.iter().cycle()).map(|(b, m)| b ^ m));
    out
}

#[test]
fn keep_alive_pipelining_head_and_connection_close() {
    let (server, _) = start();
    let mut client = Client::connect(&server);
    let expected = client.get("/health");
    assert_eq!(expected.status, 200);
    assert_eq!(expected.header("content-type"), Some("application/json"));
    assert_eq!(expected.body, br#"{"ok":true}"#);

    let get = "GET /health HTTP/1.1\r\nHost: x\r\n\r\n";
    client.send(format!("{get}HEAD /health HTTP/1.1\r\nHo"));
    assert_eq!(client.read_response(true).body, expected.body);
    client.send("st: x\r\n\r\nGET /health HTTP/1.1\r\nConnection: Close\r\n\r\n");
    let head = client.read_response(false);
    let len = expected.body.len().to_string();
    assert_eq!(head.header("content-length"), Some(len.as_str()));
    let last = client.read_response(true);
    assert_eq!(last.header("connection"), Some("close"));
    client.assert_closed();
    server.shutdown().expect("clean shutdown");
}

#[test]
fn post_echo_large_body_and_status_codes() {
    let (server, _) = start();
    let mut client = Client::connect(&server);

    let payload = b"hello\0world\xff";
    client.send(format!(
        "POST /echo HTTP/1.1\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    ));
    client.send(payload);
    let echoed = client.read_response(true);
    assert_eq!(echoed.status, 200);
    assert_eq!(echoed.body, payload);

    // Multi-megabyte response exercises non-blocking partial writes across poll turns.
    let big = client.get("/big");
    assert_eq!(big.status, 200);
    let expected_big: Vec<u8> = (0..2_500_000_u32).map(|i| i.to_le_bytes()[0]).collect();
    assert!(big.body == expected_big, "large response corrupted");

    assert_eq!(client.get("/missing").status, 404);
    client.send("POST /health HTTP/1.1\r\n\r\n");
    let mna = client.read_response(true);
    assert_eq!(mna.status, 405);
    assert_eq!(mna.header("allow"), Some("GET, HEAD"));

    server.shutdown().expect("clean shutdown");
}

#[test]
fn malformed_smuggling_and_oversized_requests_are_refused_and_closed() {
    let config = ServerConfig {
        max_body_bytes: 1024,
        ..ServerConfig::default()
    };
    let (server, _) = start_with_config(config);
    let oversized = "POST /echo HTTP/1.1\r\nContent-Length: 1025\r\n\r\n";
    let long_header = format!("GET / HTTP/1.1\r\nX: {}\r\n\r\n", "a".repeat(9_000));
    for (request, status) in [
        ("nonsense\r\n\r\n", 400),
        ("POST /echo HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n", 400),
        (
            "POST /echo HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
            400,
        ),
        (oversized, 413),
        (long_header.as_str(), 431),
    ] {
        let mut client = Client::connect(&server);
        client.send(request);
        client.send([b'x'; 1000]);
        let response = client.read_response(true);
        assert_eq!(response.status, status, "{}", response.head);
        assert_eq!(response.header("connection"), Some("close"));
        client.assert_closed_after_eof();
    }
    server.shutdown().expect("clean shutdown");
}

#[test]
fn expect_continue_is_answered_before_body() {
    let (server, _) = start();
    let mut client = Client::connect(&server);
    client.send(
        "POST /echo HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\n",
    );
    assert_eq!(client.read_head(), "HTTP/1.1 100 Continue\r\n\r\n");
    client.send("hello");
    let resp = client.read_response(true);
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, b"hello");
    server.shutdown().expect("clean shutdown");
}

#[test]
fn websocket_upgrade_validation_and_rejection() {
    let (server, _) = start();
    let mut client = Client::connect(&server);

    // Wrong Sec-WebSocket-Version -> 400 + Sec-WebSocket-Version: 13
    client.send(
        "GET /ws HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 8\r\nSec-WebSocket-Key: abc\r\n\r\n",
    );
    let bad_ver = client.read_response(true);
    assert_eq!(bad_ver.status, 400);
    assert_eq!(bad_ver.header("sec-websocket-version"), Some("13"));

    // Missing Sec-WebSocket-Key -> 400
    client.send(
        "GET /ws HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n",
    );
    assert_eq!(client.read_response(true).status, 400);

    // Handler rejects upgrade -> 403
    client.send(
        "GET /ws/forbidden HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
    );
    assert_eq!(client.read_response(true).status, 403);

    // Unknown WS route -> 404
    client.send(
        "GET /nope HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
    );
    assert_eq!(client.read_response(true).status, 404);

    server.shutdown().expect("clean shutdown");
}

#[test]
fn websocket_echo_fragments_control_frames_and_close() {
    let (server, state) = start();
    let mut client = Client::upgrade(&server, "/ws");

    // Fragmented text frame interleaved with ping + unsolicited pong, split across TCP writes.
    let bytes = [
        masked_frame(0x01, b"hel"),
        masked_frame(0x89, b"ping-body"),
        masked_frame(0x00, b"lo "),
        masked_frame(0x8a, b"unsolicited pong"),
        masked_frame(0x80, b"world"),
    ]
    .concat();
    for chunk in bytes.chunks(5) {
        client.send(chunk);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(client.read_frame(), (0x8a, b"ping-body".to_vec()));
    assert_eq!(client.read_frame(), (0x81, b"echo:hello world".to_vec()));

    // Binary echo
    client.send(masked_frame(0x82, &[0x00, 0xde, 0xad, 0xbe, 0xef]));
    assert_eq!(
        client.read_frame(),
        (0x82, vec![0x00, 0xde, 0xad, 0xbe, 0xef])
    );

    // Client-initiated close
    client.send(masked_frame(
        0x88,
        &[&1000_u16.to_be_bytes()[..], b"bye"].concat(),
    ));
    assert_eq!(client.read_close(), 1000);
    client.assert_closed();

    server.shutdown().expect("clean shutdown");
    assert_eq!(state.closed_ws_count.load(Ordering::SeqCst), 1);
}

#[test]
fn websocket_server_initiated_close_and_peer_ack() {
    let (server, state) = start();
    let mut client = Client::upgrade(&server, "/ws");
    client.send(masked_frame(0x81, b"reject"));
    assert_eq!(client.read_frame(), (0x81, b"denied".to_vec()));
    assert_eq!(client.read_close(), WS_CLOSE_POLICY_VIOLATION);

    let ack_started = Instant::now();
    client.send(masked_frame(0x88, &WS_CLOSE_POLICY_VIOLATION.to_be_bytes()));
    client.assert_closed();
    assert!(ack_started.elapsed() < Duration::from_millis(500));

    server.shutdown().expect("clean shutdown");
    assert_eq!(state.closed_ws_count.load(Ordering::SeqCst), 1);
}

#[test]
fn websocket_protocol_violations_close_with_rfc6455_codes() {
    let max_msg = 64 * 1024;
    let config = ServerConfig {
        max_ws_message_bytes: max_msg,
        ..ServerConfig::default()
    };
    let (server, _) = start_with_config(config);
    let half = vec![b'a'; max_msg / 2 + 1];
    for (bytes, code) in [
        (vec![0x81, 0x01, b'a'], 1002),
        (masked_frame(0x83, b""), 1002),
        (masked_frame(0x80, b"stray continuation"), 1002),
        ([masked_frame(0x01, b"a"), masked_frame(0x81, b"b")].concat(), 1002),
        (masked_frame(0x88, b"x"), 1002),
        (masked_frame(0x81, &[0xff, 0xfe]), 1007),
        (masked_frame(0x81, &vec![b'a'; max_msg + 1])[..14].to_vec(), 1009),
        ([masked_frame(0x01, &half), masked_frame(0x80, &half)].concat(), 1009),
    ] {
        let mut client = Client::upgrade(&server, "/ws");
        client.send(bytes);
        assert_eq!(client.read_close(), code);
        client.assert_closed_after_eof();
    }
    server.shutdown().expect("clean shutdown");
}

#[test]
fn websocket_server_push_via_waker() {
    let (server, state) = start();
    let waker = server.waker();
    let mut client = Client::upgrade(&server, "/ws");

    // Let the reactor settle into blocking poll(2).
    std::thread::sleep(Duration::from_millis(50));
    let pushed = Instant::now();
    state.push_all(WsAction::Text("server-push".to_owned()));
    waker.wake();

    assert_eq!(client.read_frame(), (0x81, b"server-push".to_vec()));
    assert!(pushed.elapsed() < Duration::from_secs(1));

    server.shutdown().expect("clean shutdown");
    client.assert_closed();
}

#[test]
fn handler_panic_drops_only_its_own_connection() {
    let (server, _) = start();
    let mut http_bystander = Client::connect(&server);
    let mut http_victim = Client::connect(&server);
    http_victim.send("GET /panic HTTP/1.1\r\nHost: x\r\n\r\n");
    http_victim.assert_closed();
    assert_eq!(http_bystander.get("/health").status, 200);

    let mut ws_bystander = Client::upgrade(&server, "/ws");
    let mut ws_victim = Client::upgrade(&server, "/ws");
    ws_victim.send(masked_frame(0x81, b"panic"));
    ws_victim.assert_closed();

    ws_bystander.send(masked_frame(0x81, b"still-alive"));
    assert_eq!(ws_bystander.read_frame(), (0x81, b"echo:still-alive".to_vec()));

    server.shutdown().expect("clean shutdown");
}

#[test]
fn shutdown_releases_the_port() {
    let (server, _) = start();
    let addr = server.local_addr();
    server.shutdown().expect("clean shutdown");
    let err = TcpStream::connect(addr).expect_err("listener must be closed");
    assert_eq!(err.kind(), ErrorKind::ConnectionRefused);
}
