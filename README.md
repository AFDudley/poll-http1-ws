# poll-http1-ws

A **zero-dependency** Linux `poll(2)` HTTP/1.1 and RFC 6455 WebSocket server crate in Rust + C, whose HTTP/1.1 parser/formatter, WebSocket handshake/frame codec, and POSIX C shim are emitted and checked by Lean 4.

## Design Rationale

Modern web services deployed behind a TLS-terminating reverse proxy (Caddy, nginx, Cloudflare Tunnel) rarely need an entire multi-threaded async runtime, TLS stack, HTTP/2 state machine, and hundreds of transitive crates just to accept HTTP/1.1 and WebSocket traffic over loopback or a private network.

`poll-http1-ws` provides a minimal, auditable transport layer with:

- **Zero external crate dependencies** — `[dependencies]` is completely empty (not even `libc`, `base64`, `sha1`, or `tokio`).
- **Single-threaded `poll(2)` reactor** — bounded memory per connection (each connection produces its next output only after its current outbox flushes), panic isolation per connection, configurable limits, and clean shutdown via a non-blocking wake pipe + atomic stop flag.
- **Lean 4 emitted protocol boundary** — `src/http1.rs`, `src/ws.rs`, and `c/posix_net.c` are generated from typed Lean 4 emitters in [`lean/`](lean/) and verified byte-for-byte in CI via `emit-net --check`.
- **Safe RAII POSIX wrapper** — `c/posix_net.c` (`pnet_*` symbols, compiled under `-std=c11 -D_GNU_SOURCE -Wall -Wextra -Werror -O2`) exposes only 8 minimal syscalls (`socket`/`bind`/`listen`, `accept4`, `poll`, `read`, `write`, `close`, `clock_gettime`, `getrandom`), wrapped in `OwnedFd` with documented `// SAFETY:` invariants.

## Anti-Smuggling & Protocol Guarantees

### HTTP/1.1 (`src/http1.rs`)
- **Strict `Content-Length` framing only** — `Transfer-Encoding` is unconditionally rejected as `HttpProtoError::Smuggling` (eliminating CL.TE / TE.CL request smuggling).
- **No duplicate `Content-Length`** — repeated `Content-Length` headers (even with identical values) are rejected as `Smuggling`.
- **No obsolete header folding** — lines beginning with space or tab are rejected as `Smuggling`.
- **Strict RFC 9110 header tokens & control-character rejection** — whitespace before `:`, non-token header names, bare CR/LF, NUL, DEL, and non-UTF-8 headers are rejected as `BadRequest`.
- **Bounded request head & body** — request heads (including `\r\n\r\n`) are capped at 8192 bytes (`431`), and `Content-Length` is validated against `ServerConfig::max_body_bytes` (`413`) before buffering the body.
- **Header-injection-proof response formatter** — `format_http_response` strips control characters from status reason phrases and header names/values so callers cannot inject extra header lines.
- **Graceful refusal linger** — malformed/oversized responses send `Connection: close` and discard trailing client bytes briefly to avoid premature TCP `RST` before the client reads the error response.

### RFC 6455 WebSocket (`src/ws.rs` + `src/reactor.rs`)
- **Self-contained handshake** — pure Rust SHA-1 and RFC 4648 Base64 for `Sec-WebSocket-Accept`, strict `Upgrade: websocket`, `Connection: Upgrade`, `Sec-WebSocket-Version: 13`, and non-empty `Sec-WebSocket-Key` checks.
- **Strict client frame validation** — rejects unmasked client frames (`1002`), non-zero RSV bits (`1002`), reserved opcodes (`1002`), fragmented or >125-byte control frames (`1002`), non-minimal or MSB-set extended payload lengths (`1002`), invalid UTF-8 in text frames (`1007`), and frames/reassembled messages exceeding `max_ws_message_bytes` (`1009`, checked from the frame header before buffering).
- **Automatic control frame & fragment handling** — the reactor transparently answers Ping with Pong, handles Close handshakes, and reassembles fragmented Text/Binary messages before invoking `Handler::on_ws_frame`.

## Quick Start

Add `poll-http1-ws` to your `Cargo.toml` and implement [`Handler`](src/reactor.rs):

```rust
use std::net::{Ipv4Addr, SocketAddrV4};
use poll_http1_ws::{ConnId, Handler, HttpRequest, HttpResponse, Server, WsAction, WsFrame};

struct MyHandler;

impl Handler for MyHandler {
    fn handle_http(&self, req: &HttpRequest) -> HttpResponse {
        match (req.method.as_str(), req.path()) {
            ("GET" | "HEAD", "/health") => HttpResponse::json(200, "OK", r#"{"ok":true}"#),
            ("POST", "/echo") => HttpResponse::ok("application/octet-stream", req.body.clone()),
            _ => HttpResponse::not_found(),
        }
    }

    fn on_ws_upgrade(&self, _conn: ConnId, req: &HttpRequest) -> Result<(), HttpResponse> {
        if req.path() == "/ws" {
            Ok(())
        } else {
            Err(HttpResponse::not_found())
        }
    }

    fn on_ws_frame(&self, _conn: ConnId, frame: WsFrame) -> WsAction {
        if let Some(text) = frame.as_text() {
            WsAction::Text(text.to_owned())
        } else {
            WsAction::Binary(frame.payload)
        }
    }
}

fn main() -> std::io::Result<()> {
    Server::new(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080), MyHandler).run()
}
```

### Running the Included Example

```bash
cargo run --example echo_server
```

Then test HTTP and WebSocket endpoints:

```bash
curl -i http://127.0.0.1:8080/health
curl -i -X POST --data 'hello world' http://127.0.0.1:8080/echo
```

Use `Server::spawn` instead of `Server::run` when you want a [`ServerHandle`](src/reactor.rs) with `local_addr()`, `waker()` (for pushing asynchronous WebSocket messages from background threads via `Handler::poll_ws_outbound`), and `shutdown()`.

## Edge Proxy Deployment Guide

`poll-http1-ws` intentionally omits TLS, HTTP/2, HTTP/3, and chunked transfer decoding. Deploy it bound to `127.0.0.1` behind an edge reverse proxy that terminates TLS and normalizes upstream requests to HTTP/1.1 with `Content-Length`.

### nginx

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      '';
}

server {
    listen 443 ssl http2;
    server_name example.com;

    # ssl_certificate / ssl_certificate_key ...

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;

        # Buffer request bodies so nginx forwards a Content-Length upstream
        # instead of Transfer-Encoding: chunked.
        proxy_request_buffering on;
        proxy_read_timeout 3600s;
    }
}
```

### Caddy

Caddy automatically speaks HTTP/1.1 upstream, handles WebSocket upgrades, and manages TLS certificates:

```caddyfile
example.com {
    reverse_proxy 127.0.0.1:8080 {
        flush_interval -1
    }
}
```

### Cloudflare Tunnel

```bash
cloudflared tunnel --url http://127.0.0.1:8080
```

## Scope & Limitations

- **Linux only** — relies on Linux `accept4(2)`, `SOCK_NONBLOCK | SOCK_CLOEXEC`, `poll(2)`, `CLOCK_MONOTONIC`, and `getrandom(2)`.
- **IPv4 TCP** — `Server` binds `std::net::SocketAddrV4`.
- **HTTP/1.1 with `Content-Length` framing** — `HTTP/1.0`, `Transfer-Encoding: chunked`, and TLS are intentionally out of scope.
- **Single-threaded inline handlers** — handlers execute directly on the reactor thread and must not block on slow network or disk I/O; offload blocking work to dedicated worker threads and wake the reactor with [`Waker::wake`](src/reactor.rs).

## Lean 4 Verification

The three generated files are produced from Lean 4 sources in [`lean/`](lean/):

| Generated File | Lean 4 Emitter | Machine-Checked Properties |
| --- | --- | --- |
| `src/http1.rs` | `PollHttp1Ws.Http1` | `httpModuleCert`: zero `unsafe fn` declarations; all required public types/functions present in rendered lines |
| `src/ws.rs` | `PollHttp1Ws.Ws` | `wsModuleCert`: zero `unsafe fn` declarations; all required public types/functions present in rendered lines |
| `c/posix_net.c` | `PollHttp1Ws.PosixNet` | `posixNet_safe`: required headers (`<poll.h>`, `<sys/random.h>`), all 8 `pnet_*` exports, `SOCK_NONBLOCK`, `SOCK_CLOEXEC`, `getrandom(`, and absence of `system(`, `popen(`, `rand(`, `strcpy(` |

Build the Lean 4 emitters and verify byte-identical output:

```bash
(cd lean && lake build)
./scripts/verify_emit.sh
```

To regenerate after editing a Lean emitter:

```bash
./lean/.lake/build/bin/emit-net --write --root .
```

## Testing

```bash
cargo test
cargo build --examples
cargo clippy --all-targets -- -D warnings
```

## License

Copyright (c) 2026 Arthur Frederick Dudley. All rights reserved.

If you would like to request a different license, please open an issue or contact the author directly.
