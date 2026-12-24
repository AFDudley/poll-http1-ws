//! Minimal HTTP/1.1 + WebSocket echo server listening on `127.0.0.1:8080`.
//!
//! Endpoints:
//! - `GET /health` -> `200 OK` JSON `{"ok":true}`
//! - `POST /echo`  -> `200 OK` echoing the request body
//! - `GET /ws`     -> RFC 6455 WebSocket upgrade echoing text and binary frames
//!
//! Run with: `cargo run --example echo_server`

use std::net::{Ipv4Addr, SocketAddrV4};

use poll_http1_ws::{
    ConnId, Handler, HttpRequest, HttpResponse, Server, WsAction, WsFrame,
};

struct EchoHandler;

impl Handler for EchoHandler {
    fn handle_http(&self, req: &HttpRequest) -> HttpResponse {
        match (req.method.as_str(), req.path()) {
            ("GET" | "HEAD", "/health") => HttpResponse::json(200, "OK", r#"{"ok":true}"#),
            ("POST", "/echo") => {
                let content_type = req
                    .header("content-type")
                    .unwrap_or("application/octet-stream");
                HttpResponse::ok(content_type, req.body.clone())
            }
            (_, "/health") => HttpResponse::method_not_allowed("GET, HEAD"),
            (_, "/echo") => HttpResponse::method_not_allowed("POST"),
            (_, "/ws") => HttpResponse::bad_request("WebSocket upgrade required"),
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
    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080);
    eprintln!("listening on http://{addr} (GET /health, POST /echo, GET /ws)");
    Server::new(addr, EchoHandler).run()
}
