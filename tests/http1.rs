//! Anti-smuggling and wire-format tests for the Lean-emitted HTTP/1.1 codec (`src/http1.rs`).

use poll_http1_ws::{
    format_http_response, parse_http_request, HttpProtoError, HttpRequest,
};

const MAX_BODY: usize = 1024;

fn parse(raw: &str) -> Result<(HttpRequest, usize), HttpProtoError> {
    parse_http_request(raw.as_bytes(), MAX_BODY)
}

fn refuses(header_lines: &str, want: HttpProtoError) {
    let raw = format!("GET / HTTP/1.1\r\n{header_lines}\r\n");
    assert_eq!(parse(&raw), Err(want), "{raw:?}");
}

fn request_with_head_len(len: usize) -> String {
    let (start, end) = ("GET / HTTP/1.1\r\nX: ", "\r\n\r\n");
    let raw = format!("{start}{}{end}", "a".repeat(len - start.len() - end.len()));
    assert_eq!(raw.len(), len);
    raw
}

#[test]
fn get_lowercases_names_and_trims_values() {
    let raw = "GET /a?b=c HTTP/1.1\r\nHost:example.com\r\nX-Mixed-Case: \t A b \t\r\n\r\n";
    let (req, used) = parse(raw).expect("valid GET");
    assert_eq!((req.method.as_str(), req.target.as_str()), ("GET", "/a?b=c"));
    assert_eq!(req.path(), "/a");
    assert_eq!(req.query(), Some("b=c"));
    assert_eq!(req.header("Host"), Some("example.com"));
    assert_eq!(req.header("x-mixed-case"), Some("A b"));
    let want = [("host", "example.com"), ("x-mixed-case", "A b")];
    assert_eq!(req.headers, want.map(|(k, v)| (k.to_owned(), v.to_owned())));
    assert!(req.body.is_empty());
    assert_eq!(used, raw.len());
}

#[test]
fn request_without_headers_parses() {
    let (req, used) = parse("GET / HTTP/1.1\r\n\r\n").expect("valid GET");
    assert!(req.headers.is_empty());
    assert_eq!(req.path(), "/");
    assert_eq!(req.query(), None);
    assert_eq!(used, 18);
}

#[test]
fn post_body_is_binary_safe() {
    let mut raw = b"POST /upload HTTP/1.1\r\nContent-Length: 6\r\n\r\n".to_vec();
    raw.extend_from_slice(b"\0\xff\r\n\r\n");
    let (req, used) = parse_http_request(&raw, MAX_BODY).expect("valid POST");
    assert_eq!(req.method, "POST");
    assert_eq!(req.body, b"\0\xff\r\n\r\n");
    assert_eq!(used, raw.len());
}

#[test]
fn every_strict_prefix_is_incomplete() {
    let raw = "POST /u HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello";
    for n in 0..raw.len() {
        assert_eq!(parse(&raw[..n]), Err(HttpProtoError::Incomplete), "prefix {n}");
    }
    assert!(parse(raw).is_ok());
}

#[test]
fn pipelined_requests_are_split_at_the_consumed_offset() {
    let first = "POST /1 HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc";
    let raw = format!("{first}GET /2 HTTP/1.1\r\n\r\n");
    let (req, used) = parse(&raw).expect("first request");
    assert_eq!(req.body, b"abc");
    assert_eq!(used, first.len());
    let (next, rest) = parse(&raw[used..]).expect("second request");
    assert_eq!(next.target, "/2");
    assert_eq!(used + rest, raw.len());
}

#[test]
fn transfer_encoding_is_smuggling() {
    refuses("Transfer-Encoding: chunked\r\n", HttpProtoError::Smuggling);
    refuses("tRANSFER-eNCODING: identity\r\n", HttpProtoError::Smuggling);
    refuses(
        "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n",
        HttpProtoError::Smuggling,
    );
}

#[test]
fn duplicate_content_length_is_smuggling() {
    refuses(
        "Content-Length: 0\r\nContent-Length: 0\r\n",
        HttpProtoError::Smuggling,
    );
    refuses(
        "Content-Length: 1\r\ncontent-length: 2\r\n",
        HttpProtoError::Smuggling,
    );
    refuses(
        "Content-Length: x\r\nContent-Length: 0\r\n",
        HttpProtoError::Smuggling,
    );
}

#[test]
fn folded_header_lines_are_smuggling() {
    refuses("X: a\r\n b\r\n", HttpProtoError::Smuggling);
    refuses("X: a\r\n\tb\r\n", HttpProtoError::Smuggling);
    refuses(" Host: a\r\n", HttpProtoError::Smuggling);
}

#[test]
fn non_decimal_content_length_is_bad_request() {
    for v in ["", "+1", "-1", "0x1", "1 1", "1,1", "1.0", "abc", "\u{0661}"] {
        refuses(
            &format!("Content-Length: {v}\r\n"),
            HttpProtoError::BadRequest,
        );
    }
}

#[test]
fn malformed_header_lines_are_bad_requests() {
    let lines = [
        "NoColon",
        ": v",
        "Transfer-Encoding : chunked",
        "Content-Length\t: 1",
        "X\0: v",
    ];
    for line in lines {
        refuses(&format!("{line}\r\n"), HttpProtoError::BadRequest);
    }
}

#[test]
fn stray_control_characters_are_bad_requests() {
    for v in ["a\nContent-Length: 9", "a\rb", "a\0b", "a\r\r\nY: b", "a\u{7f}"] {
        refuses(&format!("X: {v}\r\n"), HttpProtoError::BadRequest);
    }
    let not_utf8 = b"GET / HTTP/1.1\r\nX: \xff\r\n\r\n";
    assert_eq!(
        parse_http_request(not_utf8, MAX_BODY),
        Err(HttpProtoError::BadRequest)
    );
}

#[test]
fn malformed_request_lines_are_bad_requests() {
    let lines = [
        "",
        "GET",
        "GET /",
        "GET / HTTP/1.0",
        "GET / HTTP/1.1 ",
        "GET / http/1.1",
        "GET  / HTTP/1.1",
        "GET  HTTP/1.1",
        " / HTTP/1.1",
        " GET / HTTP/1.1",
        "GET / x HTTP/1.1",
        "GET\t/ HTTP/1.1",
        "G(T / HTTP/1.1",
        "GET /\t HTTP/1.1",
        "GET /\u{e9} HTTP/1.1",
        "GET / HTTP/1.1\n",
    ];
    for line in lines {
        assert_eq!(
            parse(&format!("{line}\r\n\r\n")),
            Err(HttpProtoError::BadRequest),
            "{line:?}"
        );
    }
}

#[test]
fn header_limit_is_8192_bytes() {
    assert!(parse(&request_with_head_len(8192)).is_ok());
    let over = request_with_head_len(8193);
    assert_eq!(parse(&over), Err(HttpProtoError::HeaderTooLarge));
    assert_eq!(parse(&over[..8192]), Err(HttpProtoError::Incomplete));
    assert_eq!(parse(&"a".repeat(8193)), Err(HttpProtoError::HeaderTooLarge));
}

#[test]
fn body_limit_is_inclusive_and_checked_before_the_body_arrives() {
    let post = |n: &str| format!("POST / HTTP/1.1\r\nContent-Length: {n}\r\n\r\n");
    let full = post("1024") + &"b".repeat(MAX_BODY);
    assert_eq!(parse(&full).expect("body at limit").0.body.len(), MAX_BODY);
    for n in ["1025", "18446744073709551615", "99999999999999999999999"] {
        assert_eq!(parse(&post(n)), Err(HttpProtoError::BodyTooLarge), "{n}");
    }
    let unlimited = parse_http_request(post("18446744073709551615").as_bytes(), usize::MAX);
    assert_eq!(unlimited, Err(HttpProtoError::Incomplete));
}

#[test]
fn response_bytes_are_exact() {
    let extra = [("Cache-Control", "no-store"), ("X-A", "1")];
    let got = format_http_response(200, "OK", "application/octet-stream", &extra, b"\x00\xff");
    let mut want = b"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: 2\r\n\
        Cache-Control: no-store\r\nX-A: 1\r\n\r\n"
        .to_vec();
    want.extend_from_slice(b"\x00\xff");
    assert_eq!(got, want);

    let empty = format_http_response(404, "Not Found", "text/plain", &[], b"");
    assert_eq!(
        empty,
        b"HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nContent-Length: 0\r\n\r\n"
    );
}

#[test]
fn response_text_cannot_inject_header_lines() {
    let extra = [("X-A\r\nX-B", "1\r\n\r\nbody")];
    let got = format_http_response(200, "OK\r\nX-C: 1", "text/plain\n", &extra, b"");
    let want = "HTTP/1.1 200 OKX-C: 1\r\nContent-Type: text/plain\r\nContent-Length: 0\r\n\
        X-AX-B: 1body\r\n\r\n";
    assert_eq!(got, want.as_bytes());
}
