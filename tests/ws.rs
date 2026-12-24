//! RFC 6455 handshake and frame codec tests for the Lean-emitted WebSocket module (`src/ws.rs`).

use poll_http1_ws::{
    decode_ws_client_frame, encode_ws_server_frame, ws_accept_key, WsFrame, WsProtoError,
};

const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];
const MAX: usize = 1 << 20;

fn masked(b0: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![b0];
    match payload.len() {
        n if n < 126 => out.push(0x80 | u8::try_from(n).unwrap()),
        n if n < 65_536 => {
            out.push(0x80 | 126);
            out.extend(u16::try_from(n).unwrap().to_be_bytes());
        }
        n => {
            out.push(0x80 | 127);
            out.extend(u64::try_from(n).unwrap().to_be_bytes());
        }
    }
    out.extend(KEY);
    out.extend(payload.iter().enumerate().map(|(i, b)| b ^ KEY[i % 4]));
    out
}

fn pattern(len: usize) -> Vec<u8> {
    (0..=250).cycle().take(len).collect()
}

fn frame(fin: bool, opcode: u8, payload: &[u8]) -> WsFrame {
    WsFrame {
        fin,
        opcode,
        payload: payload.to_vec(),
    }
}

#[test]
fn accept_key_matches_rfc6455_example_and_trims() {
    let expected = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=";
    assert_eq!(ws_accept_key("dGhlIHNhbXBsZSBub25jZQ=="), expected);
    assert_eq!(ws_accept_key(" dGhlIHNhbXBsZSBub25jZQ==\r\n"), expected);
}

#[test]
fn accept_key_across_sha1_padding_boundaries() {
    for (key_len, expected) in [
        (0, "Kfh9QIsMVZcl6xEPYxPHzW8SZ8w="),
        (19, "yzaGyu0mcUukN7CdsSwa30tnCpc="),
        (20, "dUYRM7bOMwDmbriNIPr11x+r3E0="),
        (27, "NCEiOv6lMC9mC8oEZnneqRdJ4DU="),
        (28, "xMWmCBqYJY4uXzUs8PNU1t+Pzro="),
        (84, "ulKRXZrQnbZPxNi6BcFGPe3Py5Q="),
        (200, "W7nwfYCuwcatB7HT3divf5cVU2A="),
    ] {
        assert_eq!(
            ws_accept_key(&"a".repeat(key_len)),
            expected,
            "key length {key_len}"
        );
    }
}

#[test]
fn decodes_rfc6455_masked_hello() {
    let bytes = [
        0x81, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58,
    ];
    assert_eq!(
        decode_ws_client_frame(&bytes, MAX),
        Ok((frame(true, 1, b"Hello"), 11))
    );
}

#[test]
fn decodes_every_length_form() {
    for (len, header) in [(0, 6), (125, 6), (126, 8), (65_535, 8), (65_536, 14)] {
        let payload = pattern(len);
        let bytes = masked(0x82, &payload);
        let decoded = decode_ws_client_frame(&bytes, MAX);
        assert_eq!(
            decoded,
            Ok((frame(true, 2, &payload), header + len)),
            "length {len}"
        );
    }
}

#[test]
fn consumes_one_frame_and_leaves_the_rest() {
    let first = masked(0x01, b"Hel");
    let second = masked(0x80, b"lo");
    let bytes = [first.clone(), second.clone()].concat();
    let (got, used) = decode_ws_client_frame(&bytes, MAX).unwrap();
    assert_eq!((got, used), (frame(false, 1, b"Hel"), first.len()));
    let rest = decode_ws_client_frame(&bytes[used..], MAX);
    assert_eq!(rest, Ok((frame(true, 0, b"lo"), second.len())));
}

#[test]
fn every_truncation_is_incomplete() {
    for len in [5, 300, 65_536] {
        let bytes = masked(0x82, &pattern(len));
        for cut in (0..20)
            .chain([bytes.len() - 1])
            .filter(|cut| *cut < bytes.len())
        {
            let got = decode_ws_client_frame(&bytes[..cut], MAX);
            assert_eq!(
                got,
                Err(WsProtoError::Incomplete),
                "length {len}, cut {cut}"
            );
        }
    }
}

#[test]
fn refuses_unmasked_client_frames() {
    let hello = [0x81, 0x05, b'H', b'e', b'l', b'l', b'o'];
    assert_eq!(
        decode_ws_client_frame(&hello, MAX),
        Err(WsProtoError::UnmaskedClient)
    );
    assert_eq!(
        decode_ws_client_frame(&hello[..2], MAX),
        Err(WsProtoError::UnmaskedClient)
    );
}

#[test]
fn refuses_reserved_bits_and_opcodes() {
    for rsv in [0x40, 0x20, 0x10, 0x70] {
        let got = decode_ws_client_frame(&masked(0x81 | rsv, b"x"), MAX);
        assert_eq!(got, Err(WsProtoError::BadFrame), "rsv {rsv:#x}");
    }
    for opcode in 0..16 {
        let got = decode_ws_client_frame(&masked(0x80 | opcode, b"x"), MAX);
        let expected = if [0, 1, 2, 8, 9, 10].contains(&opcode) {
            Ok((frame(true, opcode, b"x"), 7))
        } else {
            Err(WsProtoError::BadFrame)
        };
        assert_eq!(got, expected, "opcode {opcode}");
    }
}

#[test]
fn refuses_fragmented_or_long_control_frames() {
    for opcode in [8, 9, 10] {
        let fragmented = decode_ws_client_frame(&masked(opcode, b""), MAX);
        assert_eq!(fragmented, Err(WsProtoError::BadFrame));
        let long = decode_ws_client_frame(&masked(0x80 | opcode, &pattern(126)), MAX);
        assert_eq!(long, Err(WsProtoError::BadFrame));
        let longest = decode_ws_client_frame(&masked(0x80 | opcode, &pattern(125)), MAX);
        assert_eq!(longest, Ok((frame(true, opcode, &pattern(125)), 131)));
    }
}

#[test]
fn refuses_non_minimal_and_negative_lengths() {
    let with_ext =
        |short: u8, ext: &[u8]| [&[0x82, 0x80 | short], ext, &KEY, &[0; 200]].concat();
    for bytes in [
        with_ext(126, &125_u16.to_be_bytes()),
        with_ext(127, &65_535_u64.to_be_bytes()),
        with_ext(127, &(1_u64 << 63).to_be_bytes()),
    ] {
        assert_eq!(
            decode_ws_client_frame(&bytes, usize::MAX),
            Err(WsProtoError::BadFrame)
        );
    }
}

#[test]
fn refuses_oversized_payload_from_the_header() {
    for len in [11, 126, 65_536] {
        let bytes = masked(0x82, &pattern(len));
        let header = &bytes[..bytes.len() - len];
        assert_eq!(
            decode_ws_client_frame(header, len - 1),
            Err(WsProtoError::FrameTooLarge)
        );
        assert!(
            decode_ws_client_frame(&bytes, len).is_ok(),
            "limit {len} is inclusive"
        );
    }
    let huge = [&[0x82, 0xff][..], &(u64::MAX >> 1).to_be_bytes(), &KEY].concat();
    assert_eq!(
        decode_ws_client_frame(&huge, MAX),
        Err(WsProtoError::FrameTooLarge)
    );
    assert_eq!(
        decode_ws_client_frame(&huge, usize::MAX),
        Err(WsProtoError::Incomplete)
    );
}

#[test]
fn encodes_unmasked_server_frames() {
    assert_eq!(encode_ws_server_frame(1, b"Hello"), b"\x81\x05Hello");
    assert_eq!(encode_ws_server_frame(8, &[]), [0x88, 0x00]);
    for (len, header) in [
        (125, vec![0x82, 125]),
        (126, vec![0x82, 126, 0, 126]),
        (65_535, vec![0x82, 126, 0xff, 0xff]),
        (65_536, vec![0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0]),
    ] {
        let payload = pattern(len);
        let expected = [header, payload.clone()].concat();
        assert!(
            encode_ws_server_frame(2, &payload) == expected,
            "length {len}"
        );
    }
}
