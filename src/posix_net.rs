//! Safe RAII wrapper over the Lean-emitted Linux POSIX boundary `c/posix_net.c`.
//!
//! Every C shim function reports failure as `-errno`, converted here to `std::io::Error`.

use std::io;
use std::net::{Ipv4Addr, TcpListener};
use std::os::fd::BorrowedFd;

/// `poll(2)` readiness bit: data may be read without blocking (Linux ABI).
pub const POLLIN: i16 = 0x0001;
/// `poll(2)` readiness bit: writing will not block (Linux ABI).
pub const POLLOUT: i16 = 0x0004;

/// ABI-compatible layout matching C `struct pollfd`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollFd {
    pub fd: i32,
    pub events: i16,
    pub revents: i16,
}

extern "C" {
    fn pnet_listen(ipv4_be: u32, port_host: u16, backlog: i32) -> i32;
    fn pnet_accept(listen_fd: i32) -> i32;
    fn pnet_poll(fds: *mut PollFd, nfds: usize, timeout_ms: i32) -> i32;
    fn pnet_read(fd: i32, buf: *mut u8, len: usize) -> i64;
    fn pnet_write(fd: i32, buf: *const u8, len: usize) -> i64;
    fn pnet_close(fd: i32) -> i32;
    fn pnet_monotonic_ms() -> i64;
    fn pnet_csprng_fill(buf: *mut u8, len: usize) -> i32;
}

/// Uniquely owned non-blocking, close-on-exec socket descriptor closed exactly once on drop.
#[derive(Debug)]
pub struct OwnedFd {
    fd: i32,
}

impl OwnedFd {
    /// Adopts a shim return value: a fresh descriptor (`>= 0`), or `-errno`.
    fn from_shim(ret: i32) -> io::Result<Self> {
        check(ret).map(|fd| Self { fd })
    }

    /// Returns the underlying raw file descriptor without transferring ownership.
    pub fn as_raw_fd(&self) -> i32 {
        self.fd
    }

    /// Builds a `poll(2)` entry requesting `events` for this descriptor.
    pub fn poll_fd(&self, events: i16) -> PollFd {
        PollFd {
            fd: self.fd,
            events,
            revents: 0,
        }
    }
}

impl Drop for OwnedFd {
    fn drop(&mut self) {
        // SAFETY: `self.fd` is open and uniquely owned by `self`, so this is its only close.
        // The return value is ignored because Linux releases the descriptor even if `close` fails.
        let _ = unsafe { pnet_close(self.fd) };
    }
}

fn check(ret: i32) -> io::Result<i32> {
    if ret < 0 {
        return Err(io::Error::from_raw_os_error(ret.saturating_neg()));
    }
    Ok(ret)
}

/// Decodes a 64-bit shim result (`-errno` or a non-negative value).
fn check_wide<T: TryFrom<i64>>(ret: i64) -> io::Result<T> {
    if ret < 0 {
        let errno = i32::try_from(ret.saturating_neg()).unwrap_or(i32::MAX);
        return Err(io::Error::from_raw_os_error(errno));
    }
    T::try_from(ret).map_err(|_| io::Error::from(io::ErrorKind::InvalidData))
}

/// Opens a non-blocking, close-on-exec IPv4 TCP listener on `addr:port`.
pub fn listen_ipv4(addr: Ipv4Addr, port: u16, backlog: i32) -> io::Result<OwnedFd> {
    let ipv4_be = u32::from_ne_bytes(addr.octets());
    // SAFETY: All arguments are passed by value; the shim touches no caller memory.
    OwnedFd::from_shim(unsafe { pnet_listen(ipv4_be, port, backlog) })
}

/// Returns the local port `listener` is bound to (including kernel-assigned ephemeral ports).
pub fn local_port(listener: &OwnedFd) -> io::Result<u16> {
    // SAFETY: `listener` owns the descriptor and keeps it open for the lifetime of the borrow.
    let borrowed = unsafe { BorrowedFd::borrow_raw(listener.fd) };
    let duplicate = TcpListener::from(borrowed.try_clone_to_owned()?);
    Ok(duplicate.local_addr()?.port())
}

/// Accepts one non-blocking connection; returns `ErrorKind::WouldBlock` when none is pending.
pub fn accept(listener: &OwnedFd) -> io::Result<OwnedFd> {
    // SAFETY: Borrowing `listener` keeps `listener.fd` open for the call; no caller memory is touched.
    OwnedFd::from_shim(unsafe { pnet_accept(listener.fd) })
}

/// Waits for readiness on `fds`, returning how many entries have non-zero `revents`.
/// A negative `timeout_ms` waits indefinitely.
pub fn poll(fds: &mut [PollFd], timeout_ms: i32) -> io::Result<usize> {
    // SAFETY: `fds` is an exclusive slice of `fds.len()` entries ABI-compatible with `struct pollfd`,
    // and the kernel only writes their `revents` fields during the syscall.
    let ready = unsafe { pnet_poll(fds.as_mut_ptr(), fds.len(), timeout_ms) };
    check_wide(i64::from(ready))
}

/// Reads up to `buf.len()` bytes; `Ok(0)` for a non-empty `buf` means end of stream.
pub fn read(fd: &OwnedFd, buf: &mut [u8]) -> io::Result<usize> {
    // SAFETY: `buf` is exclusively borrowed and writable for `buf.len()` bytes; `fd` stays open.
    check_wide(unsafe { pnet_read(fd.fd, buf.as_mut_ptr(), buf.len()) })
}

/// Writes up to `buf.len()` bytes, returning the possibly short byte count written.
pub fn write(fd: &OwnedFd, buf: &[u8]) -> io::Result<usize> {
    // SAFETY: `buf` is readable for `buf.len()` bytes and `fd` stays open for the call.
    check_wide(unsafe { pnet_write(fd.fd, buf.as_ptr(), buf.len()) })
}

/// Returns current milliseconds on `CLOCK_MONOTONIC`.
pub fn monotonic_ms() -> io::Result<u64> {
    // SAFETY: Takes no arguments and writes only to stack memory inside the shim.
    check_wide(unsafe { pnet_monotonic_ms() })
}

/// Fills all of `buf` from the Linux kernel CSPRNG via `getrandom(2)`.
/// On error the contents of `buf` must not be used as entropy.
pub fn csprng_fill(buf: &mut [u8]) -> io::Result<()> {
    // SAFETY: `buf` is exclusively borrowed and writable for `buf.len()` bytes.
    check(unsafe { pnet_csprng_fill(buf.as_mut_ptr(), buf.len()) }).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::Duration;

    const TIMEOUT_MS: i32 = 5_000;

    fn await_ready(fd: &OwnedFd, events: i16) {
        let mut fds = [fd.poll_fd(events)];
        assert_eq!(poll(&mut fds, TIMEOUT_MS).expect("poll"), 1);
        assert_ne!(fds[0].revents & events, 0);
    }

    fn connected_pair() -> (OwnedFd, TcpStream) {
        let listener = listen_ipv4(Ipv4Addr::LOCALHOST, 0, 16).expect("listen");
        let port = local_port(&listener).expect("local port");
        let client = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).expect("connect");
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("client read timeout");
        await_ready(&listener, POLLIN);
        (accept(&listener).expect("accept"), client)
    }

    #[test]
    fn csprng_fill_yields_distinct_nonzero_entropy() {
        let (mut first, mut second) = ([0u8; 32], [0u8; 32]);
        csprng_fill(&mut first).expect("first fill");
        csprng_fill(&mut second).expect("second fill");
        assert_ne!(first, [0u8; 32]);
        assert_ne!(second, [0u8; 32]);
        assert_ne!(first, second);
    }

    #[test]
    fn csprng_fill_covers_large_and_empty_buffers() {
        let mut large = vec![0u8; 4096];
        csprng_fill(&mut large).expect("large fill");
        assert!(large.chunks(32).all(|chunk| chunk.iter().any(|b| *b != 0)));
        csprng_fill(&mut []).expect("empty fill");
    }

    #[test]
    fn monotonic_ms_never_decreases_and_advances() {
        let start = monotonic_ms().expect("clock");
        let mut previous = start;
        for _ in 0..1_000 {
            let now = monotonic_ms().expect("clock");
            assert!(now >= previous);
            previous = now;
        }
        std::thread::sleep(Duration::from_millis(20));
        assert!(monotonic_ms().expect("clock") >= start + 19);
    }

    #[test]
    fn loopback_round_trip_and_end_of_stream() {
        let (server, mut client) = connected_pair();
        client.write_all(b"ping").expect("client write");
        await_ready(&server, POLLIN);
        let mut buf = [0u8; 16];
        let count = read(&server, &mut buf).expect("server read");
        assert_eq!(&buf[..count], b"ping");

        await_ready(&server, POLLOUT);
        assert_eq!(write(&server, b"pong").expect("server write"), 4);
        let mut reply = [0u8; 4];
        client.read_exact(&mut reply).expect("client read");
        assert_eq!(&reply, b"pong");

        drop(client);
        await_ready(&server, POLLIN);
        assert_eq!(read(&server, &mut buf).expect("eof"), 0);
    }

    #[test]
    fn dropping_owned_fd_closes_the_connection() {
        let (server, mut client) = connected_pair();
        drop(server);
        assert_eq!(client.read(&mut [0u8; 1]).expect("client eof"), 0);
    }

    #[test]
    fn idle_sockets_time_out_and_would_block() {
        let listener = listen_ipv4(Ipv4Addr::LOCALHOST, 0, 16).expect("listen");
        assert_eq!(poll(&mut [listener.poll_fd(POLLIN)], 0).expect("poll"), 0);
        let err = accept(&listener).expect_err("nothing pending");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        let (server, _client) = connected_pair();
        let err = read(&server, &mut [0u8; 1]).expect_err("no data");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
    }

    #[test]
    fn listen_reports_errno_when_port_is_taken() {
        let listener = listen_ipv4(Ipv4Addr::LOCALHOST, 0, 16).expect("listen");
        let port = local_port(&listener).expect("local port");
        let err = listen_ipv4(Ipv4Addr::LOCALHOST, port, 16).expect_err("port already bound");
        assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
    }
}
