//! Opening a venue's TCP connection, for market data and order entry alike, to
//! whichever of its addresses answers first.
//!
//! A venue's hostname often resolves to several edge addresses whose round
//! trips from one host differ several times over, and the resolver does not
//! order them by distance. A session lives for hours on the address it opened
//! with, so [`dial`] connects to all of them at once and keeps the first
//! connection made. It is tuned before anything is written to it, so the TLS
//! handshake already runs on the tuned socket.
//!
//! Only the connection uses a resolved address. The TLS server name and the
//! `Host` header come from the request, which keeps the name it was given.

use futures_util::stream::{FuturesUnordered, StreamExt};
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, RawFd};
use std::time::{Duration, Instant};
use tokio::net::{TcpStream, lookup_host};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::error::UrlError;
use tokio_tungstenite::tungstenite::http::Uri;

/// Most addresses raced at once.
const MAX_RACED: usize = 8;

/// Bounds each address's attempt. It only matters when none answers, and is
/// below the 15 seconds sessions give opening a websocket, so the error names
/// what each address said.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);

/// Connect to the host and port of a `ws://` or `wss://` URI.
pub async fn dial(uri: &Uri) -> Result<TcpStream, WsError> {
    let host = uri
        .host()
        .map(|host| host.trim_start_matches('[').trim_end_matches(']'))
        .ok_or(WsError::Url(UrlError::NoHostName))?;
    let port = uri
        .port_u16()
        .or(match uri.scheme_str() {
            Some("wss") => Some(443),
            Some("ws") => Some(80),
            _ => None,
        })
        .ok_or(WsError::Url(UrlError::UnsupportedUrlScheme))?;
    let resolved = distinct(lookup_host((host, port)).await?);
    let started = Instant::now();
    let (peer, tcp) = race(&to_race(&resolved), ATTEMPT_TIMEOUT).await?;
    let micros = started.elapsed().as_micros();
    eprintln!(
        "{host}:{port} resolved to {} addresses; {peer} connected first, in {micros} us",
        resolved.len()
    );
    // Requests, subscribes, and pongs are small: send each at once.
    tcp.set_nodelay(true)?;
    if !is_loopback(peer) {
        set_busy_poll(tcp.as_raw_fd());
        quick_ack(tcp.as_raw_fd());
    }
    Ok(tcp)
}

fn distinct(resolved: impl Iterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut addresses = Vec::new();
    for address in resolved {
        if !addresses.contains(&address) {
            addresses.push(address);
        }
    }
    addresses
}

/// The first [`MAX_RACED`] of `addresses`, taking IPv4 and IPv6 in turn: a
/// host can list eight IPv6 addresses ahead of its IPv4 ones, and this machine
/// may have no working IPv6 route.
fn to_race(addresses: &[SocketAddr]) -> Vec<SocketAddr> {
    let (v4, v6): (Vec<_>, Vec<_>) = addresses.iter().partition(|address| address.is_ipv4());
    let turns = 0..v4.len().max(v6.len());
    let in_turn = turns.flat_map(|at| [v4.get(at).copied(), v6.get(at).copied()]);
    in_turn.flatten().take(MAX_RACED).collect()
}

/// Connect to every one of `addresses` at once and return the first connection
/// made; if none is within `limit`, an error naming what each one said.
async fn race(addresses: &[SocketAddr], limit: Duration) -> io::Result<(SocketAddr, TcpStream)> {
    // Futures of this task, not tasks of their own: returning drops the
    // attempts still under way, which closes their sockets there and then.
    let attempts = addresses.iter().map(|address| attempt(*address, limit));
    let mut attempts: FuturesUnordered<_> = attempts.collect();
    let mut kind = io::ErrorKind::NotFound;
    let mut failures = Vec::new();
    while let Some((address, connected)) = attempts.next().await {
        match connected {
            Ok(tcp) => return Ok((address, tcp)),
            Err(error) => {
                kind = error.kind();
                failures.push(format!("{address}: {error}"));
            }
        }
    }
    if failures.is_empty() {
        failures.push("the host resolved to no address".to_owned());
    }
    Err(io::Error::new(kind, failures.join("; ")))
}

async fn attempt(address: SocketAddr, limit: Duration) -> (SocketAddr, io::Result<TcpStream>) {
    let connected = timeout(limit, TcpStream::connect(address)).await;
    let connected = connected.unwrap_or_else(|_| {
        let text = format!("no answer in {limit:?}");
        Err(io::Error::new(io::ErrorKind::TimedOut, text))
    });
    (address, connected)
}

/// Whether `peer` is this machine, where neither option below has a network
/// card or a round trip to act on.
pub(crate) fn is_loopback(peer: SocketAddr) -> bool {
    peer.ip().to_canonical().is_loopback()
}

/// ACK what has arrived now rather than on the kernel's delayed-ACK timer,
/// and leave the socket ACKing the next data at once. A session that mostly
/// listens sends the venue almost nothing for an ACK to ride on, so without
/// this every ACK waits: a venue that leaves Nagle on then holds each small
/// message until the last one is ACKed, and in a benchmark runs of about 30
/// messages arrived together, up to a millisecond late. Linux clears the flag
/// as it acts on it, so a reader sets it again each time it has read the
/// socket dry, before it waits for more. Other platforms (macOS, for local
/// builds) have no such option and keep the delayed ACK.
#[cfg(target_os = "linux")]
pub fn quick_ack(fd: RawFd) {
    set_option(fd, libc::IPPROTO_TCP, libc::TCP_QUICKACK, 1);
}

#[cfg(not(target_os = "linux"))]
pub fn quick_ack(_fd: RawFd) {}

/// Ask the kernel to busy-poll the NIC briefly before sleeping on the socket,
/// matching `net.core.busy_poll=50` without dedicating a spinning core.
#[cfg(target_os = "linux")]
const BUSY_POLL_USECS: libc::c_int = 50;

#[cfg(target_os = "linux")]
fn set_busy_poll(fd: RawFd) {
    set_option(fd, libc::SOL_SOCKET, libc::SO_BUSY_POLL, BUSY_POLL_USECS);
}

#[cfg(not(target_os = "linux"))]
fn set_busy_poll(_fd: RawFd) {}

/// Set an integer option that only speeds the socket up: a failure (such as a
/// kernel without it) leaves the kernel's default in place.
#[cfg(target_os = "linux")]
fn set_option(fd: RawFd, level: libc::c_int, name: libc::c_int, value: libc::c_int) {
    // SAFETY: setsockopt reads one int from `value`, which outlives the call;
    // a descriptor that is not an open socket only makes it fail.
    unsafe {
        libc::setsockopt(
            fd,
            level,
            name,
            (&value as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpSocket};

    const LIMIT: Duration = Duration::from_secs(10);

    async fn listening() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        (listener, address)
    }

    /// An address that refuses at once: bound, so that nothing else takes it,
    /// but not listening.
    fn refusing() -> (TcpSocket, SocketAddr) {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = socket.local_addr().unwrap();
        (socket, address)
    }

    /// A listener whose accept queue is full, so the kernel drops further
    /// SYNs: a connection attempt hangs, retrying after a second. The streams
    /// fill the queue.
    async fn stalled() -> (TcpListener, SocketAddr, Vec<TcpStream>) {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let address = listener.local_addr().unwrap();
        let mut queued = Vec::new();
        let brief = Duration::from_millis(200);
        while let Ok(filler) = timeout(brief, TcpStream::connect(address)).await {
            queued.push(filler.unwrap());
            assert!(queued.len() < 16, "the queue never fills");
        }
        (listener, address, queued)
    }

    fn uri(text: &str) -> Uri {
        text.parse().unwrap()
    }

    /// Neither an address that refuses nor one that never answers holds up
    /// the one that does, wherever they are listed.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_first_address_to_answer_wins() {
        let (_stalled, stalled, _queued) = stalled().await;
        let (_fast, fast) = listening().await;
        let (_refusing, refusing) = refusing();
        for addresses in [
            [stalled, refusing, fast],
            [refusing, fast, stalled],
            [fast, stalled, refusing],
        ] {
            let started = Instant::now();
            let (peer, tcp) = race(&addresses, LIMIT).await.unwrap();
            let took = started.elapsed();
            assert_eq!((peer, tcp.peer_addr().unwrap()), (fast, fast));
            assert!(took < Duration::from_millis(500), "took {took:?}");
        }
    }

    /// An attempt still under way ends with the race: its socket is closed,
    /// so the SYN it would send again after a second never comes.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_lost_attempt_is_abandoned() {
        let (listener, stalled, queued) = stalled().await;
        let (_fast, fast) = listening().await;
        let _won = race(&[stalled, fast], LIMIT).await.unwrap();
        // Room for the loser, had it kept trying.
        for _ in &queued {
            listener.accept().await.unwrap();
        }
        let late = timeout(Duration::from_secs(2), listener.accept()).await;
        assert!(late.is_err(), "the lost attempt connected: {late:?}");
    }

    /// One that connected too, but second, is closed at once.
    #[tokio::test]
    async fn a_second_connection_is_closed() {
        let (one, two) = (listening().await, listening().await);
        let (peer, _won) = race(&[one.1, two.1], LIMIT).await.unwrap();
        let loser = if peer == one.1 { two.0 } else { one.0 };
        // It may have lost before it connected at all.
        if let Ok(accepted) = timeout(Duration::from_millis(500), loser.accept()).await {
            let mut tcp = accepted.unwrap().0;
            let read = timeout(Duration::from_secs(1), tcp.read(&mut [0; 1])).await;
            let closed = matches!(read, Ok(Ok(0) | Err(_)));
            assert!(closed, "the losing connection stays open: {read:?}");
        }
    }

    #[tokio::test]
    async fn when_none_answers_the_error_names_each_address() {
        let ((_one, one), (_two, two)) = (refusing(), refusing());
        let error = race(&[one, two], LIMIT).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        let text = error.to_string();
        for address in [one, two] {
            assert!(text.contains(&address.to_string()), "{text}");
        }
        let error = race(&[], LIMIT).await.unwrap_err();
        assert!(error.to_string().contains("no address"), "{error}");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_address_that_never_answers_times_out() {
        let (_listener, stalled, _queued) = stalled().await;
        let error = race(&[stalled], Duration::from_millis(100)).await;
        let error = error.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(error.to_string().contains(&stalled.to_string()), "{error}");
    }

    #[test]
    fn at_most_eight_distinct_addresses_race_from_both_families() {
        let v4 = |n: u8| SocketAddr::from(([10, 0, 0, n], 443));
        let v6 = |n: u16| SocketAddr::from(([0x2001, 0xdb8, 0, 0, 0, 0, 0, n], 443));
        let repeated = [v4(1), v4(2), v4(1), v6(1), v4(2)];
        assert_eq!(
            distinct(repeated.into_iter()),
            [v4(1), v4(2), v6(1)],
            "each once, in order"
        );
        let few = [v6(1), v4(1), v4(2)];
        assert_eq!(to_race(&few), [v4(1), v6(1), v4(2)], "all of a few");
        let many: Vec<_> = (0..12).map(v6).chain([v4(1), v4(2)]).collect();
        let raced = to_race(&many);
        assert_eq!(raced.len(), MAX_RACED);
        assert!(raced.contains(&v4(1)) && raced.contains(&v4(2)));
        assert_eq!(to_race(&(0..12).map(v4).collect::<Vec<_>>()).len(), 8);
        assert!(to_race(&[]).is_empty());
    }

    /// A name, an IPv4 and an IPv6 address, each with its port, as before.
    #[tokio::test]
    async fn dial_takes_names_and_addresses_and_sets_nodelay() {
        let (_listener, address) = listening().await;
        for host in ["localhost", "127.0.0.1"] {
            let uri = uri(&format!("ws://{host}:{}/path?query=1", address.port()));
            let tcp = dial(&uri).await.unwrap();
            assert_eq!(tcp.peer_addr().unwrap(), address);
            assert!(tcp.nodelay().unwrap());
        }
        // A machine without IPv6 has nothing to show here.
        if let Ok(listener) = TcpListener::bind("[::1]:0").await {
            let address = listener.local_addr().unwrap();
            let tcp = dial(&uri(&format!("wss://{address}/"))).await.unwrap();
            assert_eq!(tcp.peer_addr().unwrap(), address);
        }
    }

    #[tokio::test]
    async fn dial_refuses_a_uri_it_has_no_host_or_port_for() {
        let error = dial(&uri("/path")).await.unwrap_err();
        assert!(matches!(error, WsError::Url(UrlError::NoHostName)));
        let error = dial(&uri("http://127.0.0.1/")).await.unwrap_err();
        assert!(matches!(
            error,
            WsError::Url(UrlError::UnsupportedUrlScheme)
        ));
    }

    #[test]
    fn loopback_is_told_in_either_family() {
        for (address, loopback) in [
            ("127.0.0.1:1", true),
            ("127.8.9.1:1", true),
            ("[::1]:1", true),
            ("[::ffff:127.0.0.1]:1", true),
            ("10.0.0.1:1", false),
            ("[2001:db8::1]:1", false),
        ] {
            assert_eq!(is_loopback(address.parse().unwrap()), loopback, "{address}");
        }
    }
}
