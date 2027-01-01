//! The TCP stream under a private websocket, which keeps the kernel ACKing the
//! venue's messages at once.

use crate::tcp_dial::{is_loopback, quick_ack};
use std::io;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// A stream that asks for [`quick_ack`] again each time it has been read dry:
/// once per burst read, however many reads and frames the burst took, and off
/// the path of the message just read. Loopback connections are left alone.
#[derive(Debug)]
pub struct QuickAckStream<S> {
    inner: S,
    enabled: bool,
    /// Bytes were read since the last [`quick_ack`].
    unacked: bool,
    #[cfg(test)]
    pub(crate) calls: Calls,
}

/// What a test counts of the stream's calls to the socket.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Calls {
    pub(crate) quick_acks: usize,
    /// Writes that took bytes.
    pub(crate) writes: usize,
}

impl QuickAckStream<TcpStream> {
    /// Wrap `tcp`, whose [`WebsocketConnector`](super::WebsocketConnector) has
    /// connected it.
    pub fn new(tcp: TcpStream) -> Self {
        let enabled = tcp.peer_addr().is_ok_and(|peer| !is_loopback(peer));
        Self::with(tcp, enabled)
    }
}

impl<S> QuickAckStream<S> {
    fn with(inner: S, enabled: bool) -> Self {
        Self {
            inner,
            enabled,
            unacked: false,
            #[cfg(test)]
            calls: Calls::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn get_ref(&self) -> &S {
        &self.inner
    }
}

impl<S: AsyncRead + Unpin + AsRawFd> AsyncRead for QuickAckStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let filled = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if buf.filled().len() > filled {
            self.unacked = self.enabled;
        } else if poll.is_pending() && self.unacked {
            // About to wait.
            quick_ack(self.inner.as_raw_fd());
            self.unacked = false;
            #[cfg(test)]
            {
                self.calls.quick_acks += 1;
            }
        }
        poll
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for QuickAckStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
        #[cfg(test)]
        {
            self.calls.writes += usize::from(matches!(poll, Poll::Ready(Ok(1..))));
        }
        poll
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        #[cfg(test)]
        {
            self.calls.writes += usize::from(matches!(poll, Poll::Ready(Ok(1..))));
        }
        poll
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::RawFd;

    /// Answers each read with the next of `reads`: that many bytes, or
    /// `Pending` for none.
    struct Script(Vec<usize>);

    impl AsyncRead for Script {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            match self.0.remove(0) {
                0 => Poll::Pending,
                bytes => {
                    buf.put_slice(&vec![7; bytes]);
                    Poll::Ready(Ok(()))
                }
            }
        }
    }

    impl AsRawFd for Script {
        fn as_raw_fd(&self) -> RawFd {
            -1
        }
    }

    /// Read once; how often the stream has asked for quick ACKs so far.
    fn read<S: AsyncRead + Unpin + AsRawFd>(stream: &mut QuickAckStream<S>) -> usize {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let (mut bytes, before) = ([0; 64], stream.calls.quick_acks);
        let mut buf = ReadBuf::new(&mut bytes);
        let poll = Pin::new(&mut *stream).poll_read(&mut cx, &mut buf);
        if poll.is_ready() {
            assert_eq!(stream.calls.quick_acks, before, "not on the read's path");
        }
        stream.calls.quick_acks
    }

    /// Once as the socket runs dry after a burst of any number of reads, and
    /// never again until more has been read.
    #[test]
    fn quick_ack_is_asked_for_once_per_burst_as_the_socket_runs_dry() {
        let script = [0, 5, 64, 3, 0, 0, 0, 1, 0, 0];
        let asked = [0, 0, 0, 0, 1, 1, 1, 1, 2, 2];
        let mut stream = QuickAckStream::with(Script(script.to_vec()), true);
        assert_eq!(script.map(|_| read(&mut stream)), asked);
        let mut stream = QuickAckStream::with(Script(script.to_vec()), false);
        assert_eq!(script.map(|_| read(&mut stream)), [0; 10]);
    }

    /// On a real socket the kernel's flag, cleared since, is set again as the
    /// socket runs dry, not before.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_kernel_acks_at_once_again_after_each_burst() {
        use tokio::io::AsyncWriteExt;

        // SAFETY (both): one int, which outlives the call, on an open socket.
        let clear = |tcp: &TcpStream| unsafe {
            let (off, size) = (0_i32, std::mem::size_of::<libc::c_int>());
            let value = (&off as *const libc::c_int).cast();
            let (level, name) = (libc::IPPROTO_TCP, libc::TCP_QUICKACK);
            let set = libc::setsockopt(tcp.as_raw_fd(), level, name, value, size as _);
            assert_eq!(set, 0);
        };
        let is_set = |tcp: &TcpStream| unsafe {
            let (mut value, mut size) = (0_i32, std::mem::size_of::<libc::c_int>() as _);
            let into = (&mut value as *mut libc::c_int).cast();
            let (level, name) = (libc::IPPROTO_TCP, libc::TCP_QUICKACK);
            let got = libc::getsockopt(tcp.as_raw_fd(), level, name, into, &mut size);
            assert_eq!(got, 0);
            value != 0
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp = TcpStream::connect(listener.local_addr().unwrap()).await;
        let (mut venue, _) = listener.accept().await.unwrap();
        // As on a connection to a venue.
        let mut stream = QuickAckStream::with(tcp.unwrap(), true);
        for burst in 1..=3 {
            clear(stream.get_ref());
            assert_eq!(read(&mut stream), burst - 1, "nothing to ACK");
            assert!(!is_set(stream.get_ref()));
            venue.write_all(b"an order update").await.unwrap();
            stream.get_ref().readable().await.unwrap();
            assert_eq!(read(&mut stream), burst - 1, "just read");
            assert!(!is_set(stream.get_ref()));
            assert_eq!(read(&mut stream), burst, "read dry");
            assert!(is_set(stream.get_ref()));
        }
    }

    #[tokio::test]
    async fn a_loopback_connection_is_left_alone() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp = TcpStream::connect(listener.local_addr().unwrap()).await;
        assert!(!QuickAckStream::new(tcp.unwrap()).enabled);
    }
}
