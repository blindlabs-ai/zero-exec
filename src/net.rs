#![forbid(unsafe_code)]
//! Non-blocking `std::net` TCP wrappers backed by the active `zero-exec` Linux `epoll` reactor.
//!
//! Each socket registers lazily on its first `WouldBlock` using `EPOLLONESHOT` plus
//! `EPOLLRDHUP | EPOLLERR | EPOLLHUP`, eliminating busy-polling while keeping
//! `AsyncTcpListener` `Send + Sync` and guaranteeing `epoll_ctl(DEL)` runs before
//! the OS file descriptor is closed on drop.

use crate::executor::current_reactor;
use crate::sys_epoll::{
    EpollFd, ECONNABORTED, EPOLLERR, EPOLLHUP, EPOLLIN, EPOLLONESHOT, EPOLLOUT, EPOLLRDHUP,
};
use std::future::Future;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::io::{AsRawFd, RawFd};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

/// Tracks an active `epoll` registration so `Drop` removes the fd before closing it.
struct FdRegistration {
    entry: Mutex<Option<(Arc<EpollFd>, RawFd)>>,
}

impl FdRegistration {
    const fn new() -> Self {
        Self {
            entry: Mutex::new(None),
        }
    }

    fn arm(&self, fd: RawFd, interest: u32) -> io::Result<()> {
        let (ep, token) = current_reactor().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotConnected,
                "zero-exec TCP future polled outside an active Executor",
            )
        })?;
        // Always include error/hangup flags so peer resets wake the task cleanly.
        let events = interest | EPOLLRDHUP | EPOLLERR | EPOLLHUP | EPOLLONESHOT;
        let mut guard = self
            .entry
            .lock()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "epoll registration lock poisoned"))?;
        if let Some((old_ep, old_fd)) = guard.as_ref() {
            if Arc::ptr_eq(old_ep, &ep) && *old_fd == fd {
                return ep.mod_or_add(fd, events, token);
            }
            let _ = old_ep.del(*old_fd);
        }
        ep.add_or_mod(fd, events, token)?;
        *guard = Some((ep, fd));
        Ok(())
    }
}

impl Drop for FdRegistration {
    fn drop(&mut self) {
        if let Ok(guard) = self.entry.get_mut() {
            if let Some((ep, fd)) = guard.take() {
                let _ = ep.del(fd);
            }
        }
    }
}

/// Async non-blocking TCP listener (`Send + Sync`).
/// Field order invariant: `reg` MUST precede `inner` so `epoll_ctl(DEL)` precedes `close(fd)`.
pub struct AsyncTcpListener {
    reg: FdRegistration,
    inner: TcpListener,
}

impl AsyncTcpListener {
    pub fn bind(addr: &str) -> io::Result<Self> {
        let inner = TcpListener::bind(addr)?;
        inner.set_nonblocking(true)?;
        Ok(Self {
            reg: FdRegistration::new(),
            inner,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    pub fn accept(&self) -> AcceptFuture<'_> {
        AcceptFuture {
            listener: &self.inner,
            reg: &self.reg,
        }
    }
}

pub struct AcceptFuture<'a> {
    listener: &'a TcpListener,
    reg: &'a FdRegistration,
}

impl<'a> Future for AcceptFuture<'a> {
    type Output = io::Result<(AsyncTcpStream, SocketAddr)>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            match self.listener.accept() {
                Ok((stream, addr)) => {
                    if let Err(e) = stream.set_nonblocking(true) {
                        return Poll::Ready(Err(e));
                    }
                    return Poll::Ready(Ok((
                        AsyncTcpStream {
                            reg: FdRegistration::new(),
                            inner: stream,
                        },
                        addr,
                    )));
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.raw_os_error() == Some(ECONNABORTED) => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if let Err(reg_err) = self.reg.arm(self.listener.as_raw_fd(), EPOLLIN) {
                        return Poll::Ready(Err(reg_err));
                    }
                    return Poll::Pending;
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }
}

/// Async non-blocking TCP stream (`Send + Sync`).
/// Field order invariant: `reg` MUST precede `inner` so `epoll_ctl(DEL)` precedes `close(fd)`.
pub struct AsyncTcpStream {
    reg: FdRegistration,
    inner: TcpStream,
}

impl AsyncTcpStream {
    pub fn from_std(inner: TcpStream) -> io::Result<Self> {
        inner.set_nonblocking(true)?;
        Ok(Self {
            reg: FdRegistration::new(),
            inner,
        })
    }

    pub fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> ReadFuture<'a> {
        ReadFuture {
            stream: &mut self.inner,
            reg: &self.reg,
            buf,
        }
    }

    pub fn write_all<'a>(&'a mut self, buf: &'a [u8]) -> WriteAllFuture<'a> {
        WriteAllFuture {
            stream: &mut self.inner,
            reg: &self.reg,
            buf,
            written: 0,
        }
    }
}

pub struct ReadFuture<'a> {
    stream: &'a mut TcpStream,
    reg: &'a FdRegistration,
    buf: &'a mut [u8],
}

impl<'a> Future for ReadFuture<'a> {
    type Output = io::Result<usize>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        loop {
            match this.stream.read(this.buf) {
                Ok(n) => return Poll::Ready(Ok(n)),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if let Err(reg_err) = this.reg.arm(this.stream.as_raw_fd(), EPOLLIN) {
                        return Poll::Ready(Err(reg_err));
                    }
                    return Poll::Pending;
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }
}

pub struct WriteAllFuture<'a> {
    stream: &'a mut TcpStream,
    reg: &'a FdRegistration,
    buf: &'a [u8],
    written: usize,
}

impl<'a> Future for WriteAllFuture<'a> {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        while this.written < this.buf.len() {
            match this.stream.write(&this.buf[this.written..]) {
                Ok(0) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write whole buffer",
                    )));
                }
                Ok(n) => this.written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if let Err(reg_err) = this.reg.arm(this.stream.as_raw_fd(), EPOLLOUT) {
                        return Poll::Ready(Err(reg_err));
                    }
                    return Poll::Pending;
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
        Poll::Ready(Ok(()))
    }
}
