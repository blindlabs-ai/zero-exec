#![allow(unsafe_code)]
//! Minimal, audited Linux `epoll` + `eventfd` + `CLOCK_PROCESS_CPUTIME_ID` syscall boundary.
//!
//! Zero external crates: links directly against the host libc symbols already linked by `std`.
//! All other modules in `zero-exec` (`executor`, `net`, `simd_sched`, `sharded`) remain
//! `#![forbid(unsafe_code)]` and interact exclusively with the safe RAII wrappers exported here.

use std::io;
use std::os::unix::io::RawFd;

pub const EPOLLIN: u32 = 0x001;
pub const EPOLLOUT: u32 = 0x004;
pub const EPOLLERR: u32 = 0x008;
pub const EPOLLHUP: u32 = 0x010;
pub const EPOLLRDHUP: u32 = 0x2000;
pub const EPOLLONESHOT: u32 = 1u32 << 30;

const EPOLL_CTL_ADD: i32 = 1;
const EPOLL_CTL_DEL: i32 = 2;
const EPOLL_CTL_MOD: i32 = 3;

const EPOLL_CLOEXEC: i32 = 0o2000000;
const EFD_CLOEXEC: i32 = 0o2000000;
const EFD_NONBLOCK: i32 = 0o4000;

const EINTR: i32 = 4;
const EAGAIN: i32 = 11;
const ENOENT: i32 = 2;
const EBADF: i32 = 9;
const EEXIST: i32 = 17;
pub const ECONNABORTED: i32 = 103;

const CLOCK_PROCESS_CPUTIME_ID: i32 = 2;
const CLOCK_THREAD_CPUTIME_ID: i32 = 3;

/// Linux `struct epoll_event` ABI.
/// Packed (12 bytes) on `x86_64` per `/usr/include/x86_64-linux-gnu/sys/epoll.h`;
/// natural alignment (16 bytes) on other Linux architectures.
#[cfg_attr(target_arch = "x86_64", repr(C, packed))]
#[cfg_attr(not(target_arch = "x86_64"), repr(C))]
#[derive(Clone, Copy, Debug, Default)]
pub struct EpollEvent {
    pub events: u32,
    pub u64_data: u64,
}

#[cfg(target_arch = "x86_64")]
const _: () = assert!(core::mem::size_of::<EpollEvent>() == 12);
#[cfg(not(target_arch = "x86_64"))]
const _: () = assert!(core::mem::size_of::<EpollEvent>() == 16);

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct TimeSpec {
    tv_sec: i64,
    tv_nsec: i64,
}

extern "C" {
    fn epoll_create1(flags: i32) -> i32;
    fn epoll_ctl(epfd: i32, op: i32, fd: i32, event: *mut EpollEvent) -> i32;
    fn epoll_wait(epfd: i32, events: *mut EpollEvent, maxevents: i32, timeout: i32) -> i32;
    fn eventfd(initval: u32, flags: i32) -> i32;
    fn read(fd: i32, buf: *mut u8, count: usize) -> isize;
    fn write(fd: i32, buf: *const u8, count: usize) -> isize;
    fn close(fd: i32) -> i32;
    fn clock_gettime(clk_id: i32, tp: *mut TimeSpec) -> i32;
    fn __errno_location() -> *mut i32;
}

#[inline]
fn last_errno() -> i32 {
    // SAFETY: glibc guarantees `__errno_location()` returns a valid, thread-local pointer.
    unsafe { *__errno_location() }
}

#[inline]
fn last_os_error() -> io::Error {
    io::Error::from_raw_os_error(last_errno())
}

/// Safe RAII wrapper around a Linux `epoll` file descriptor.
pub struct EpollFd {
    fd: RawFd,
}

impl EpollFd {
    pub fn new() -> io::Result<Self> {
        // SAFETY: `epoll_create1` takes an integer flag bitmask and returns an owned fd or -1.
        let fd = unsafe { epoll_create1(EPOLL_CLOEXEC) };
        if fd < 0 {
            return Err(last_os_error());
        }
        Ok(Self { fd })
    }

    pub fn add(&self, fd: RawFd, events: u32, token: u64) -> io::Result<()> {
        let mut ev = EpollEvent { events, u64_data: token };
        // SAFETY: `self.fd` is a live epoll fd and `&mut ev` points to a valid `EpollEvent`.
        let rc = unsafe { epoll_ctl(self.fd, EPOLL_CTL_ADD, fd, &mut ev) };
        if rc < 0 {
            return Err(last_os_error());
        }
        Ok(())
    }

    pub fn add_or_mod(&self, fd: RawFd, events: u32, token: u64) -> io::Result<()> {
        let mut ev = EpollEvent { events, u64_data: token };
        // SAFETY: `self.fd` is a live epoll fd and `&mut ev` points to a valid `EpollEvent`.
        let rc = unsafe { epoll_ctl(self.fd, EPOLL_CTL_ADD, fd, &mut ev) };
        if rc == 0 {
            return Ok(());
        }
        if last_errno() == EEXIST {
            // SAFETY: same valid live epoll fd and stack-allocated `EpollEvent`.
            let rc2 = unsafe { epoll_ctl(self.fd, EPOLL_CTL_MOD, fd, &mut ev) };
            if rc2 == 0 {
                return Ok(());
            }
        }
        Err(last_os_error())
    }

    pub fn mod_or_add(&self, fd: RawFd, events: u32, token: u64) -> io::Result<()> {
        let mut ev = EpollEvent { events, u64_data: token };
        // SAFETY: `self.fd` is a live epoll fd and `&mut ev` points to a valid `EpollEvent`.
        let rc = unsafe { epoll_ctl(self.fd, EPOLL_CTL_MOD, fd, &mut ev) };
        if rc == 0 {
            return Ok(());
        }
        if last_errno() == ENOENT {
            // SAFETY: same valid live epoll fd and stack-allocated `EpollEvent`.
            let rc2 = unsafe { epoll_ctl(self.fd, EPOLL_CTL_ADD, fd, &mut ev) };
            if rc2 == 0 {
                return Ok(());
            }
        }
        Err(last_os_error())
    }

    pub fn del(&self, fd: RawFd) -> io::Result<()> {
        // SAFETY: `EPOLL_CTL_DEL` ignores the event pointer on Linux >= 2.6.9; null is documented.
        let rc = unsafe { epoll_ctl(self.fd, EPOLL_CTL_DEL, fd, core::ptr::null_mut()) };
        if rc < 0 {
            let err = last_errno();
            if err == ENOENT || err == EBADF {
                return Ok(());
            }
            return Err(io::Error::from_raw_os_error(err));
        }
        Ok(())
    }

    /// Block in `epoll_wait`, transparently retrying `EINTR` without spinning.
    pub fn wait(&self, out: &mut [EpollEvent], timeout_ms: i32) -> io::Result<usize> {
        let cap = if out.len() > i32::MAX as usize {
            i32::MAX
        } else {
            out.len() as i32
        };
        if cap == 0 {
            return Ok(0);
        }
        loop {
            // SAFETY: `out.as_mut_ptr()` is valid for `cap` contiguous `EpollEvent` entries.
            let n = unsafe { epoll_wait(self.fd, out.as_mut_ptr(), cap, timeout_ms) };
            if n >= 0 {
                return Ok(n as usize);
            }
            let err = last_errno();
            if err == EINTR {
                continue;
            }
            return Err(io::Error::from_raw_os_error(err));
        }
    }
}

impl Drop for EpollFd {
    fn drop(&mut self) {
        // SAFETY: `self.fd` is uniquely owned by `EpollFd` and closed exactly once on drop.
        unsafe {
            let _ = close(self.fd);
        }
    }
}

/// Safe RAII wrapper around a non-blocking, close-on-exec Linux `eventfd`.
pub struct EventFd {
    fd: RawFd,
}

impl EventFd {
    pub fn new() -> io::Result<Self> {
        // SAFETY: `eventfd(0, ...)` returns a new owned fd or -1.
        let fd = unsafe { eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK) };
        if fd < 0 {
            return Err(last_os_error());
        }
        Ok(Self { fd })
    }

    pub fn raw_fd(&self) -> RawFd {
        self.fd
    }

    /// Increment the `eventfd` counter by 1, coalescing cleanly if already saturated.
    pub fn wake(&self) -> io::Result<()> {
        let val = 1u64.to_ne_bytes();
        loop {
            // SAFETY: `val` is an initialized 8-byte stack buffer matching the eventfd protocol.
            let n = unsafe { write(self.fd, val.as_ptr(), val.len()) };
            if n == val.len() as isize {
                return Ok(());
            }
            if n < 0 {
                let err = last_errno();
                if err == EINTR {
                    continue;
                }
                if err == EAGAIN {
                    // Counter is already saturated (pending wakeup guaranteed to fire).
                    return Ok(());
                }
                return Err(io::Error::from_raw_os_error(err));
            }
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short eventfd write"));
        }
    }

    /// Drain pending notifications from the non-blocking `eventfd` until `EAGAIN`.
    pub fn drain(&self) -> io::Result<()> {
        let mut buf = [0u8; 8];
        loop {
            // SAFETY: `buf` is a writable 8-byte stack buffer matching the eventfd protocol.
            let n = unsafe { read(self.fd, buf.as_mut_ptr(), buf.len()) };
            if n == buf.len() as isize {
                continue;
            }
            if n < 0 {
                let err = last_errno();
                if err == EINTR {
                    continue;
                }
                if err == EAGAIN {
                    return Ok(());
                }
                return Err(io::Error::from_raw_os_error(err));
            }
            return Ok(());
        }
    }
}

impl Drop for EventFd {
    fn drop(&mut self) {
        // SAFETY: `self.fd` is uniquely owned by `EventFd` and closed exactly once on drop.
        unsafe {
            let _ = close(self.fd);
        }
    }
}

/// Read monotonic process CPU time (`CLOCK_PROCESS_CPUTIME_ID`) in nanoseconds.
pub fn process_cpu_time_ns() -> io::Result<u64> {
    read_clock_ns(CLOCK_PROCESS_CPUTIME_ID)
}

/// Read monotonic calling-thread CPU time (`CLOCK_THREAD_CPUTIME_ID`) in nanoseconds.
pub fn thread_cpu_time_ns() -> io::Result<u64> {
    read_clock_ns(CLOCK_THREAD_CPUTIME_ID)
}

fn read_clock_ns(clk_id: i32) -> io::Result<u64> {
    let mut ts = TimeSpec::default();
    // SAFETY: `&mut ts` points to a valid writable `TimeSpec` struct.
    let rc = unsafe { clock_gettime(clk_id, &mut ts) };
    if rc < 0 {
        return Err(last_os_error());
    }
    let sec = if ts.tv_sec < 0 { 0u64 } else { ts.tv_sec as u64 };
    let nsec = if ts.tv_nsec < 0 { 0u64 } else { ts.tv_nsec as u64 };
    Ok(sec.saturating_mul(1_000_000_000).saturating_add(nsec))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoll_event_abi_layout() {
        let ev = EpollEvent::default();
        let base = core::ptr::addr_of!(ev) as usize;
        // Use addr_of! so we never form a reference to a packed field.
        let data_off = core::ptr::addr_of!(ev.u64_data) as usize - base;
        #[cfg(target_arch = "x86_64")]
        {
            assert_eq!(core::mem::size_of::<EpollEvent>(), 12);
            assert_eq!(data_off, 4);
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            assert_eq!(core::mem::size_of::<EpollEvent>(), 16);
            assert_eq!(data_off, 8);
        }
    }
}
