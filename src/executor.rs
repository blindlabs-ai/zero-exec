#![forbid(unsafe_code)]
//! Pure-safe-Rust `std::future::Future` executor backed by:
//! - O(1) intrusive free-list task slab (`free_count + active == capacity`),
//! - 64-bit `AtomicU64` coalesced ready bitmask with `swap(0, AcqRel)` word draining,
//! - Generation-tagged `SlotWaker` and `epoll` tokens (ABA-free on slot reuse),
//! - Real Linux `epoll` + `eventfd` readiness reactor with Dekker `SeqCst` wake handshake
//!   and ceiling-division nearest-deadline timeouts.

use crate::simd_sched::{count_ready_tasks, scan_expired_deadlines};
use crate::sys_epoll::{EpollEvent, EpollFd, EventFd, EPOLLIN};
use std::cell::{Cell, RefCell};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

const FREE_SENTINEL: usize = usize::MAX;
const MIN_CAPACITY: usize = 64;
const MAX_CAPACITY: usize = 65536;
const EPOLL_BATCH: usize = 64;

/// Reserved `epoll_event.u64_data` token for the cross-thread `eventfd` wakeup pipe.
const WAKE_TOKEN: u64 = u64::MAX;
/// Reserved `epoll_event.u64_data` token for the root future passed to `Executor::block_on`.
const ROOT_TOKEN: u64 = u64::MAX - 1;

#[inline]
fn next_gen(g: u32) -> u32 {
    let n = g.wrapping_add(1);
    if n == 0 {
        1
    } else {
        n
    }
}

#[inline]
fn encode_token(gen: u32, slot: usize) -> u64 {
    ((gen as u64) << 32) | (slot as u64)
}

type TimerHeap = Rc<RefCell<BinaryHeap<Reverse<(u64, u64)>>>>;

#[derive(Clone)]
struct ActiveReactor {
    epoll: Arc<EpollFd>,
    token: std::rc::Rc<Cell<u64>>,
    timers: TimerHeap,
    epoch: Instant,
}

thread_local! {
    static CURRENT_REACTOR: RefCell<Option<ActiveReactor>> = const { RefCell::new(None) };
}

pub(crate) fn current_reactor() -> Option<(Arc<EpollFd>, u64)> {
    CURRENT_REACTOR.with(|cell| {
        let borrow = cell.borrow();
        borrow.as_ref().map(|r| (Arc::clone(&r.epoll), r.token.get()))
    })
}

pub(crate) fn arm_current_timer(deadline: Instant) -> bool {
    CURRENT_REACTOR.with(|cell| {
        let borrow = cell.borrow();
        let Some(r) = borrow.as_ref() else {
            return false;
        };
        let now = Instant::now();
        let rem = deadline.saturating_duration_since(now);
        let now_ns = r.epoch.elapsed().as_nanos() as u64;
        let dl_ns = now_ns.saturating_add(rem.as_nanos() as u64);
        let dl_ns = if dl_ns == 0 { 1 } else { dl_ns };
        r.timers.borrow_mut().push(Reverse((dl_ns, r.token.get())));
        true
    })
}

struct ReactorGuard {
    prev: Option<ActiveReactor>,
}

impl ReactorGuard {
    fn enter(
        epoll: &Arc<EpollFd>,
        initial_token: u64,
        timers: &TimerHeap,
        epoch: Instant,
    ) -> (Self, std::rc::Rc<Cell<u64>>) {
        let tok = std::rc::Rc::new(Cell::new(initial_token));
        let active = ActiveReactor {
            epoll: Arc::clone(epoll),
            token: std::rc::Rc::clone(&tok),
            timers: std::rc::Rc::clone(timers),
            epoch,
        };
        let prev = CURRENT_REACTOR.with(|cell| cell.borrow_mut().replace(active));
        (Self { prev }, tok)
    }
}

impl Drop for ReactorGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CURRENT_REACTOR.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

struct TokenGuard<'a> {
    cell: &'a Cell<u64>,
    prev: u64,
}

impl<'a> TokenGuard<'a> {
    #[inline]
    fn push(cell: &'a Cell<u64>, next: u64) -> Self {
        let prev = cell.replace(next);
        Self { cell, prev }
    }
}

impl<'a> Drop for TokenGuard<'a> {
    #[inline]
    fn drop(&mut self) {
        self.cell.set(self.prev);
    }
}

pub(crate) struct ReadyBitSet {
    words: Vec<AtomicU64>,
    slot_waker_gens: Vec<AtomicU32>,
    root_ready: AtomicBool,
    parked: AtomicBool,
    wake_signaled: AtomicBool,
    epoll: Arc<EpollFd>,
    wake_fd: EventFd,
    epoch: Instant,
}

impl ReadyBitSet {
    fn new(cap: usize, num_words: usize) -> std::io::Result<Self> {
        let epoll = Arc::new(EpollFd::new()?);
        let wake_fd = EventFd::new()?;
        // Level-triggered EPOLLIN on eventfd guarantees zero lost cross-thread wakes.
        epoll.add(wake_fd.raw_fd(), EPOLLIN, WAKE_TOKEN)?;
        let mut words = Vec::with_capacity(num_words);
        for _ in 0..num_words {
            words.push(AtomicU64::new(0));
        }
        let mut slot_waker_gens = Vec::with_capacity(cap);
        for _ in 0..cap {
            slot_waker_gens.push(AtomicU32::new(0));
        }
        Ok(Self {
            words,
            slot_waker_gens,
            root_ready: AtomicBool::new(false),
            parked: AtomicBool::new(false),
            wake_signaled: AtomicBool::new(false),
            epoll,
            wake_fd,
            epoch: Instant::now(),
        })
    }

    #[inline]
    pub(crate) fn trigger_wake(&self) {
        if self.parked.load(Ordering::SeqCst) && !self.wake_signaled.swap(true, Ordering::SeqCst) {
            let _ = self.wake_fd.wake();
        }
    }

    #[inline]
    fn mark_ready_gen(&self, slot: usize, expected_gen: u32) -> bool {
        if slot >= self.slot_waker_gens.len() || expected_gen == 0 {
            return false;
        }
        if self.slot_waker_gens[slot].load(Ordering::Acquire) != expected_gen {
            return false;
        }
        let wi = slot >> 6;
        if wi < self.words.len() {
            self.words[wi].fetch_or(1u64 << (slot & 63), Ordering::SeqCst);
            self.trigger_wake();
            return true;
        }
        false
    }

    #[inline]
    fn mark_ready_local(&self, slot: usize) {
        let wi = slot >> 6;
        if wi < self.words.len() {
            self.words[wi].fetch_or(1u64 << (slot & 63), Ordering::Release);
        }
    }

    #[inline]
    fn any_ready_seqcst(&self) -> bool {
        for w in &self.words {
            if w.load(Ordering::SeqCst) != 0 {
                return true;
            }
        }
        false
    }

    fn snapshot(&self, dst: &mut [u64]) {
        for (d, w) in dst.iter_mut().zip(self.words.iter()) {
            *d = w.load(Ordering::Acquire);
        }
    }

    #[inline]
    fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }
}

/// Lightweight cloneable handle to wake a parked `Executor` from another thread.
#[derive(Clone)]
pub(crate) struct WakeHandle {
    ready: Arc<ReadyBitSet>,
}

impl WakeHandle {
    #[inline]
    pub(crate) fn wake(&self) {
        self.ready.trigger_wake();
    }
}

struct SlotWaker {
    slot: usize,
    gen: u32,
    ready: Arc<ReadyBitSet>,
}

impl Wake for SlotWaker {
    fn wake(self: Arc<Self>) {
        let _ = self.ready.mark_ready_gen(self.slot, self.gen);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.ready.mark_ready_gen(self.slot, self.gen);
    }
}

struct RootWake {
    ready: Arc<ReadyBitSet>,
}

impl Wake for RootWake {
    fn wake(self: Arc<Self>) {
        self.ready.root_ready.store(true, Ordering::SeqCst);
        self.ready.trigger_wake();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.ready.root_ready.store(true, Ordering::SeqCst);
        self.ready.trigger_wake();
    }
}

struct JoinState<T> {
    done: AtomicBool,
    result: Mutex<Option<T>>,
    waiter: Mutex<Option<Waker>>,
}

/// Handle returned by [`Executor::spawn`] to retrieve a spawned future's output.
pub struct JoinHandle<T> {
    state: Arc<JoinState<T>>,
}

impl<T: Send + 'static> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.state.done.load(Ordering::Acquire) {
            if let Ok(mut g) = self.state.result.lock() {
                if let Some(val) = g.take() {
                    return Poll::Ready(val);
                }
            }
        }
        if let Ok(mut wg) = self.state.waiter.lock() {
            *wg = Some(cx.waker().clone());
        }
        if self.state.done.load(Ordering::Acquire) {
            if let Ok(mut g) = self.state.result.lock() {
                if let Some(val) = g.take() {
                    return Poll::Ready(val);
                }
            }
        }
        Poll::Pending
    }
}

/// Cooperative yield future that returns `Poll::Pending` once, re-waking itself immediately.
pub struct YieldNow {
    yielded: bool,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

pub fn yield_now() -> YieldNow {
    YieldNow { yielded: false }
}

/// Reactor-backed async sleep future (zero spinning; wakes via `epoll_wait` timeout).
pub struct Sleep {
    deadline: Instant,
    armed: bool,
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if Instant::now() >= self.deadline {
            return Poll::Ready(());
        }
        if !self.armed {
            let _ = arm_current_timer(self.deadline);
            self.armed = true;
        }
        Poll::Pending
    }
}

pub fn sleep(dur: Duration) -> Sleep {
    Sleep {
        deadline: Instant::now() + dur,
        armed: false,
    }
}

/// Bitmask-indexed, `epoll`-backed, O(1) free-list slab single-owner Futures executor.
pub struct Executor {
    cap: usize,
    ready: Arc<ReadyBitSet>,
    slots: Vec<Option<BoxFuture>>,
    in_use: Vec<bool>,
    free_next: Vec<usize>,
    free_head: usize,
    free_count: usize,
    wakers: Vec<Waker>,
    slot_waker_weak: Vec<Weak<SlotWaker>>,
    slot_waker_gens: Vec<u32>,
    slot_epoll_gens: Vec<u32>,
    deadlines_ns: Vec<u64>,
    active_deadlines: usize,
    timer_heap: TimerHeap,
    scratch_words: Vec<u64>,
    event_buf: Vec<EpollEvent>,
    active: usize,
    cursor_word: usize,
    total_polls: u64,
    epoll_wait_count: u64,
    idle_busy_polls: u64,
    stale_events_dropped: u64,
}

impl Executor {
    pub fn new(min_capacity: usize) -> Self {
        let bounded = if min_capacity < MIN_CAPACITY {
            MIN_CAPACITY
        } else if min_capacity > MAX_CAPACITY {
            MAX_CAPACITY
        } else {
            min_capacity
        };
        let num_words = bounded.saturating_add(63) / 64;
        let cap = num_words.saturating_mul(64);
        let ready = Arc::new(
            ReadyBitSet::new(cap, num_words).expect("zero-exec failed to initialize epoll/eventfd"),
        );

        let mut slots = Vec::with_capacity(cap);
        let mut free_next = Vec::with_capacity(cap);
        let mut wakers = Vec::with_capacity(cap);
        let mut slot_waker_weak = Vec::with_capacity(cap);
        for slot in 0..cap {
            slots.push(None);
            let next = if slot + 1 < cap { slot + 1 } else { FREE_SENTINEL };
            free_next.push(next);
            let sw = Arc::new(SlotWaker {
                slot,
                gen: 1,
                ready: Arc::clone(&ready),
            });
            slot_waker_weak.push(Arc::downgrade(&sw));
            wakers.push(Waker::from(sw));
        }

        Self {
            cap,
            ready,
            slots,
            in_use: vec![false; cap],
            free_next,
            free_head: 0,
            free_count: cap,
            wakers,
            slot_waker_weak,
            slot_waker_gens: vec![1u32; cap],
            slot_epoll_gens: vec![1u32; cap],
            deadlines_ns: vec![0u64; cap],
            active_deadlines: 0,
            timer_heap: Rc::new(RefCell::new(BinaryHeap::new())),
            scratch_words: vec![0u64; num_words],
            event_buf: vec![EpollEvent::default(); EPOLL_BATCH],
            active: 0,
            cursor_word: 0,
            total_polls: 0,
            epoll_wait_count: 0,
            idle_busy_polls: 0,
            stale_events_dropped: 0,
        }
    }

    pub(crate) fn wake_handle(&self) -> WakeHandle {
        WakeHandle {
            ready: Arc::clone(&self.ready),
        }
    }

    pub fn capacity(&self) -> usize {
        self.cap
    }

    pub fn active_tasks(&self) -> usize {
        self.active
    }

    pub fn free_count(&self) -> usize {
        self.free_count
    }

    pub fn total_polls(&self) -> u64 {
        self.total_polls
    }

    pub fn epoll_wait_count(&self) -> u64 {
        self.epoll_wait_count
    }

    pub fn idle_busy_polls(&self) -> u64 {
        self.idle_busy_polls
    }

    pub fn stale_events_dropped(&self) -> u64 {
        self.stale_events_dropped
    }

    pub fn ready_count(&mut self) -> u64 {
        self.ready.snapshot(&mut self.scratch_words);
        count_ready_tasks(&self.scratch_words)
    }

    /// Spawn a future onto the executor in O(1), returning a `JoinHandle<T>`.
    pub fn spawn<F, T>(&mut self, fut: F) -> Result<JoinHandle<T>, &'static str>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_with_deadline(fut, None)
    }

    /// Spawn a future with an optional relative deadline in O(1) via the intrusive free list.
    pub fn spawn_with_deadline<F, T>(
        &mut self,
        fut: F,
        deadline_after: Option<Duration>,
    ) -> Result<JoinHandle<T>, &'static str>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let slot = self.alloc_slot().ok_or("zero-exec executor capacity exhausted")?;

        let state = Arc::new(JoinState {
            done: AtomicBool::new(false),
            result: Mutex::new(None),
            waiter: Mutex::new(None),
        });
        let state_c = Arc::clone(&state);

        let wrapped: BoxFuture = Box::pin(async move {
            let val = fut.await;
            if let Ok(mut g) = state_c.result.lock() {
                *g = Some(val);
            }
            state_c.done.store(true, Ordering::Release);
            let maybe_w = state_c.waiter.lock().ok().and_then(|mut wg| wg.take());
            if let Some(w) = maybe_w {
                w.wake();
            }
        });

        self.slots[slot] = Some(wrapped);
        match deadline_after {
            Some(d) => {
                let raw = self.ready.now_ns().saturating_add(d.as_nanos() as u64);
                self.deadlines_ns[slot] = if raw == 0 { 1 } else { raw };
                self.active_deadlines = self.active_deadlines.saturating_add(1);
            }
            None => {
                self.deadlines_ns[slot] = 0;
            }
        }
        let gen = self.slot_waker_gens[slot];
        self.ready.slot_waker_gens[slot].store(gen, Ordering::Release);
        self.ready.mark_ready_local(slot);

        Ok(JoinHandle { state })
    }

    /// Spawn a pre-boxed unit future (used internally by `ShardedExecutor`).
    pub(crate) fn spawn_boxed(&mut self, fut: BoxFuture) -> Result<(), &'static str> {
        let slot = self.alloc_slot().ok_or("zero-exec executor capacity exhausted")?;
        self.slots[slot] = Some(fut);
        self.deadlines_ns[slot] = 0;
        let gen = self.slot_waker_gens[slot];
        self.ready.slot_waker_gens[slot].store(gen, Ordering::Release);
        self.ready.mark_ready_local(slot);
        Ok(())
    }

    #[inline]
    fn alloc_slot(&mut self) -> Option<usize> {
        if self.free_head == FREE_SENTINEL {
            return None;
        }
        let slot = self.free_head;
        debug_assert!(slot < self.cap && !self.in_use[slot]);
        self.free_head = self.free_next[slot];
        self.free_next[slot] = FREE_SENTINEL;
        self.in_use[slot] = true;
        self.free_count -= 1;
        self.active += 1;
        Some(slot)
    }

    #[inline]
    fn free_slot(&mut self, slot: usize) {
        debug_assert!(slot < self.cap && self.in_use[slot]);
        self.in_use[slot] = false;
        if self.deadlines_ns[slot] != 0 {
            self.deadlines_ns[slot] = 0;
            self.active_deadlines = self.active_deadlines.saturating_sub(1);
        }
        // Always advance epoll generation so stale fd events cannot alias the next task.
        self.slot_epoll_gens[slot] = next_gen(self.slot_epoll_gens[slot]);
        // Invalidate stale cloned SlotWakers only when an external clone actually exists.
        if self.slot_waker_weak[slot].strong_count() > 1 {
            let ng = next_gen(self.slot_waker_gens[slot]);
            self.slot_waker_gens[slot] = ng;
            let sw = Arc::new(SlotWaker {
                slot,
                gen: ng,
                ready: Arc::clone(&self.ready),
            });
            self.slot_waker_weak[slot] = Arc::downgrade(&sw);
            self.wakers[slot] = Waker::from(sw);
        }
        self.ready.slot_waker_gens[slot].store(0, Ordering::Release);
        self.free_next[slot] = self.free_head;
        self.free_head = slot;
        self.free_count += 1;
        self.active -= 1;
    }

    #[inline]
    fn is_live_timer_token(&self, tok: u64) -> bool {
        if tok == ROOT_TOKEN {
            return true;
        }
        if tok == WAKE_TOKEN {
            return false;
        }
        let slot = (tok & 0xFFFF_FFFF) as usize;
        let gen = (tok >> 32) as u32;
        slot < self.cap && self.in_use[slot] && self.slot_epoll_gens[slot] == gen
    }

    fn drain_expired_timers(&mut self, now_ns: u64) {
        let mut heap = self.timer_heap.borrow_mut();
        while let Some(&Reverse((dl, tok))) = heap.peek() {
            if dl > now_ns {
                break;
            }
            heap.pop();
            if tok == ROOT_TOKEN {
                self.ready.root_ready.store(true, Ordering::Release);
            } else if tok != WAKE_TOKEN {
                let slot = (tok & 0xFFFF_FFFF) as usize;
                let gen = (tok >> 32) as u32;
                if slot < self.cap && self.in_use[slot] && self.slot_epoll_gens[slot] == gen {
                    self.ready.mark_ready_local(slot);
                }
            }
        }
        // Keep the heap bounded even if high-churn keep-alive sockets re-arm timers often.
        if heap.len() > self.cap.saturating_mul(4).saturating_add(256) {
            let cap = self.cap;
            let in_use = &self.in_use;
            let gens = &self.slot_epoll_gens;
            heap.retain(|&Reverse((_, tok))| {
                if tok == ROOT_TOKEN {
                    true
                } else if tok == WAKE_TOKEN {
                    false
                } else {
                    let slot = (tok & 0xFFFF_FFFF) as usize;
                    let gen = (tok >> 32) as u32;
                    slot < cap && in_use[slot] && gens[slot] == gen
                }
            });
        }
    }

    /// Compute ceiling-rounded milliseconds until the nearest active deadline or timer.
    /// Returns `None` if zero deadlines/timers are armed (caller waits indefinitely with `-1`).
    fn next_timeout_ms(&self) -> Option<i32> {
        let has_dl = self.active_deadlines > 0;
        let has_timers = !self.timer_heap.borrow().is_empty();
        if !has_dl && !has_timers {
            return None;
        }
        let now_ns = self.ready.now_ns();
        let mut min_dl = u64::MAX;
        if has_dl {
            for &dl in &self.deadlines_ns {
                if dl != 0 && dl < min_dl {
                    min_dl = dl;
                }
            }
        }
        if has_timers {
            let mut heap = self.timer_heap.borrow_mut();
            while let Some(&Reverse((dl, tok))) = heap.peek() {
                if !self.is_live_timer_token(tok) {
                    heap.pop();
                    continue;
                }
                if dl < min_dl {
                    min_dl = dl;
                }
                break;
            }
        }
        if min_dl == u64::MAX {
            return None;
        }
        if min_dl <= now_ns {
            return Some(0);
        }
        // Ceiling division avoids truncating sub-ms remainders to 0 ms (final-ms spin).
        let delta_ns = min_dl - now_ns;
        let ms = delta_ns.saturating_add(999_999) / 1_000_000;
        let bounded = if ms > i32::MAX as u64 {
            i32::MAX
        } else {
            ms as i32
        };
        Some(bounded)
    }

    /// Poll all currently ready tasks and expired deadlines once. Returns number of polls executed.
    pub fn poll_ready_once(&mut self) -> usize {
        let (_guard, tok_cell) =
            ReactorGuard::enter(&self.ready.epoll, ROOT_TOKEN, &self.timer_heap, self.ready.epoch);
        self.poll_ready_inner(Some(&tok_cell))
    }

    fn poll_ready_inner(&mut self, tok_cell: Option<&Cell<u64>>) -> usize {
        let n_words = self.ready.words.len();
        if n_words == 0 {
            return 0;
        }

        let has_deadlines = self.active_deadlines > 0;
        let has_timers = !self.timer_heap.borrow().is_empty();
        let mut expired_count = 0usize;
        if has_deadlines || has_timers {
            let now_ns = self.ready.now_ns();
            if has_timers {
                self.drain_expired_timers(now_ns);
            }
            if has_deadlines {
                self.scratch_words.fill(0);
                expired_count =
                    scan_expired_deadlines(&self.deadlines_ns, now_ns, &mut self.scratch_words);
            }
        }

        let mut polled = 0usize;
        let start = if self.cursor_word < n_words {
            self.cursor_word
        } else {
            0
        };
        let mut wi = start;
        for _ in 0..n_words {
            let mut w = self.ready.words[wi].swap(0, Ordering::AcqRel);
            if has_deadlines && expired_count > 0 {
                let mut exp_w = self.scratch_words[wi];
                if exp_w != 0 {
                    w |= exp_w;
                    while exp_w != 0 {
                        let bit = exp_w.trailing_zeros() as usize;
                        exp_w &= exp_w - 1;
                        let slot = (wi << 6) | bit;
                        if slot < self.cap && self.deadlines_ns[slot] != 0 {
                            self.deadlines_ns[slot] = 0;
                            self.active_deadlines = self.active_deadlines.saturating_sub(1);
                        }
                    }
                }
            }
            while w != 0 {
                let bit = w.trailing_zeros() as usize;
                w &= w - 1;
                let slot = (wi << 6) | bit;
                if slot >= self.cap || !self.in_use[slot] {
                    continue;
                }
                let maybe_fut = self.slots[slot].take();
                if let Some(mut fut) = maybe_fut {
                    let _tok_guard = tok_cell.map(|c| {
                        TokenGuard::push(c, encode_token(self.slot_epoll_gens[slot], slot))
                    });
                    let mut cx = Context::from_waker(&self.wakers[slot]);
                    self.total_polls = self.total_polls.saturating_add(1);
                    polled = polled.saturating_add(1);
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(()) => {
                            self.free_slot(slot);
                        }
                        Poll::Pending => {
                            self.slots[slot] = Some(fut);
                        }
                    }
                }
            }
            wi += 1;
            if wi == n_words {
                wi = 0;
            }
        }
        let next = start + 1;
        self.cursor_word = if next == n_words { 0 } else { next };
        polled
    }

    /// Park in `epoll_wait` using the Dekker `SeqCst` handshake until ready, woken, or deadline due.
    fn park_once<F>(&mut self, mut has_external_work: F)
    where
        F: FnMut() -> bool,
    {
        self.ready.parked.store(true, Ordering::SeqCst);
        let due_now = self.next_timeout_ms() == Some(0);
        if due_now
            || has_external_work()
            || self.ready.root_ready.load(Ordering::SeqCst)
            || self.ready.any_ready_seqcst()
        {
            self.ready.parked.store(false, Ordering::Release);
            return;
        }

        let timeout_ms = self.next_timeout_ms().unwrap_or(-1);
        self.epoll_wait_count = self.epoll_wait_count.saturating_add(1);
        let n = self
            .ready
            .epoll
            .wait(&mut self.event_buf, timeout_ms)
            .unwrap_or(0);
        self.ready.parked.store(false, Ordering::SeqCst);

        let mut saw_wake = false;
        let mut saw_root = false;
        let mut dispatched = 0usize;
        for i in 0..n {
            // Read packed EpollEvent fields by value copy (never by reference).
            let ev = self.event_buf[i];
            let tok = ev.u64_data;
            let _events = ev.events;
            if tok == WAKE_TOKEN {
                saw_wake = true;
            } else if tok == ROOT_TOKEN {
                saw_root = true;
                self.ready.root_ready.store(true, Ordering::Release);
            } else {
                let slot = (tok & 0xFFFF_FFFF) as usize;
                let gen = (tok >> 32) as u32;
                if slot < self.cap && self.in_use[slot] && self.slot_epoll_gens[slot] == gen {
                    self.ready.mark_ready_local(slot);
                    dispatched += 1;
                } else {
                    self.stale_events_dropped = self.stale_events_dropped.saturating_add(1);
                }
            }
        }
        if saw_wake {
            let _ = self.ready.wake_fd.drain();
            self.ready.wake_signaled.store(false, Ordering::SeqCst);
        }
        if !saw_wake && !saw_root && dispatched == 0 && !has_external_work() {
            let deadline_due = self.next_timeout_ms() == Some(0);
            if !deadline_due {
                self.idle_busy_polls = self.idle_busy_polls.saturating_add(1);
            }
        }
    }

    /// Drive a root-accept/reactor loop inside the active `ReactorGuard`, parking in
    /// `epoll_wait` whenever `on_tick` returns `false` and no tasks or timers are ready.
    ///
    /// `on_tick` runs whenever the reactor starts, when `ROOT_TOKEN` fires (e.g., an armed
    /// `AsyncTcpListener`), or when the previous `on_tick` returned `true` (more batch work).
    pub fn run_reactor_loop<F>(&mut self, mut on_tick: F)
    where
        F: FnMut(&mut Executor) -> bool,
    {
        let (_guard, tok_cell) =
            ReactorGuard::enter(&self.ready.epoll, ROOT_TOKEN, &self.timer_heap, self.ready.epoch);
        self.ready.root_ready.store(true, Ordering::Release);
        loop {
            let mut need_more_tick = false;
            if self.ready.root_ready.swap(false, Ordering::AcqRel) {
                tok_cell.set(ROOT_TOKEN);
                need_more_tick = on_tick(self);
                if need_more_tick {
                    self.ready.root_ready.store(true, Ordering::Release);
                }
            }
            let polled = self.poll_ready_inner(Some(&tok_cell));
            if !need_more_tick && polled == 0 && !self.ready.root_ready.load(Ordering::Acquire) {
                self.park_once(|| false);
            }
        }
    }

    /// Drive one worker shard loop (used by `ShardedExecutor`).
    pub(crate) fn drive_shard<D, W>(&mut self, mut drain_inbox: D, mut has_external: W)
    where
        D: FnMut(&mut Executor) -> bool,
        W: FnMut() -> bool,
    {
        let (_guard, tok_cell) =
            ReactorGuard::enter(&self.ready.epoll, ROOT_TOKEN, &self.timer_heap, self.ready.epoch);
        loop {
            let can_exit = drain_inbox(self);
            if can_exit && self.active == 0 {
                break;
            }
            let polled = self.poll_ready_inner(Some(&tok_cell));
            if polled == 0 {
                let can_exit2 = drain_inbox(self);
                if can_exit2 && self.active == 0 {
                    break;
                }
                if !self.ready.any_ready_seqcst() {
                    self.park_once(|| has_external());
                }
            }
        }
    }

    /// Drive all spawned tasks until `active_tasks() == 0`.
    pub fn run_until_idle(&mut self) {
        let (_guard, tok_cell) =
            ReactorGuard::enter(&self.ready.epoll, ROOT_TOKEN, &self.timer_heap, self.ready.epoch);
        while self.active > 0 {
            let polled = self.poll_ready_inner(Some(&tok_cell));
            if polled == 0 && self.active > 0 {
                self.park_once(|| false);
            }
        }
    }

    /// Run a root future to completion alongside any spawned tasks on this executor.
    pub fn block_on<F, T>(&mut self, fut: F) -> T
    where
        F: Future<Output = T>,
    {
        let mut pinned = Box::pin(fut);
        self.ready.root_ready.store(true, Ordering::Release);
        let root_waker = Waker::from(Arc::new(RootWake {
            ready: Arc::clone(&self.ready),
        }));
        let (_guard, tok_cell) =
            ReactorGuard::enter(&self.ready.epoll, ROOT_TOKEN, &self.timer_heap, self.ready.epoch);
        loop {
            if self.ready.root_ready.swap(false, Ordering::AcqRel) {
                tok_cell.set(ROOT_TOKEN);
                let mut cx = Context::from_waker(&root_waker);
                self.total_polls = self.total_polls.saturating_add(1);
                if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
                    return val;
                }
            }
            let polled = self.poll_ready_inner(Some(&tok_cell));
            if polled == 0 && !self.ready.root_ready.load(Ordering::Acquire) {
                self.park_once(|| false);
            }
        }
    }
}

/// Convenience one-shot `block_on` creating a default 64-slot `Executor`.
pub fn block_on<F: Future>(fut: F) -> F::Output {
    let mut ex = Executor::new(64);
    ex.block_on(fut)
}
