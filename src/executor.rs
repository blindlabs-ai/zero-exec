#![forbid(unsafe_code)]
//! Zero-dependency, `#![forbid(unsafe_code)]` custom `std::future::Future` executor
//! backed by a 64-bit `AtomicU64` ready-bitmask and contiguous deadline wheel.

use crate::simd_sched::{count_ready_tasks, next_ready_slot, scan_expired_deadlines};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

struct ReadyBitSet {
    words: Vec<AtomicU64>,
    park_thread: Mutex<Option<Thread>>,
    epoch: Instant,
}

impl ReadyBitSet {
    fn new(num_words: usize) -> Self {
        let mut words = Vec::with_capacity(num_words);
        for _ in 0..num_words {
            words.push(AtomicU64::new(0));
        }
        Self {
            words,
            park_thread: Mutex::new(None),
            epoch: Instant::now(),
        }
    }

    #[inline]
    fn mark_ready(&self, slot: usize) {
        let wi = slot >> 6;
        if wi < self.words.len() {
            self.words[wi].fetch_or(1u64 << (slot & 63), Ordering::Release);
            if let Ok(guard) = self.park_thread.lock() {
                if let Some(t) = guard.as_ref() {
                    t.unpark();
                }
            }
        }
    }

    #[inline]
    fn clear_ready(&self, slot: usize) {
        let wi = slot >> 6;
        if wi < self.words.len() {
            self.words[wi].fetch_and(!(1u64 << (slot & 63)), Ordering::AcqRel);
        }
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

struct SlotWaker {
    slot: usize,
    ready: Arc<ReadyBitSet>,
}

impl Wake for SlotWaker {
    fn wake(self: Arc<Self>) {
        self.ready.mark_ready(self.slot);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.ready.mark_ready(self.slot);
    }
}

/// Handle returned by [`Executor::spawn`] to retrieve a spawned future's output.
pub struct JoinHandle<T> {
    done: Arc<AtomicBool>,
    result: Arc<Mutex<Option<T>>>,
    waiter: Arc<Mutex<Option<Waker>>>,
}

impl<T: Send + 'static> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done.load(Ordering::Acquire) {
            if let Ok(mut g) = self.result.lock() {
                if let Some(val) = g.take() {
                    return Poll::Ready(val);
                }
            }
        }
        if let Ok(mut wg) = self.waiter.lock() {
            *wg = Some(cx.waker().clone());
        }
        if self.done.load(Ordering::Acquire) {
            if let Ok(mut g) = self.result.lock() {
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

/// Bitmask-indexed, SIMD-accelerated single-owner cooperative/reactor Futures executor.
pub struct Executor {
    cap: usize,
    ready: Arc<ReadyBitSet>,
    slots: Vec<Option<BoxFuture>>,
    wakers: Vec<Waker>,
    deadlines_ns: Vec<u64>,
    scratch_words: Vec<u64>,
    active: usize,
    cursor_word: usize,
    total_polls: u64,
}

impl Executor {
    pub fn new(min_capacity: usize) -> Self {
        let clamped = if min_capacity < 64 { 64 } else if min_capacity > 65536 { 65536 } else { min_capacity };
        let num_words = clamped.saturating_add(63) / 64;
        let cap = num_words.saturating_mul(64);
        let ready = Arc::new(ReadyBitSet::new(num_words));
        let mut slots = Vec::with_capacity(cap);
        let mut wakers = Vec::with_capacity(cap);
        for slot in 0..cap {
            slots.push(None);
            let sw = Arc::new(SlotWaker { slot, ready: Arc::clone(&ready) });
            wakers.push(Waker::from(sw));
        }
        Self {
            cap,
            ready,
            slots,
            wakers,
            deadlines_ns: vec![0u64; cap],
            scratch_words: vec![0u64; num_words],
            active: 0,
            cursor_word: 0,
            total_polls: 0,
        }
    }

    pub fn capacity(&self) -> usize {
        self.cap
    }

    pub fn active_tasks(&self) -> usize {
        self.active
    }

    pub fn total_polls(&self) -> u64 {
        self.total_polls
    }

    pub fn ready_count(&mut self) -> u64 {
        self.ready.snapshot(&mut self.scratch_words);
        count_ready_tasks(&self.scratch_words)
    }

    /// Spawn a future onto the executor, returning a `JoinHandle<T>`.
    pub fn spawn<F, T>(&mut self, fut: F) -> Result<JoinHandle<T>, &'static str>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_with_deadline(fut, None)
    }

    /// Spawn a future with an optional relative deadline (in nanoseconds from now).
    pub fn spawn_with_deadline<F, T>(
        &mut self,
        fut: F,
        deadline_after: Option<Duration>,
    ) -> Result<JoinHandle<T>, &'static str>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let slot = self
            .slots
            .iter()
            .position(|s| s.is_none())
            .ok_or("zero-exec executor capacity exhausted")?;

        let done = Arc::new(AtomicBool::new(false));
        let result = Arc::new(Mutex::new(None));
        let waiter: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));

        let done_c = Arc::clone(&done);
        let result_c = Arc::clone(&result);
        let waiter_c = Arc::clone(&waiter);

        let wrapped: BoxFuture = Box::pin(async move {
            let val = fut.await;
            if let Ok(mut g) = result_c.lock() {
                *g = Some(val);
            }
            done_c.store(true, Ordering::Release);
            if let Ok(mut wg) = waiter_c.lock() {
                if let Some(w) = wg.take() {
                    w.wake();
                }
            }
        });

        if let Some(slot_ref) = self.slots.get_mut(slot) {
            *slot_ref = Some(wrapped);
        }
        if let Some(dl_ref) = self.deadlines_ns.get_mut(slot) {
            *dl_ref = match deadline_after {
                Some(d) => self.ready.now_ns().saturating_add(d.as_nanos() as u64).max(1),
                None => 0,
            };
        }
        self.active = self.active.saturating_add(1);
        self.ready.mark_ready(slot);

        Ok(JoinHandle { done, result, waiter })
    }

    /// Poll all currently ready tasks and expired deadlines once. Returns number of polls executed.
    pub fn poll_ready_once(&mut self) -> usize {
        self.ready.snapshot(&mut self.scratch_words);
        let now_ns = self.ready.now_ns();
        let expired = scan_expired_deadlines(&self.deadlines_ns, now_ns, &mut self.scratch_words);
        if expired > 0 {
            for (ready_w, &w) in self.ready.words.iter().zip(self.scratch_words.iter()) {
                if w != 0 {
                    ready_w.fetch_or(w, Ordering::Release);
                }
            }
        }
        let mut polled = 0usize;
        let max_iter = self.active.max(1);
        let n_words = self.scratch_words.len().max(1);
        for _ in 0..max_iter {
            let Some(slot) = next_ready_slot(&self.scratch_words, self.cursor_word) else {
                break;
            };
            let wi = slot >> 6;
            if let Some(sw) = self.scratch_words.get_mut(wi) {
                *sw &= !(1u64 << (slot & 63));
            }
            self.ready.clear_ready(slot);
            self.cursor_word = wi.saturating_add(1) % n_words;

            let maybe_fut = self.slots.get_mut(slot).and_then(|s| s.take());
            if let (Some(mut fut), Some(waker)) = (maybe_fut, self.wakers.get(slot)) {
                let mut cx = Context::from_waker(waker);
                self.total_polls = self.total_polls.saturating_add(1);
                polled = polled.saturating_add(1);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(()) => {
                        if let Some(dl) = self.deadlines_ns.get_mut(slot) {
                            *dl = 0;
                        }
                        self.active = self.active.saturating_sub(1);
                    }
                    Poll::Pending => {
                        if let Some(slot_ref) = self.slots.get_mut(slot) {
                            *slot_ref = Some(fut);
                        }
                    }
                }
            }
        }
        polled
    }

    /// Drive all spawned tasks until `active_tasks() == 0`.
    pub fn run_until_idle(&mut self) {
        if let Ok(mut g) = self.ready.park_thread.lock() {
            *g = Some(thread::current());
        }
        while self.active > 0 {
            let polled = self.poll_ready_once();
            if polled == 0 && self.active > 0 {
                thread::park_timeout(Duration::from_millis(1));
            }
        }
        if let Ok(mut g) = self.ready.park_thread.lock() {
            *g = None;
        }
    }

    /// Run a root future to completion alongside any spawned tasks on this executor.
    pub fn block_on<F, T>(&mut self, fut: F) -> T
    where
        F: Future<Output = T>,
    {
        let mut pinned = Box::pin(fut);
        let root_ready = Arc::new(AtomicBool::new(true));
        struct RootWake {
            flag: Arc<AtomicBool>,
            thread: Thread,
        }
        impl Wake for RootWake {
            fn wake(self: Arc<Self>) {
                self.flag.store(true, Ordering::Release);
                self.thread.unpark();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.flag.store(true, Ordering::Release);
                self.thread.unpark();
            }
        }
        let waker = Waker::from(Arc::new(RootWake {
            flag: Arc::clone(&root_ready),
            thread: thread::current(),
        }));
        if let Ok(mut g) = self.ready.park_thread.lock() {
            *g = Some(thread::current());
        }
        let out = loop {
            if root_ready.swap(false, Ordering::AcqRel) {
                let mut cx = Context::from_waker(&waker);
                self.total_polls += 1;
                if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
                    break val;
                }
            }
            let polled = self.poll_ready_once();
            if polled == 0 && !root_ready.load(Ordering::Acquire) {
                thread::park_timeout(Duration::from_millis(1));
            }
        };
        if let Ok(mut g) = self.ready.park_thread.lock() {
            *g = None;
        }
        out
    }
}

/// Convenience one-shot `block_on` creating a default 64-slot `Executor`.
pub fn block_on<F: Future>(fut: F) -> F::Output {
    let mut ex = Executor::new(64);
    ex.block_on(fut)
}
