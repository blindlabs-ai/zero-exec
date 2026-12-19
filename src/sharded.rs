#![forbid(unsafe_code)]
//! Thread-per-core `ShardedExecutor` where every OS worker thread owns an isolated
//! `Executor`, `EpollFd`, `EventFd`, and O(1) free-list slab (zero global scheduler `Mutex`).

use crate::executor::{Executor, WakeHandle};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread::{self, JoinHandle as ThreadJoin};

type ShardFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

struct ShardJoinInner<T> {
    done: bool,
    result: Option<T>,
    waiter: Option<Waker>,
}

struct ShardJoinState<T> {
    inner: Mutex<ShardJoinInner<T>>,
    cond: Condvar,
}

impl<T> ShardJoinState<T> {
    fn new() -> Self {
        Self {
            inner: Mutex::new(ShardJoinInner {
                done: false,
                result: None,
                waiter: None,
            }),
            cond: Condvar::new(),
        }
    }

    fn complete(&self, val: T) {
        let maybe_waker = if let Ok(mut g) = self.inner.lock() {
            g.result = Some(val);
            g.done = true;
            let w = g.waiter.take();
            self.cond.notify_all();
            w
        } else {
            None
        };
        if let Some(w) = maybe_waker {
            w.wake();
        }
    }
}

/// Handle returned by [`ShardedExecutor::spawn`] and [`ShardedExecutor::spawn_on`].
/// Can be either awaited asynchronously or joined synchronously via [`ShardHandle::recv`].
pub struct ShardHandle<T> {
    state: Arc<ShardJoinState<T>>,
}

impl<T> ShardHandle<T> {
    /// Block the calling thread on a `Condvar` until the shard task completes (0 CPU spin).
    pub fn recv(self) -> T {
        let mut g = self.state.inner.lock().expect("shard join lock poisoned");
        while !g.done {
            g = self.state.cond.wait(g).expect("shard join condvar poisoned");
        }
        g.result.take().expect("shard task completed without result")
    }
}

impl<T: Send + 'static> Future for ShardHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Ok(mut g) = self.state.inner.lock() {
            if let Some(val) = g.result.take() {
                return Poll::Ready(val);
            }
            g.waiter = Some(cx.waker().clone());
            if let Some(val) = g.result.take() {
                return Poll::Ready(val);
            }
        }
        Poll::Pending
    }
}

struct ShardEndpoint {
    tx: mpsc::Sender<ShardFuture>,
    pending: Arc<AtomicIsize>,
    stop: Arc<AtomicBool>,
    wake: WakeHandle,
    polls: Arc<AtomicU64>,
    thread: Option<ThreadJoin<()>>,
}

/// Multi-core thread-per-core executor partitioning tasks across independent shard threads.
pub struct ShardedExecutor {
    shards: Vec<ShardEndpoint>,
    next_shard: AtomicUsize,
}

impl ShardedExecutor {
    /// Spawn `num_shards` independent OS worker threads, each with its own `Executor`
    /// (`cap_per_shard` slab capacity, `epoll` fd, and `eventfd` wakeup pipe).
    pub fn new(num_shards: usize, cap_per_shard: usize) -> Self {
        let n = if num_shards == 0 { 1 } else { num_shards };
        let mut shards = Vec::with_capacity(n);
        for idx in 0..n {
            let (tx, rx) = mpsc::channel::<ShardFuture>();
            let pending = Arc::new(AtomicIsize::new(0));
            let stop = Arc::new(AtomicBool::new(false));
            let polls = Arc::new(AtomicU64::new(0));

            let (wake_tx, wake_rx) = mpsc::sync_channel::<WakeHandle>(1);
            let pending_c = Arc::clone(&pending);
            let stop_c = Arc::clone(&stop);
            let polls_c = Arc::clone(&polls);

            let handle = thread::Builder::new()
                .name(format!("zero-exec-s{idx}"))
                .spawn(move || {
                    let mut ex = Executor::new(cap_per_shard);
                    let _ = wake_tx.send(ex.wake_handle());
                    let mut overflow: Vec<ShardFuture> = Vec::new();
                    let pending_ext = Arc::clone(&pending_c);
                    let stop_ext = Arc::clone(&stop_c);
                    ex.drive_shard(
                        |exec| {
                            while exec.free_count() > 0 {
                                if let Some(job) = overflow.pop() {
                                    let _ = exec.spawn_boxed(job);
                                    continue;
                                }
                                match rx.try_recv() {
                                    Ok(job) => {
                                        pending_c.fetch_sub(1, Ordering::AcqRel);
                                        if exec.spawn_boxed(job).is_err() {
                                            break;
                                        }
                                    }
                                    Err(mpsc::TryRecvError::Empty)
                                    | Err(mpsc::TryRecvError::Disconnected) => break,
                                }
                            }
                            if exec.free_count() == 0 {
                                while let Ok(job) = rx.try_recv() {
                                    pending_c.fetch_sub(1, Ordering::AcqRel);
                                    overflow.push(job);
                                }
                            }
                            stop_c.load(Ordering::SeqCst)
                                && pending_c.load(Ordering::SeqCst) <= 0
                                && overflow.is_empty()
                        },
                        || {
                            stop_ext.load(Ordering::SeqCst)
                                || pending_ext.load(Ordering::SeqCst) > 0
                        },
                    );
                    polls_c.store(ex.total_polls(), Ordering::Release);
                })
                .expect("zero-exec failed to spawn shard worker thread");

            let wake = wake_rx
                .recv()
                .expect("zero-exec shard failed to initialize epoll reactor");

            shards.push(ShardEndpoint {
                tx,
                pending,
                stop,
                wake,
                polls,
                thread: Some(handle),
            });
        }
        Self {
            shards,
            next_shard: AtomicUsize::new(0),
        }
    }

    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }

    /// Round-robin spawn across all shards with zero global scheduler lock.
    pub fn spawn<F, T>(&self, fut: F) -> Result<ShardHandle<T>, &'static str>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let idx = self.next_shard.fetch_add(1, Ordering::Relaxed) % self.shards.len();
        self.spawn_on(idx, fut)
    }

    /// Pin a future directly to shard `shard % num_shards`.
    pub fn spawn_on<F, T>(&self, shard: usize, fut: F) -> Result<ShardHandle<T>, &'static str>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let idx = shard % self.shards.len();
        let state = Arc::new(ShardJoinState::new());
        let state_c = Arc::clone(&state);
        let wrapped: ShardFuture = Box::pin(async move {
            let val = fut.await;
            state_c.complete(val);
        });

        let ep = &self.shards[idx];
        // Send job before incrementing `pending` so `pending > 0` guarantees `try_recv` succeeds.
        ep.tx
            .send(wrapped)
            .map_err(|_| "zero-exec shard worker has stopped")?;
        ep.pending.fetch_add(1, Ordering::SeqCst);
        ep.wake.wake();
        Ok(ShardHandle { state })
    }

    /// Return total polls recorded by shard `shard` after shutdown (0 while running).
    pub fn shard_polls_snapshot(&self, shard: usize) -> u64 {
        self.shards[shard % self.shards.len()]
            .polls
            .load(Ordering::Acquire)
    }

    /// Gracefully stop all shard workers and return per-shard poll counts.
    pub fn shutdown(mut self) -> Vec<u64> {
        let mut out = Vec::with_capacity(self.shards.len());
        self.stop_all();
        for s in &self.shards {
            out.push(s.polls.load(Ordering::Acquire));
        }
        out
    }

    fn stop_all(&mut self) {
        for s in &self.shards {
            s.stop.store(true, Ordering::SeqCst);
            s.wake.wake();
        }
        for s in &mut self.shards {
            if let Some(t) = s.thread.take() {
                let _ = t.join();
            }
        }
    }
}

impl Drop for ShardedExecutor {
    fn drop(&mut self) {
        self.stop_all();
    }
}
