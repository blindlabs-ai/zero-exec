#![deny(unsafe_code)]
//! `zero-exec`: Zero-dependency Linux `epoll`-backed, SIMD-accelerated sync/async
//! `std::future::Future` executor designed for the BlindLabs `zero` compiler.
//!
//! Safety boundary:
//! - `executor`, `net`, `simd_sched`, and `sharded` are all `#![forbid(unsafe_code)]`.
//! - All Linux libc syscall declarations (`epoll_create1`, `epoll_ctl`, `epoll_wait`,
//!   `eventfd`, `read`, `write`, `close`, `clock_gettime`, `__errno_location`) are
//!   isolated inside the minimal audited `sys_epoll` module.
//!
//! Architecture:
//! - Real Linux `epoll` + `eventfd` readiness reactor with `EPOLLONESHOT` disarming
//!   and Dekker `SeqCst` wakeup handshake (0 ms idle CPU).
//! - O(1) intrusive free-list task slab (`free_count + active == capacity`) with
//!   generation-tagged `SlotWaker` and `epoll` tokens (ABA-free).
//! - Lock-free 64-bit bitmask ready-queue (`AtomicU64` words) drained via `swap(0, AcqRel)`.
//! - Thread-per-core `ShardedExecutor` with isolated per-shard reactors.
//! - Contiguous-slice SIMD-liftable scheduler kernels (`simd_sched`).

pub mod executor;
pub mod net;
pub mod sharded;
pub mod simd_sched;
mod sys_epoll;

pub use exec_core;
pub use executor::{block_on, sleep, yield_now, Executor, JoinHandle, Sleep, YieldNow};
pub use net::{AsyncTcpListener, AsyncTcpStream};
pub use sharded::{ShardHandle, ShardedExecutor};
pub use simd_sched::{
    count_ready_tasks, ready_mask_churn_u64, scan_expired_deadlines, score_task_priorities_f32,
    score_task_priorities_i32,
};
pub use sys_epoll::{process_cpu_time_ns, thread_cpu_time_ns};
