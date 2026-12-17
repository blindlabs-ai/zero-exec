#![forbid(unsafe_code)]
//! `zero-exec`: Zero-dependency, `#![forbid(unsafe_code)]` SIMD-accelerated sync/async
//! `std::future::Future` executor designed for the BlindLabs `zero` compiler.
//!
//! Architecture:
//! - Lock-free 64-bit bitmask ready-queue (`AtomicU64` words) with O(1) coalesced wakeups.
//! - Contiguous-slice SIMD-liftable scheduler kernels (`simd_sched`) for ready-mask popcount,
//!   deadline wheel expiry scanning, and batch priority scoring.
//! - Zero external crates (`std` only): `block_on`, `spawn`, `spawn_with_deadline`,
//!   `yield_now`, `join_all`, and non-blocking `AsyncTcpListener` / `AsyncTcpStream`.

pub mod executor;
pub mod net;
pub mod simd_sched;

pub use executor::{block_on, yield_now, Executor, JoinHandle, YieldNow};
pub use net::{AsyncTcpListener, AsyncTcpStream};
pub use simd_sched::{
    count_ready_tasks, ready_mask_churn_u64, scan_expired_deadlines, score_task_priorities_f32,
    score_task_priorities_i32,
};
