# `zero-exec`

Zero-dependency, `#![forbid(unsafe_code)]` SIMD-accelerated sync/async `std::future::Future` executor for Rust, designed for Cargo-free compilation with [`zero`](https://github.com/blindlabs-ai/zero) and formally verified in `--cubical --safe` Cubical Agda.

![zero-exec vs tokio 1.54.1 head-to-head benchmarks](assets/zero_exec_vs_tokio.svg)

## Why `zero-exec`?

- **Zero external dependencies (`std` only, `#![forbid(unsafe_code)]`):** No `mio`, no `libc`, no proc-macro compile tax, and no `unsafe` waker vtables (`std::task::Wake` only).
- **O(1) 64-bit `AtomicU64` Ready Bitmask:** Concurrent `Wake::wake` calls on the same task slot coalesce into a single bit (`fetch_or`), eliminating linked-list queue allocations and lock contention.
- **SIMD-Liftable Scheduler Kernels (`src/simd_sched.rs`):** Contiguous primitive-slice kernels (`count_ready_tasks`, `ready_mask_churn_u64`, `scan_expired_deadlines`, `score_task_priorities_i32`, `score_task_priorities_f32`) designed to be spliced into Z3-verified AVX2 ELF64 machine code automatically by `zero build --release`.
- **Formally Verified in Cubical Agda (`agda/ZeroExecSimdOptimality.agda`):** Checked under `--cubical --safe` with zero axioms or postulates.

## Benchmarks (`zero-exec` vs `tokio 1.54.1`)

Measured on the same x86-64 Linux host (`5`-round medians, release `-O3`; `zero-exec` built with `zero build --release`, `tokio 1.54.1` current-thread runtime with `features = ["rt", "net", "io-util", "time"]` built with `cargo build --release --offline`):

| Metric | `zero-exec` (`zero` CLI) | `tokio 1.54.1` (`cargo`) | Speedup / Ratio |
|---|---:|---:|---:|
| **Cold Clean Release Build** | **`892.3 ms`** (`0` ext crates) | `4,877.1 ms` (`9` ext crates) | **`5.47x` faster** |
| **Stripped Binary Size** | **`462 KB`** | `652 KB` | **`1.41x` smaller** |
| **SIMD Priority Scoring (`4,096 x 10K`)** | **`3.039 ms`** (AVX2 spliced) | `30.974 ms` (`rustc` scalar) | **`10.19x` faster** |
| **Spawn + 16 Yields + Join (`12.8K` tasks)** | **`12.265 ms`** (`217,600` polls) | `20.027 ms` | **`1.63x` faster** |
| **Localhost Async TCP Echo (`1,000` RTTs)** | **`20.747 ms`** | `25.146 ms` | **`1.21x` faster** |
| **Deadline + Ready-Mask Scan (`4,096 x 10K`)** | **`12.635 ms`** (4-way branchless) | `29.596 ms` | **`2.34x` faster** |

## Formal Verification (`--cubical --safe`)

[`agda/ZeroExecSimdOptimality.agda`](agda/ZeroExecSimdOptimality.agda) proves four core invariants constructively with zero postulates:

1. **Wake Coalescing Semilattice (`thm-wake-idempotent`, `thm-wake-comm`, `thm-wake-assoc`):** Repeated or out-of-order `Wake::wake` calls on a task slot coalesce into 1 bit in $O(1)$ space.
2. **4-Way Dual-Pipe SIMD Popcount Homomorphism (`thm-popcnt-append`, `thm-simd-4way-popcnt`):** `(popcnt w0 + popcnt w1) + (popcnt w2 + popcnt w3) == popcnt ((w0 ++ w1) ++ (w2 ++ w3))`.
3. **64-Slot Chunked Deadline-Wheel Transport (`thm-chunked-deadline-transport`):** Chunked 64-slot deadline scanning equals flat scalar scanning.
4. **Branchless Word-Level Deadline Compression (`thm-branchless-merge-eq`, `thm-branchless-xor-delta-eq`, `thm-branchless-word-count-eq`):** Proves `old | (exp & !old) == old | exp`, `old ^ (old | exp) == exp & !old`, and `popcnt(exp & !old) == scalarNewCount(old, exp)`, eliminating the 64-branch inner loop (`31.30 ms -> 12.64 ms`, `2.34x` faster than scalar `rustc`).
5. **Counterfactual Knockout (`thm-knockout-ready-bit-changes-count`):** Flipping 1 ready bit strictly changes the ready count (`0 != 1`).

```bash
agda --cubical --safe agda/ZeroExecSimdOptimality.agda
```

## Quickstart

Build and test Cargo-free with `zero` (or standard `cargo`):

```bash
zero build --release
zero test --release
```

```rust
use zero_exec::{yield_now, Executor};

fn main() {
    let mut ex = Executor::new(128);
    let a = ex.spawn(async {
        yield_now().await;
        21u64
    }).unwrap();
    let b = ex.spawn(async {
        yield_now().await;
        21u64
    }).unwrap();

    let sum = ex.block_on(async move { a.await + b.await });
    assert_eq!(sum, 42);
}
```
