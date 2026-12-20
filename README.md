# `zero-exec`

Zero-dependency Linux `epoll`-backed, SIMD-accelerated sync/async `std::future::Future` executor for Rust, linked natively against the Rattle `.rt` [`exec_core`](../zero-exec-rattle/crates/exec_core) slab scheduler via [`zero`](https://github.com/blindlabs-ai/zero) and formally verified in `--cubical --safe` Cubical Agda.

![zero-exec + Rattle exec_core self-optimization benchmarks](assets/zero_exec_rattle_bench.svg)

![zero-exec vs tokio 1.54.1 head-to-head benchmarks](assets/zero_exec_vs_tokio.svg)

## Why `zero-exec`?

- **Zero external crates (`std` + local Rattle `exec_core`):** No `mio`, no `libc`, no proc-macro compile tax. `executor`, `net`, `simd_sched`, and `sharded` are `#![forbid(unsafe_code)]`; minimal Linux syscall bindings live exclusively in `sys_epoll.rs`.
- **Native Rattle `.rt` Core Integration (`exec_core`):** Links `../zero-exec-rattle/crates/exec_core` (`src/lib.rt`, `#![dialect(Rust)]`), providing the O(1) intrusive free-list `SlabScheduler` (`free_count + active == capacity`), ABA-safe non-zero generation counters, and 64-bit token packing (`encode_token` / `decode_token`). Built natively with `zero build --release` (`zero_wrapped=2`); plain `cargo` stops on `#![dialect(Rust)]` because `.rt` syntax requires `zero`.
- **O(1) 64-bit `AtomicU64` Ready Bitmask:** Concurrent `Wake::wake` calls on the same task slot coalesce into a single bit (`fetch_or`), eliminating linked-list queue allocations and lock contention.
- **SIMD-Liftable Scheduler Kernels (`src/simd_sched.rs`):** Contiguous primitive-slice kernels (`count_ready_tasks`, `ready_mask_churn_u64`, `scan_expired_deadlines`, `score_task_priorities_i32`, `score_task_priorities_f32`) compiled with native `-O3` AVX2/FMA lifting via `zero build --release`.
- **Formally Verified in Cubical Agda (`agda/ZeroExecSimdOptimality.agda`, `agda/ZeroExecSlabReactor.agda`):** Checked under `--cubical --safe` with zero axioms or postulates.

## `zero --perf` Self-Optimization & Rattle `exec_core` Receipts

`zero --perf src` flagged `[PERF-04 medium]` on `Executor::poll_ready_inner` (`src/executor.rs:L724`) for a runtime non-power-of-two `% n_words` inside the word-scan loop. Replacing the loop modulo and cursor advance with an invariant-preserving increment-and-reset (`wi += 1; if wi == n_words { wi = 0; }`) eliminated all hardware division instructions from the function:

| Receipt | Before | After | Delta |
|---|---:|---:|---:|
| **`zero --perf` `perf_findings`** | `1` (`PERF-04 medium`) | **`0`** (`perf_high=0`) | **`-1` (clean)** |
| **`objdump` `div`/`idiv` in `poll_ready_inner`** | `4` (`div r15` / `div r15d`) | **`0`** | **`-4` (100% gone)** |
| **`poll_ready_inner` code size / insns / `jcc`** | `4,672 B` / `1,021` / `92` | **`4,592 B` / `997` / `90`** | **`-80 B` / `-24` / `-2`** |
| **Stripped bench binary (`zero build --release`)** | `514,416 B` | **`514,288 B`** (`502 KB`) | **`-128 B`** |
| **`zero build --release` linkage** | `crates=2 zero_wrapped=2` | **`crates=2 zero_wrapped=2`** | `exec_core` `.rt` linked |
| **`zero test --release`** | `16/16` passed | **`16/16` passed** | `1` unit + `11` + `4` |

Measured on x86-64 Linux with `zero build --release` (`5`-round medians repeated `5x` paired under shared host load avg `~53`; `poll_ready_inner` executes `AtomicU64::swap(0, AcqRel)` per word, so atomic `xchg` dominates steady-state word polling):

| Workload (`zero` CLI, release `-O3`, `target_cpu=native`) | Before (`min` / `med`) | After (`min` / `med`) | Notes |
|---|---:|---:|---|
| **`poll_ready_inner` (`n_words=199`, `20K` calls)** | `18.729` / `22.824 ms` | **`16.749` / `18.148 ms`** | `3.98M` word polls (`1.12x` min, `xchg`-bound) |
| **`exec_core::SlabScheduler` (`2.05M` ops)** | `7.971` / `21.313 ms` | **`7.965` / `11.554 ms`** | Rattle `.rt` (`257M` alloc+free ops/s peak) |
| **`score_task_priorities_f32` (`4,096 x 10K`)** | `3.271` / `6.575 ms` | **`2.253` / `3.115 ms`** | AVX2+FMA |
| **`score_task_priorities_i32` (`4,096 x 10K`)** | `6.902` / `11.319 ms` | **`4.074` / `6.252 ms`** | AVX2 widening `vpmuldq` |
| **`scan_expired_deadlines` (`4,096 x 10K`)** | `12.544` / `31.496 ms` | **`8.321` / `9.819 ms`** | 4-way branchless word compression |
| **Spawn + 16 Yields + Join (`12.8K` tasks)** | `9.919` / `12.865 ms` | **`8.088` / `13.856 ms`** | `217,600` polls (`9.190 ms` quiet baseline) |
| **Async TCP Echo (`1,000` RTTs, `epoll`)** | `41.115` / `44.733 ms` | **`29.459` / `43.431 ms`** | `EPOLLONESHOT`, `0 ms` idle CPU |

> Note: `zero --perf` reports `safety_errors=16` on the isolated `sys_epoll.rs` Linux FFI module; all scheduler/reactor modules (`executor`, `net`, `simd_sched`, `sharded`) remain `#![forbid(unsafe_code)]`.

## Historical Baseline (`zero-exec` vs `tokio 1.54.1`)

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
