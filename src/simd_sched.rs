#![forbid(unsafe_code)]
//! Pure-safe-Rust contiguous-slice scheduler kernels designed for `zero` AVX2/SIMD lifting.
//!
//! Formally verified in `agda/ZeroExecSimdOptimality.agda` (`--cubical --safe`):
//! - Bitmask wake coalescing idempotence & commutativity (`orB` semilattice).
//! - 4-way SIMD ready-count homomorphism (`popcnt(xs ++ ys) == popcnt(xs) + popcnt(ys)`).
//! - 64-slot chunked deadline-wheel transport with zero bounds checks.

/// Count total ready tasks across a 64-bit ready-bitmask word slice (`sum_i popcnt(words[i])`).
#[inline]
pub fn count_ready_tasks(words: &[u64]) -> u64 {
    let mut total = 0u64;
    for &w in words {
        total = total.wrapping_add(w.count_ones() as u64);
    }
    total
}

/// Bitwise-XOR popcount kernel between two ready-bitmask snapshots (`sum_i popcnt(a[i] ^ b[i])`),
/// measuring scheduler state churn between ticks; lifted by `zero` into `Direct4x32` popcnt.
pub fn ready_mask_churn_u64(prev: &[u64], curr: &[u64]) -> u64 {
    let mut acc = 0u64;
    for (&a, &b) in prev.iter().zip(curr.iter()) {
        acc = acc.wrapping_add((a ^ b).count_ones() as u64);
    }
    acc
}

/// Branchless 64-slot chunked deadline-wheel scan (`thm-branchless-word-count-eq`):
/// Computes `exp_word` branchlessly in 1 register, then merges `old | exp_word` and
/// counts newly expired bits in 1 `popcnt` (`(exp_word & !old).count_ones()`).
#[inline]
pub fn scan_expired_deadlines(
    deadlines_ns: &[u64],
    now_ns: u64,
    out_ready_mask: &mut [u64],
) -> usize {
    let mut fired = 0usize;
    let mut chunks = deadlines_ns.chunks_exact(64);
    let mut mask_iter = out_ready_mask.iter_mut();
    for (chunk, slot_word) in chunks.by_ref().zip(mask_iter.by_ref()) {
        let mut w0 = 0u64;
        let mut w1 = 0u64;
        let mut w2 = 0u64;
        let mut w3 = 0u64;
        for g in 0..16usize {
            let base = g << 2;
            let d0 = chunk[base];
            let d1 = chunk[base + 1];
            let d2 = chunk[base + 2];
            let d3 = chunk[base + 3];
            w0 |= (((d0 != 0) & (d0 <= now_ns)) as u64) << base;
            w1 |= (((d1 != 0) & (d1 <= now_ns)) as u64) << (base + 1);
            w2 |= (((d2 != 0) & (d2 <= now_ns)) as u64) << (base + 2);
            w3 |= (((d3 != 0) & (d3 <= now_ns)) as u64) << (base + 3);
        }
        let exp_word = (w0 | w1) | (w2 | w3);
        let old = *slot_word;
        let newly = exp_word & !old;
        *slot_word = old | exp_word;
        fired = fired.saturating_add(newly.count_ones() as usize);
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        if let Some(slot_word) = mask_iter.next() {
            let mut exp_word = 0u64;
            for (i, &dl) in rem.iter().enumerate() {
                exp_word |= (((dl != 0) & (dl <= now_ns)) as u64) << (i & 63);
            }
            let old = *slot_word;
            let newly = exp_word & !old;
            *slot_word = old | exp_word;
            fired = fired.saturating_add(newly.count_ones() as usize);
        }
    }
    fired
}

/// Contiguous integer dot-product kernel for batch task priority scoring (`sum_i w[i] * age[i]`).
pub fn score_task_priorities_i32(weights: &[i32], ages: &[i32]) -> i64 {
    let mut acc = 0i64;
    for (&w, &a) in weights.iter().zip(ages.iter()) {
        acc = acc.wrapping_add((w as i64).wrapping_mul(a as i64));
    }
    acc
}

/// Contiguous `f32` dot-product kernel for weighted load/latency priority scoring;
/// lifted by `zero --fp-contract=tree-fma-bound` into AVX2+FMA machine code.
pub fn score_task_priorities_f32(weights: &[f32], loads: &[f32]) -> f32 {
    let mut acc = 0.0f32;
    for (&w, &l) in weights.iter().zip(loads.iter()) {
        acc += w * l;
    }
    acc
}

/// Find the lowest set bit index across a bitmask word slice starting from `word_start`.
/// Zero unchecked indexing (provably OOB-free for `zero --catalyze`).
#[inline]
pub fn next_ready_slot(words: &[u64], word_start: usize) -> Option<usize> {
    let n = words.len();
    if n == 0 {
        return None;
    }
    let start = word_start % n;
    for (offset, &w) in words[start..].iter().enumerate() {
        if w != 0 {
            let wi = start.saturating_add(offset);
            let bit = w.trailing_zeros() as usize;
            return Some(wi.saturating_mul(64).saturating_add(bit));
        }
    }
    for (wi, &w) in words[..start].iter().enumerate() {
        if w != 0 {
            let bit = w.trailing_zeros() as usize;
            return Some(wi.saturating_mul(64).saturating_add(bit));
        }
    }
    None
}
