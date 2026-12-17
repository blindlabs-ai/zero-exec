#![forbid(unsafe_code)]
//! Universal `[ADM]` laws & counterfactual tests for `zero-exec`.

use std::time::Duration;
use zero_exec::{
    block_on, count_ready_tasks, scan_expired_deadlines, score_task_priorities_i32, yield_now,
    AsyncTcpListener, Executor,
};

#[test]
fn law_block_on_and_spawn_join_with_cooperative_yield() {
    let mut ex = Executor::new(128);
    assert_eq!(ex.active_tasks(), 0);
    assert_eq!(ex.ready_count(), 0);

    let h1 = ex
        .spawn(async {
            yield_now().await;
            yield_now().await;
            21u64
        })
        .expect("spawn h1");
    let h2 = ex
        .spawn(async {
            yield_now().await;
            21u64
        })
        .expect("spawn h2");

    let sum = ex.block_on(async move {
        let a = h1.await;
        let b = h2.await;
        a + b
    });
    assert_eq!(sum, 42);
    assert!(ex.total_polls() >= 5);
    assert_eq!(ex.active_tasks(), 0);

    // Counterfactual: fewer yields produce strictly fewer polls
    let mut ex_fast = Executor::new(64);
    let fast_val = ex_fast.block_on(async { 42u64 });
    assert_eq!(fast_val, 42);
    assert_ne!(ex.total_polls(), ex_fast.total_polls());
}

#[test]
fn law_simd_scheduler_kernels_exactness_and_counterfactual() {
    let words = [0x0000_0000_0000_000fu64, 0x8000_0000_0000_0001u64, 0u64, u64::MAX];
    assert_eq!(count_ready_tasks(&words), 4 + 2 + 0 + 64);

    let deadlines = [0u64, 100, 500, 1000, 2000, 50];
    let mut mask_early = [0u64; 1];
    let mut mask_late = [0u64; 1];
    let n_early = scan_expired_deadlines(&deadlines, 100, &mut mask_early);
    let n_late = scan_expired_deadlines(&deadlines, 1500, &mut mask_late);
    assert_eq!(n_early, 2); // slots 1 (100) and 5 (50)
    assert_eq!(mask_early[0], (1u64 << 1) | (1u64 << 5));
    assert_eq!(n_late, 4); // slots 1, 2, 3, 5
    assert_ne!(mask_early[0], mask_late[0]);

    let w = [3i32, -2, 5, 7, 1, 4, -6, 2];
    let ages = [10i32, 20, 30, 40, 50, 60, 70, 80];
    let s1 = score_task_priorities_i32(&w, &ages);
    let ages2 = [1i32, 2, 3, 4, 5, 6, 7, 8];
    let s2 = score_task_priorities_i32(&w, &ages2);
    assert_eq!(s1, 30 - 40 + 150 + 280 + 50 + 240 - 420 + 160);
    assert_ne!(s1, s2);
}

#[test]
fn law_async_tcp_roundtrip_on_zero_exec() {
    let listener = AsyncTcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let client_thread = std::thread::spawn(move || {
        use std::io::{Read, Write};
        let mut s = std::net::TcpStream::connect(addr).expect("connect");
        s.write_all(b"ping-zero-exec").expect("write");
        let mut buf = [0u8; 32];
        let n = s.read(&mut buf).expect("read");
        buf[..n].to_vec()
    });

    let echoed = block_on(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buf = [0u8; 64];
        let n = stream.read(&mut buf).await.expect("read");
        stream.write_all(&buf[..n]).await.expect("write");
        buf[..n].to_vec()
    });

    let got = client_thread.join().expect("join");
    assert_eq!(got, b"ping-zero-exec");
    assert_eq!(echoed, b"ping-zero-exec");
}

#[test]
fn law_deadline_spawn_completes() {
    let mut ex = Executor::new(64);
    let h = ex
        .spawn_with_deadline(async { 99u32 }, Some(Duration::from_millis(5)))
        .expect("spawn_with_deadline");
    assert_eq!(ex.block_on(h), 99);
}
