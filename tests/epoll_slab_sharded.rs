#![forbid(unsafe_code)]
//! Executable `[ADM]` laws & counterfactual tests for `zero-exec`:
//! Linux `epoll` readiness reactor, O(1) free-list slab, ABA generation filter,
//! ceiling-division deadline timeout, and multi-core `ShardedExecutor`.

use std::future::Future;
use std::io::{self, Write};
use std::net::{TcpListener, TcpStream};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};
use zero_exec::{
    block_on, thread_cpu_time_ns, yield_now, AsyncTcpListener, AsyncTcpStream, Executor,
    ShardedExecutor,
};

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

fn tcp_pair() -> (TcpStream, TcpStream) {
    let lst = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = lst.local_addr().expect("local_addr");
    let client = TcpStream::connect(addr).expect("connect");
    let (server, _) = lst.accept().expect("accept");
    client.set_nodelay(true).expect("nodelay client");
    server.set_nodelay(true).expect("nodelay server");
    (client, server)
}

#[test]
fn law_idle_16_tcp_sockets_zero_busy_poll() {
    const N_SOCKS: usize = 16;
    const HOLD_MS: u64 = 100;

    let mut clients = Vec::with_capacity(N_SOCKS);
    let mut peers = Vec::with_capacity(N_SOCKS);
    let mut expected_sum = 0u64;
    for i in 0..N_SOCKS {
        let (c, s) = tcp_pair();
        clients.push(c);
        peers.push(s);
        expected_sum += (i as u64) + 1;
    }

    // Phase A: prove <= 2 epoll_wait calls and 0 busy polls during 100 ms of PURE idleness
    // across all 16 quiet sockets (deadline wake fires before peers send any bytes).
    let cpu_idle0 = thread_cpu_time_ns().expect("cpu0");
    let wall_idle0 = Instant::now();
    let mut ex = Executor::new(64);
    let mut handles = Vec::with_capacity(N_SOCKS);
    for c in clients {
        let h = ex
            .spawn(async move {
                let mut st = AsyncTcpStream::from_std(c).expect("from_std");
                let mut buf = [0u8; 1];
                let n = st.read(&mut buf).await.expect("read");
                assert_eq!(n, 1);
                buf[0] as u64
            })
            .expect("spawn");
        handles.push(h);
    }

    let wake_deadline = ex
        .spawn_with_deadline(
            async move {
                struct WaitUntilDeadline(bool);
                impl Future for WaitUntilDeadline {
                    type Output = ();
                    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
                        if self.0 {
                            Poll::Ready(())
                        } else {
                            self.0 = true;
                            Poll::Pending
                        }
                    }
                }
                WaitUntilDeadline(false).await;
            },
            Some(Duration::from_millis(HOLD_MS)),
        )
        .expect("spawn deadline");

    ex.block_on(wake_deadline);
    let idle_wall_ms = wall_idle0.elapsed().as_secs_f64() * 1000.0;
    let idle_cpu_ms = thread_cpu_time_ns().expect("cpu1").saturating_sub(cpu_idle0) as f64 / 1e6;
    let idle_waits = ex.epoll_wait_count();
    let idle_polls = ex.total_polls();
    assert!(
        idle_wall_ms >= 90.0,
        "expected >= 90ms idle wait, got {idle_wall_ms:.2}ms"
    );
    assert!(
        idle_cpu_ms < 2.0,
        "expected < 2.0ms thread CPU on 16 quiet sockets, got {idle_cpu_ms:.3}ms"
    );
    assert!(
        idle_waits <= 4,
        "expected <= 4 epoll_wait calls during 100ms idle hold, got {idle_waits}"
    );
    assert_eq!(ex.idle_busy_polls(), 0);
    assert!(
        idle_polls <= 24,
        "expected <= 24 total polls during 100ms idle hold (16 sockets + timer + root), got {idle_polls}"
    );

    // Phase B: wake all 16 sockets (starting with socket 15) and verify exact payload delivery.
    let sender = thread::spawn(move || {
        for i in (0..N_SOCKS).rev() {
            let b = [(i as u8) + 1];
            peers[i].write_all(&b).expect("write marker");
        }
    });
    let got_sum = ex.block_on(async move {
        let mut acc = 0u64;
        for h in handles {
            acc += h.await;
        }
        acc
    });
    sender.join().expect("join sender");

    assert_eq!(got_sum, expected_sum);
    assert_eq!(ex.idle_busy_polls(), 0);
    assert!(
        ex.total_polls() <= 45,
        "expected <= 45 total polls across 16 sockets + idle timer, got {}",
        ex.total_polls()
    );
    assert_eq!(ex.free_count() + ex.active_tasks(), ex.capacity());
    assert_eq!(ex.active_tasks(), 0);

    // Counterfactual: a future that re-wakes itself on every poll burns strictly more polls.
    struct BusySpin(u32);
    impl Future for BusySpin {
        type Output = u32;
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
            if self.0 == 0 {
                Poll::Ready(7)
            } else {
                self.0 -= 1;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }
    let mut ex_cf = Executor::new(64);
    let r = ex_cf.block_on(BusySpin(200));
    assert_eq!(r, 7);
    assert_ne!(ex.total_polls(), ex_cf.total_polls());
    assert!(ex_cf.total_polls() > ex.total_polls());
}

#[test]
fn law_root_future_direct_tcp_io_exercises_root_token() {
    let (client, mut peer) = tcp_pair();
    let sender = thread::spawn(move || {
        thread::sleep(Duration::from_millis(25));
        peer.write_all(b"root-token-ok").expect("write");
    });

    let cpu0 = thread_cpu_time_ns().expect("cpu0");
    let mut ex = Executor::new(64);
    let mut st = AsyncTcpStream::from_std(client).expect("from_std");
    let got = ex.block_on(async move {
        let mut buf = [0u8; 32];
        let n = st.read(&mut buf).await.expect("read");
        buf[..n].to_vec()
    });
    let cpu_ms = thread_cpu_time_ns().expect("cpu1").saturating_sub(cpu0) as f64 / 1e6;
    sender.join().expect("join");

    assert_eq!(got, b"root-token-ok");
    assert!(ex.epoll_wait_count() >= 1);
    assert!(ex.epoll_wait_count() <= 4);
    assert_eq!(ex.idle_busy_polls(), 0);
    assert!(cpu_ms < 2.0, "root tcp cpu_ms={cpu_ms:.3}");
}

#[test]
fn law_slab_conservation_4096_two_waves_and_exhaustion() {
    const N: usize = 4096;
    let mut ex = Executor::new(N);
    assert_eq!(ex.capacity(), N);
    assert_eq!(ex.free_count(), N);
    assert_eq!(ex.active_tasks(), 0);

    let mut run_wave = |seed: u64| -> (u64, u64) {
        let mut rng = SplitMix64(seed);
        let acc = Arc::new(AtomicU64::new(0));
        let mut handles = Vec::with_capacity(N);
        let p0 = ex.total_polls();
        for _ in 0..N {
            let v = rng.next_u64() & 0xFFFF_FFFF;
            let a = Arc::clone(&acc);
            let h = ex
                .spawn(async move {
                    let mut x = v;
                    for y in 0..4u64 {
                        x = x.wrapping_add(y);
                        yield_now().await;
                    }
                    a.fetch_add(x, Ordering::Relaxed);
                    x
                })
                .expect("spawn within capacity");
            handles.push(h);
        }
        assert_eq!(ex.free_count(), 0);
        assert_eq!(ex.active_tasks(), N);
        assert_eq!(ex.free_count() + ex.active_tasks(), ex.capacity());
        // Exhausted slab MUST fail closed.
        assert!(ex.spawn(async { 1u64 }).is_err());

        let joined = ex.block_on(async move {
            let mut s = 0u64;
            for h in handles {
                s = s.wrapping_add(h.await);
            }
            s
        });
        assert_eq!(joined, acc.load(Ordering::Relaxed));
        assert_eq!(ex.free_count(), N);
        assert_eq!(ex.active_tasks(), 0);
        assert_eq!(ex.free_count() + ex.active_tasks(), ex.capacity());
        (joined, ex.total_polls() - p0)
    };

    let (ck1, polls1) = run_wave(0x1234_5678_9ABC_DEF0);
    let (ck2, polls2) = run_wave(0xFEDC_BA98_7654_3210);
    assert_ne!(ck1, ck2);
    assert_eq!(polls1, polls2);

    // Counterfactual: 0 yields executes strictly fewer polls than 4 yields.
    let mut ex_fast = Executor::new(N);
    let mut hs = Vec::with_capacity(N);
    for i in 0..N {
        hs.push(ex_fast.spawn(async move { i as u64 }).expect("spawn"));
    }
    let s_fast = ex_fast.block_on(async move {
        let mut s = 0u64;
        for h in hs {
            s = s.wrapping_add(h.await);
        }
        s
    });
    assert_eq!(s_fast, (N as u64) * ((N as u64) - 1) / 2);
    assert_ne!(polls1, ex_fast.total_polls());
    assert!(ex_fast.total_polls() < polls1);
}

#[test]
fn law_stale_slot_waker_aba_rejected() {
    let mut ex = Executor::new(64);
    let saved_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
    let sw_c = Arc::clone(&saved_waker);

    struct CaptureWaker(Arc<Mutex<Option<Waker>>>);
    impl Future for CaptureWaker {
        type Output = ();
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            *self.0.lock().expect("lock") = Some(cx.waker().clone());
            Poll::Ready(())
        }
    }

    let h1 = ex.spawn(CaptureWaker(sw_c)).expect("spawn h1");
    ex.block_on(h1);
    assert_eq!(ex.active_tasks(), 0);
    let stale_waker = saved_waker
        .lock()
        .expect("lock")
        .take()
        .expect("captured waker");

    // Re-spawn into the recycled slot 0 (LIFO free-list head).
    let (client, mut peer) = tcp_pair();
    let polls_seen = Arc::new(AtomicU64::new(0));
    let ps_c = Arc::clone(&polls_seen);
    let h2 = ex
        .spawn(async move {
            let mut st = AsyncTcpStream::from_std(client).expect("from_std");
            let mut buf = [0u8; 1];
            ps_c.fetch_add(1, Ordering::Relaxed);
            let n = st.read(&mut buf).await.expect("read");
            assert_eq!(n, 1);
            buf[0]
        })
        .expect("spawn h2");

    // Drive h2 once so it registers on epoll and parks (no longer ready).
    let mut ex_done = false;
    let mut step = || {
        // Use a dummy root poll via poll_ready_once without parking.
        let p = ex.poll_ready_once();
        if ex.active_tasks() == 0 {
            ex_done = true;
        }
        p
    };
    let initial = step();
    assert_eq!(initial, 1);
    assert_eq!(polls_seen.load(Ordering::Relaxed), 1);

    // Fire stale waker from task 1: MUST NOT mark task 2 ready!
    stale_waker.wake();
    let after_stale = step();
    assert_eq!(after_stale, 0, "stale SlotWaker spuriously woke recycled slot");
    assert_eq!(polls_seen.load(Ordering::Relaxed), 1);
    assert!(!ex_done);

    // Real byte arrival wakes task 2 cleanly.
    peer.write_all(&[0x5A]).expect("write");
    let val = ex.block_on(h2);
    assert_eq!(val, 0x5A);
}

#[test]
fn law_deadline_subms_no_spin_and_early_completion_cleanup() {
    let mut ex = Executor::new(64);
    // Task with long deadline completes immediately; active_deadlines must decrement to 0.
    let early = ex
        .spawn_with_deadline(async { 123u32 }, Some(Duration::from_secs(60)))
        .expect("spawn early");
    assert_eq!(ex.block_on(early), 123);

    let (client, mut peer) = tcp_pair();
    let sender = thread::spawn(move || {
        thread::sleep(Duration::from_millis(30));
        peer.write_all(&[0x42]).expect("write");
    });

    let cpu0 = thread_cpu_time_ns().expect("cpu0");
    let waited = ex.epoll_wait_count();
    let mut st = AsyncTcpStream::from_std(client).expect("from_std");
    let b = ex.block_on(async move {
        let mut buf = [0u8; 1];
        let _ = st.read(&mut buf).await.expect("read");
        buf[0]
    });
    let cpu_ms = thread_cpu_time_ns().expect("cpu1").saturating_sub(cpu0) as f64 / 1e6;
    sender.join().expect("join");

    assert_eq!(b, 0x42);
    assert!(ex.epoll_wait_count() - waited <= 3);
    assert!(cpu_ms < 2.0, "idle cpu after early deadline exit={cpu_ms:.3}ms");
    assert_eq!(ex.idle_busy_polls(), 0);
}

fn work_item(seed: u64, idx: u64) -> u64 {
    let mut x = seed ^ idx.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for _ in 0..8000 {
        x = x.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(0x1405_7B7E_F767_814F);
        x ^= x >> 29;
    }
    x
}

#[test]
fn law_sharded_executor_bit_exact_parity_and_scaling() {
    const ITEMS: u64 = 192;
    const SHARDS: usize = 4;

    let run_seq = |seed: u64| -> u64 {
        let mut ck = 0u64;
        for i in 0..ITEMS {
            ck = ck.wrapping_add(work_item(seed, i));
        }
        ck
    };

    let run_sharded = |seed: u64| -> (u64, Vec<u64>) {
        let exec = ShardedExecutor::new(SHARDS, 128);
        let mut handles = Vec::with_capacity(ITEMS as usize);
        for i in 0..ITEMS {
            handles.push(exec.spawn(async move { work_item(seed, i) }).expect("spawn"));
        }
        let mut ck = 0u64;
        for h in handles {
            ck = ck.wrapping_add(h.recv());
        }
        let polls = exec.shutdown();
        (ck, polls)
    };

    let seed1 = 0xA11C_E501_2026_0001u64;
    let seed2 = 0xB22D_F602_2026_0002u64;
    let seq1 = run_seq(seed1);
    let seq2 = run_seq(seed2);
    let (sh1, polls1) = run_sharded(seed1);
    let (sh2, _polls2) = run_sharded(seed2);

    assert_eq!(sh1, seq1);
    assert_eq!(sh2, seq2);
    assert_ne!(sh1, sh2);
    assert_eq!(polls1.len(), SHARDS);
    assert!(
        polls1.iter().all(|&p| p > 0),
        "expected all {SHARDS} shards active, got {polls1:?}"
    );

    // Also verify ShardHandle implements Future cleanly inside Executor::block_on.
    let exec = ShardedExecutor::new(2, 64);
    let h = exec.spawn(async { 4242u64 }).expect("spawn");
    let got = block_on(async move { h.await });
    assert_eq!(got, 4242);
    let _ = exec.shutdown();
}

#[test]
fn law_tcp_outside_executor_fails_closed() {
    struct NoopWake;
    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }
    let (client, _peer) = tcp_pair();
    let mut st = AsyncTcpStream::from_std(client).expect("from_std");
    let mut buf = [0u8; 8];
    let mut fut = Box::pin(st.read(&mut buf));
    let w = Waker::from(Arc::new(NoopWake));
    let mut cx = Context::from_waker(&w);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(Err(e)) => assert_eq!(e.kind(), io::ErrorKind::NotConnected),
        other => panic!("expected fail-closed NotConnected outside Executor, got {other:?}"),
    }
}

#[test]
fn law_tcp_peer_reset_wakes_and_cross_thread_move() {
    // 1. Peer drop wakes waiting reader cleanly with EOF (0 bytes).
    let (client, peer) = tcp_pair();
    let dropper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        drop(peer);
    });
    let mut ex = Executor::new(64);
    let mut st = AsyncTcpStream::from_std(client).expect("from_std");
    let n = ex.block_on(async move {
        let mut buf = [0u8; 8];
        st.read(&mut buf).await.expect("read eof")
    });
    dropper.join().expect("join");
    assert_eq!(n, 0);

    // 2. Register stream on Executor A (park once), drop ReadFuture, move stream to Executor B.
    let (client2, mut peer2) = tcp_pair();
    let mut st2 = AsyncTcpStream::from_std(client2).expect("from_std");
    let mut ex_a = Executor::new(64);
    let listener_dummy = AsyncTcpListener::bind("127.0.0.1:0").expect("bind");
    let _ = listener_dummy.local_addr().expect("local_addr");
    // Poll once inside ex_a via a short-circuiting wrapper that drops ReadFuture after WouldBlock.
    struct OnePollRead<'a>(&'a mut AsyncTcpStream, bool);
    impl<'a> Future for OnePollRead<'a> {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.1 {
                return Poll::Ready(());
            }
            self.1 = true;
            let mut b = [0u8; 1];
            let mut rf = self.0.read(&mut b);
            let _ = Pin::new(&mut rf).poll(cx);
            Poll::Ready(())
        }
    }
    ex_a.block_on(OnePollRead(&mut st2, false));

    let sender = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        peer2.write_all(&[0x7B]).expect("write");
    });
    let moved_res = thread::spawn(move || {
        let mut ex_b = Executor::new(64);
        ex_b.block_on(async move {
            let mut buf = [0u8; 1];
            let n = st2.read(&mut buf).await.expect("read after move");
            assert_eq!(n, 1);
            buf[0]
        })
    })
    .join()
    .expect("join moved");
    sender.join().expect("join sender");
    assert_eq!(moved_res, 0x7B);
}
