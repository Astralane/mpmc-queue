use mpmc_queue::{BoundedQueue, MpmcQueue};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const OPS_PER_THREAD: usize = 200_000;
const WARMUP_ITERS: usize = 1;
const BENCH_ITERS: usize = 3;

struct BenchResult {
    label: String,
    ops_per_sec: f64,
    duration: Duration,
    total_ops: usize,
}

fn bench_symmetric(producers: usize, consumers: usize, capacity: usize) -> BenchResult {
    let label = format!(
        "{:>2}P/{:<2}C  cap={:<5}",
        producers, consumers, capacity
    );

    // Warmup
    for _ in 0..WARMUP_ITERS {
        run_once(producers, consumers, capacity);
    }

    let mut best = Duration::from_secs(u64::MAX);
    for _ in 0..BENCH_ITERS {
        let d = run_once(producers, consumers, capacity);
        if d < best {
            best = d;
        }
    }

    let total_ops = producers.max(consumers) * OPS_PER_THREAD * 2; // push + pop
    let ops_per_sec = total_ops as f64 / best.as_secs_f64();

    BenchResult {
        label,
        ops_per_sec,
        duration: best,
        total_ops,
    }
}

fn run_once(producers: usize, consumers: usize, capacity: usize) -> Duration {
    // Each producer pushes OPS_PER_THREAD items.
    // Total items = producers * OPS_PER_THREAD.
    // Each consumer pops (producers * OPS_PER_THREAD / consumers) items.
    let total_items = producers * OPS_PER_THREAD;
    let per_consumer = total_items / consumers;
    assert_eq!(
        per_consumer * consumers,
        total_items,
        "total items must divide evenly among consumers"
    );

    let q = Arc::new(MpmcQueue::<u64>::new(capacity));
    let barrier = Arc::new(Barrier::new(producers + consumers));

    let start_time = Arc::new(std::sync::Mutex::new(None::<Instant>));
    let end_time = Arc::new(std::sync::Mutex::new(None::<Instant>));

    let mut handles = Vec::with_capacity(producers + consumers);

    for _ in 0..producers {
        let q = Arc::clone(&q);
        let b = Arc::clone(&barrier);
        let st = Arc::clone(&start_time);
        handles.push(thread::spawn(move || {
            b.wait();
            {
                let mut lock = st.lock().unwrap();
                let now = Instant::now();
                if lock.is_none() || now < lock.unwrap() {
                    *lock = Some(now);
                }
            }
            for i in 0..OPS_PER_THREAD as u64 {
                q.push(i);
            }
        }));
    }

    for _ in 0..consumers {
        let q = Arc::clone(&q);
        let b = Arc::clone(&barrier);
        let et = Arc::clone(&end_time);
        handles.push(thread::spawn(move || {
            b.wait();
            for _ in 0..per_consumer {
                q.pop();
            }
            let now = Instant::now();
            let mut lock = et.lock().unwrap();
            if lock.is_none() || now > lock.unwrap() {
                *lock = Some(now);
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let start = start_time.lock().unwrap().unwrap();
    let end = end_time.lock().unwrap().unwrap();
    end.duration_since(start)
}

fn main() {
    println!("Bounded MPMC Queue — Throughput Benchmark");
    println!("==========================================");
    println!(
        "Each producer pushes {} items. Best of {} iterations.\n",
        OPS_PER_THREAD, BENCH_ITERS
    );

    let thread_counts = [1, 2, 4, 8, 16];
    let capacities = [64, 256, 1024];

    // --- Symmetric benchmarks ---
    println!("Symmetric (N producers, N consumers):");
    println!("{:<22} {:>14} {:>12}", "Config", "ops/sec", "time");
    println!("{}", "-".repeat(50));

    let mut results = Vec::new();
    for &threads in &thread_counts {
        for &cap in &capacities {
            let r = bench_symmetric(threads, threads, cap);
            println!(
                "{:<22} {:>14.0} {:>10.2?}",
                r.label, r.ops_per_sec, r.duration
            );
            results.push(r);
        }
    }

    // --- Asymmetric benchmarks ---
    println!("\nAsymmetric workloads:");
    println!("{:<22} {:>14} {:>12}", "Config", "ops/sec", "time");
    println!("{}", "-".repeat(50));

    let asymmetric = [
        (8, 2, 256),
        (2, 8, 256),
        (16, 4, 256),
        (4, 16, 256),
        (8, 2, 1024),
        (2, 8, 1024),
    ];

    for &(p, c, cap) in &asymmetric {
        let r = bench_symmetric(p, c, cap);
        println!(
            "{:<22} {:>14.0} {:>10.2?}",
            r.label, r.ops_per_sec, r.duration
        );
    }

    println!("\nDone.");
}
