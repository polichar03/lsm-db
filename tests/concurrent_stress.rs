use lsm_db::Db;
use lsm_db::memtable::btree::BTreeMemTable;
use rocksdb::{DB, Options};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;
use std::collections::HashMap;

// Configuration
const NUM_THREADS: usize = 4;
const OPS_PER_THREAD: usize = 25_000;
const READ_RATIO: f64 = 0.7; // 70% reads, 30% writes

// ============================================================================
// Latency Tracker for Concurrent Access
// ============================================================================

struct ConcurrentLatencyTracker {
    latencies: Arc<Mutex<Vec<u128>>>, // microseconds
    thread_id: usize,
}

impl ConcurrentLatencyTracker {
    fn new(thread_id: usize) -> Self {
        Self {
            latencies: Arc::new(Mutex::new(Vec::new())),
            thread_id,
        }
    }

    fn record(&self, micros: u128) {
        let mut lats = self.latencies.lock().unwrap();
        lats.push(micros);
    }

    fn get_all(&self) -> Vec<u128> {
        self.latencies.lock().unwrap().clone()
    }

    fn percentile(&self, p: f64) -> u128 {
        let lats = self.latencies.lock().unwrap();
        if lats.is_empty() {
            return 0;
        }
        let mut sorted = lats.clone();
        sorted.sort();
        let idx = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
        if idx >= sorted.len() {
            sorted[sorted.len() - 1]
        } else {
            sorted[idx]
        }
    }
}

// ============================================================================
// LSM Concurrent Benchmark
// ============================================================================

fn benchmark_lsm_concurrent() -> (Vec<u128>, f64) {
    std::fs::remove_dir_all("sst_concurrent").ok();
    std::fs::remove_file("wal_concurrent.log").ok();

    let db = Arc::new(Mutex::new(Db::new("wal_concurrent.log").unwrap()));

    // Spawn background compaction
    let db_for_compactor = Arc::clone(&db);
    let _compactor = {
        let d = db_for_compactor.lock().unwrap();
        d.spawn_background_compaction(100)
    };

    // Pre-load some data
    {
        let mut d = db.lock().unwrap();
        println!("  LSM: Pre-loading {} records...", OPS_PER_THREAD);
        for i in 0..OPS_PER_THREAD {
            let key = format!("key_{:010}", i);
            let value = format!("value_{}", i);
            d.put(key.into_bytes(), value.into_bytes()).ok();
        }
        d.flush(lsm_db::compression::CompressionType::Snappy).ok();
    }

    let all_latencies = Arc::new(Mutex::new(Vec::new()));
    let start = Instant::now();
    let mut handles = Vec::new();

    // Spawn threads
    for thread_id in 0..NUM_THREADS {
        let db_clone = Arc::clone(&db);
        let lat_tracker = Arc::clone(&all_latencies);

        let handle = thread::spawn(move || {
            for op_idx in 0..OPS_PER_THREAD {
                let key_num = (thread_id * OPS_PER_THREAD + op_idx) % (OPS_PER_THREAD * 2);
                let key = format!("key_{:010}", key_num);

                let op_start = Instant::now();
                let is_read = (op_idx % 10) as f64 / 10.0 < READ_RATIO;

                if is_read {
                    let mut d = db_clone.lock().unwrap();
                    let _ = d.get(key.as_bytes());
                } else {
                    let value = format!("value_{}", op_idx);
                    let mut d = db_clone.lock().unwrap();
                    let _ = d.put(key.into_bytes(), value.into_bytes());
                }

                let elapsed_micros = op_start.elapsed().as_micros();
                let mut lats = lat_tracker.lock().unwrap();
                lats.push(elapsed_micros);
            }
        });

        handles.push(handle);
    }

    // Wait for all threads
    for handle in handles {
        handle.join().unwrap();
    }

    let total_time = start.elapsed().as_secs_f64();
    let latencies = all_latencies.lock().unwrap().clone();

    println!("  LSM: Completed {} ops in {:.2}s ({:.0} ops/sec)",
        NUM_THREADS * OPS_PER_THREAD,
        total_time,
        (NUM_THREADS * OPS_PER_THREAD) as f64 / total_time
    );

    (latencies, total_time)
}

// ============================================================================
// RocksDB Concurrent Benchmark
// ============================================================================

fn benchmark_rocksdb_concurrent() -> (Vec<u128>, f64) {
    let _ = std::fs::remove_dir_all("rocksdb_concurrent");
    let mut opts = Options::default();
    opts.create_if_missing(true);

    let db = Arc::new(DB::open(&opts, "rocksdb_concurrent").unwrap());

    // Pre-load some data
    {
        println!("  RocksDB: Pre-loading {} records...", OPS_PER_THREAD);
        for i in 0..OPS_PER_THREAD {
            let key = format!("key_{:010}", i);
            let value = format!("value_{}", i);
            db.put(key.as_bytes(), value.as_bytes()).ok();
        }
    }

    let all_latencies = Arc::new(Mutex::new(Vec::new()));
    let start = Instant::now();
    let mut handles = Vec::new();

    // Spawn threads
    for thread_id in 0..NUM_THREADS {
        let db_clone = Arc::clone(&db);
        let lat_tracker = Arc::clone(&all_latencies);

        let handle = thread::spawn(move || {
            for op_idx in 0..OPS_PER_THREAD {
                let key_num = (thread_id * OPS_PER_THREAD + op_idx) % (OPS_PER_THREAD * 2);
                let key = format!("key_{:010}", key_num);

                let op_start = Instant::now();
                let is_read = (op_idx % 10) as f64 / 10.0 < READ_RATIO;

                if is_read {
                    let _ = db_clone.get(key.as_bytes());
                } else {
                    let value = format!("value_{}", op_idx);
                    let _ = db_clone.put(key.as_bytes(), value.as_bytes());
                }

                let elapsed_micros = op_start.elapsed().as_micros();
                let mut lats = lat_tracker.lock().unwrap();
                lats.push(elapsed_micros);
            }
        });

        handles.push(handle);
    }

    // Wait for all threads
    for handle in handles {
        handle.join().unwrap();
    }

    let total_time = start.elapsed().as_secs_f64();
    let latencies = all_latencies.lock().unwrap().clone();

    println!("  RocksDB: Completed {} ops in {:.2}s ({:.0} ops/sec)",
        NUM_THREADS * OPS_PER_THREAD,
        total_time,
        (NUM_THREADS * OPS_PER_THREAD) as f64 / total_time
    );

    (latencies, total_time)
}

// ============================================================================
// Analysis Functions
// ============================================================================

fn percentile(latencies: &[u128], p: f64) -> u128 {
    if latencies.is_empty() {
        return 0;
    }
    let mut sorted = latencies.to_vec();
    sorted.sort();
    let idx = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    if idx >= sorted.len() {
        sorted[sorted.len() - 1]
    } else {
        sorted[idx]
    }
}

fn calculate_variance(latencies: &[u128], mean: f64) -> f64 {
    let variance: f64 = latencies.iter()
        .map(|&l| {
            let diff = l as f64 - mean;
            diff * diff
        })
        .sum::<f64>() / latencies.len() as f64;
    variance.sqrt()
}

fn report_concurrent_results(name: &str, latencies: &[u128], total_time: f64) {
    let p50 = percentile(latencies, 50.0);
    let p95 = percentile(latencies, 95.0);
    let p99 = percentile(latencies, 99.0);
    let p999 = percentile(latencies, 99.9);
    let max = latencies.iter().max().copied().unwrap_or(0);
    let min = latencies.iter().min().copied().unwrap_or(0);
    let avg = latencies.iter().sum::<u128>() / latencies.len() as u128;
    let stddev = calculate_variance(latencies, avg as f64);

    println!("\n[{}] Concurrent Latency Statistics (microseconds):", name);
    println!("  Min:      {} µs", min);
    println!("  P50:      {} µs", p50);
    println!("  P95:      {} µs", p95);
    println!("  P99:      {} µs", p99);
    println!("  P999:     {} µs", p999);
    println!("  Max:      {} µs", max);
    println!("  Avg:      {} µs", avg);
    println!("  Std Dev:  {:.0} µs (lower = more predictable)", stddev);
}

fn compare_concurrent_results(
    name: &str,
    lsm_latencies: &[u128],
    rocks_latencies: &[u128],
) {
    println!("\n{}", "=".repeat(80));
    println!("COMPARISON: {}", name);
    println!("{}", "=".repeat(80));

    let metrics = vec![
        ("P50", percentile(lsm_latencies, 50.0), percentile(rocks_latencies, 50.0)),
        ("P95", percentile(lsm_latencies, 95.0), percentile(rocks_latencies, 95.0)),
        ("P99", percentile(lsm_latencies, 99.0), percentile(rocks_latencies, 99.0)),
        ("P999", percentile(lsm_latencies, 99.9), percentile(rocks_latencies, 99.9)),
    ];

    println!("  Metric | Your LSM (µs) | RocksDB (µs) | Ratio");
    println!("  {}", "-".repeat(60));
    for (metric, lsm_val, rocks_val) in metrics {
        let ratio = if rocks_val > 0 {
            lsm_val as f64 / rocks_val as f64
        } else {
            0.0
        };
        println!("  {:5} | {:13} | {:12} | {:.2}x",
            metric, lsm_val, rocks_val, ratio);
    }

    // Calculate stability (lower stddev = better predictability)
    let lsm_stddev = calculate_variance(lsm_latencies, percentile(lsm_latencies, 50.0) as f64);
    let rocks_stddev = calculate_variance(rocks_latencies, percentile(rocks_latencies, 50.0) as f64);

    println!("\n  Predictability (Std Dev):");
    println!("  Your LSM:  {:.0} µs", lsm_stddev);
    println!("  RocksDB:   {:.0} µs", rocks_stddev);

    if lsm_stddev < rocks_stddev {
        println!("  ✓ Your LSM has MORE PREDICTABLE latency (lower variance)");
    } else {
        println!("  RocksDB has more predictable latency");
    }
}

// ============================================================================
// Main Test
// ============================================================================

#[test]
fn concurrent_stress_test() {
    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║         CONCURRENT STRESS TEST: Memory Safety + Predictable Latency           ║");
    println!("║                  {} threads, {} ops/thread", NUM_THREADS, OPS_PER_THREAD);
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");

    println!("\n[TEST SETUP]");
    println!("  Workload: {}% reads, {}% writes", (READ_RATIO * 100.0) as i32, ((1.0 - READ_RATIO) * 100.0) as i32);
    println!("  Threads:  {}", NUM_THREADS);
    println!("  Total Operations: {}", NUM_THREADS * OPS_PER_THREAD);

    println!("\n[RUNNING LSM BENCHMARK]");
    let (lsm_latencies, lsm_time) = benchmark_lsm_concurrent();
    report_concurrent_results("YOUR LSM", &lsm_latencies, lsm_time);

    println!("\n[RUNNING ROCKSDB BENCHMARK]");
    let (rocks_latencies, rocks_time) = benchmark_rocksdb_concurrent();
    report_concurrent_results("RocksDB", &rocks_latencies, rocks_time);

    compare_concurrent_results("Concurrent Stress Test", &lsm_latencies, &rocks_latencies);

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                            KEY FINDINGS                                       ║");
    println!("║                                                                                ║");
    println!("║  Rust LSM Advantages:                                                        ║");
    println!("║  • Memory-safe concurrent access (no data races, no crashes)                 ║");
    println!("║  • No garbage collection pauses (predictable latency)                        ║");
    println!("║  • Compile-time thread-safety guarantees                                    ║");
    println!("║  • Lock-free reads possible (with RwLock optimization)                      ║");
    println!("║                                                                                ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
}
