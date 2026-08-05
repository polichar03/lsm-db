use lsm_db::Db;
use lsm_db::memtable::btree::BTreeMemTable;
use rocksdb::{DB, Options};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

// Configuration - optimized for fast iteration
const NUM_RECORDS: usize = 10_000;    // Small dataset, loads fast
const NUM_THREADS: usize = 4;
const READS_PER_THREAD: usize = 10_000;  // 40k total reads
const READ_RATIO: f64 = 1.0;  // 100% reads (Workload C)

// ============================================================================
// Latency Tracker
// ============================================================================

struct LatencyStats {
    latencies: Vec<u128>, // microseconds
}

impl LatencyStats {
    fn new() -> Self {
        Self {
            latencies: Vec::new(),
        }
    }

    fn add(&mut self, micros: u128) {
        self.latencies.push(micros);
    }

    fn percentile(&self, p: f64) -> u128 {
        if self.is_empty() {
            return 0;
        }
        let mut sorted = self.latencies.clone();
        sorted.sort();
        let idx = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
        if idx >= sorted.len() {
            sorted[sorted.len() - 1]
        } else {
            sorted[idx]
        }
    }

    fn min(&self) -> u128 {
        self.latencies.iter().min().copied().unwrap_or(0)
    }

    fn max(&self) -> u128 {
        self.latencies.iter().max().copied().unwrap_or(0)
    }

    fn avg(&self) -> u128 {
        if self.is_empty() {
            return 0;
        }
        self.latencies.iter().sum::<u128>() / self.latencies.len() as u128
    }

    fn stddev(&self) -> f64 {
        if self.is_empty() {
            return 0.0;
        }
        let avg = self.avg() as f64;
        let variance: f64 = self.latencies
            .iter()
            .map(|&l| {
                let diff = l as f64 - avg;
                diff * diff
            })
            .sum::<f64>() / self.latencies.len() as f64;
        variance.sqrt()
    }

    fn is_empty(&self) -> bool {
        self.latencies.is_empty()
    }

    fn len(&self) -> usize {
        self.latencies.len()
    }
}

// ============================================================================
// LSM Read Benchmark
// ============================================================================

fn benchmark_lsm_reads() -> LatencyStats {
    std::fs::remove_dir_all("sst_read").ok();
    std::fs::remove_file("wal_read.log").ok();

    let mut db = Db::new("wal_read.log").unwrap();

    // Pre-load data
    println!("  [LSM] Loading {} records...", NUM_RECORDS);
    let load_start = Instant::now();
    for i in 0..NUM_RECORDS {
        let key = format!("key_{:08}", i);
        let value = format!("value_{}", i);
        db.put(key.into_bytes(), value.into_bytes()).ok();
    }
    db.flush(lsm_db::compression::CompressionType::Snappy).ok();
    let load_time = load_start.elapsed().as_secs_f64();
    println!("  [LSM] Loaded in {:.2}s", load_time);

    // Spawn background compaction
    let _compactor = db.spawn_background_compaction(50);

    let db = Arc::new(Mutex::new(db));
    let all_latencies = Arc::new(Mutex::new(Vec::new()));
    let start = Instant::now();
    let mut handles = Vec::new();

    // Spawn threads for concurrent reads
    for thread_id in 0..NUM_THREADS {
        let db_clone = Arc::clone(&db);
        let lat_tracker = Arc::clone(&all_latencies);

        let handle = thread::spawn(move || {
            for op_idx in 0..READS_PER_THREAD {
                let key_idx = (thread_id * READS_PER_THREAD + op_idx) % NUM_RECORDS;
                let key = format!("key_{:08}", key_idx);

                let op_start = Instant::now();
                {
                    let d = db_clone.lock().unwrap();
                    let _ = d.get(key.as_bytes());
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
    let mut stats = LatencyStats::new();
    {
        let lats = all_latencies.lock().unwrap();
        for &lat in lats.iter() {
            stats.add(lat);
        }
    }

    println!("  [LSM] Completed {} reads in {:.2}s ({:.0} ops/sec)",
        NUM_THREADS * READS_PER_THREAD,
        total_time,
        (NUM_THREADS * READS_PER_THREAD) as f64 / total_time
    );

    stats
}

// ============================================================================
// RocksDB Read Benchmark
// ============================================================================

fn benchmark_rocksdb_reads() -> LatencyStats {
    let _ = std::fs::remove_dir_all("rocksdb_read");
    let mut opts = Options::default();
    opts.create_if_missing(true);

    let db = DB::open(&opts, "rocksdb_read").unwrap();

    // Pre-load data
    println!("  [RocksDB] Loading {} records...", NUM_RECORDS);
    let load_start = Instant::now();
    for i in 0..NUM_RECORDS {
        let key = format!("key_{:08}", i);
        let value = format!("value_{}", i);
        db.put(key.as_bytes(), value.as_bytes()).ok();
    }
    let load_time = load_start.elapsed().as_secs_f64();
    println!("  [RocksDB] Loaded in {:.2}s", load_time);

    let db = Arc::new(db);
    let all_latencies = Arc::new(Mutex::new(Vec::new()));
    let start = Instant::now();
    let mut handles = Vec::new();

    // Spawn threads for concurrent reads
    for thread_id in 0..NUM_THREADS {
        let db_clone = Arc::clone(&db);
        let lat_tracker = Arc::clone(&all_latencies);

        let handle = thread::spawn(move || {
            for op_idx in 0..READS_PER_THREAD {
                let key_idx = (thread_id * READS_PER_THREAD + op_idx) % NUM_RECORDS;
                let key = format!("key_{:08}", key_idx);

                let op_start = Instant::now();
                let _ = db_clone.get(key.as_bytes());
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
    let mut stats = LatencyStats::new();
    {
        let lats = all_latencies.lock().unwrap();
        for &lat in lats.iter() {
            stats.add(lat);
        }
    }

    println!("  [RocksDB] Completed {} reads in {:.2}s ({:.0} ops/sec)",
        NUM_THREADS * READS_PER_THREAD,
        total_time,
        (NUM_THREADS * READS_PER_THREAD) as f64 / total_time
    );

    stats
}

// ============================================================================
// Report Functions
// ============================================================================

fn report_stats(name: &str, stats: &LatencyStats) {
    println!("\n[{}] Latency Statistics (microseconds):", name);
    println!("  Min:      {} µs", stats.min());
    println!("  P50:      {} µs", stats.percentile(50.0));
    println!("  P95:      {} µs", stats.percentile(95.0));
    println!("  P99:      {} µs", stats.percentile(99.0));
    println!("  P999:     {} µs", stats.percentile(99.9));
    println!("  Max:      {} µs", stats.max());
    println!("  Avg:      {} µs", stats.avg());
    println!("  Std Dev:  {:.1} µs (predictability)", stats.stddev());
}

fn compare_stats(lsm_stats: &LatencyStats, rocks_stats: &LatencyStats) {
    println!("\n{}", "=".repeat(80));
    println!("COMPARISON: Read-Intensive Concurrent Workload");
    println!("{}", "=".repeat(80));

    let metrics = vec![
        ("P50", lsm_stats.percentile(50.0), rocks_stats.percentile(50.0)),
        ("P95", lsm_stats.percentile(95.0), rocks_stats.percentile(95.0)),
        ("P99", lsm_stats.percentile(99.0), rocks_stats.percentile(99.0)),
        ("P999", lsm_stats.percentile(99.9), rocks_stats.percentile(99.9)),
    ];

    println!("\n  Latency Comparison:");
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

    // Predictability comparison (lower stddev = better)
    println!("\n  Predictability (Latency Stability):");
    println!("  Your LSM Std Dev:  {:.1} µs", lsm_stats.stddev());
    println!("  RocksDB Std Dev:   {:.1} µs", rocks_stats.stddev());

    if lsm_stats.stddev() < rocks_stats.stddev() {
        let improvement = ((rocks_stats.stddev() - lsm_stats.stddev()) / rocks_stats.stddev()) * 100.0;
        println!("\n  ✓ Your LSM has {:.1}% BETTER predictability", improvement);
        println!("    (Lower variance = more consistent latency)");
    } else {
        let gap = ((lsm_stats.stddev() - rocks_stats.stddev()) / rocks_stats.stddev()) * 100.0;
        println!("\n  RocksDB has {:.1}% better predictability", gap);
    }
}

// ============================================================================
// Main Test
// ============================================================================

#[test]
fn read_concurrent_workload() {
    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║        READ-INTENSIVE CONCURRENT TEST: Memory Safety & Predictability         ║");
    println!("║              Workload C (100% reads) - {} threads", NUM_THREADS);
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");

    println!("\n[CONFIGURATION]");
    println!("  Dataset:     {} records", NUM_RECORDS);
    println!("  Threads:     {}", NUM_THREADS);
    println!("  Workload:    100% reads (YCSB Workload C)");
    println!("  Total Reads: {}", NUM_THREADS * READS_PER_THREAD);

    println!("\n[LSM BENCHMARK]");
    let lsm_stats = benchmark_lsm_reads();
    report_stats("YOUR LSM", &lsm_stats);

    println!("\n[ROCKSDB BENCHMARK]");
    let rocks_stats = benchmark_rocksdb_reads();
    report_stats("RocksDB", &rocks_stats);

    compare_stats(&lsm_stats, &rocks_stats);

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                            RUST ADVANTAGES SHOWN                              ║");
    println!("║                                                                                ║");
    println!("║  Why Rust is Great for Databases:                                            ║");
    println!("║  • No garbage collection = predictable tail latency (no GC pauses)           ║");
    println!("║  • Memory-safe concurrent access (no data races, guaranteed safety)         ║");
    println!("║  • Compile-time thread safety guarantees                                    ║");
    println!("║  • Performance comparable to C/C++ without runtime overhead                 ║");
    println!("║                                                                                ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
}
