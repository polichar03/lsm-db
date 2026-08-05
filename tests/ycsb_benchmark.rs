use lsm_db::Db;
use lsm_db::memtable::btree::BTreeMemTable;
use rocksdb::{DB, Options};
use std::time::Instant;

// YCSB Configuration
const LOAD_SIZE: usize = 100_000;  // Number of records to load
const RUN_SIZE: usize = 100_000;   // Number of operations in run phase

// ============================================================================
// YCSB Workload Definitions
// ============================================================================

#[derive(Clone, Copy, Debug)]
pub enum YcsbWorkload {
    A, // 50% read, 50% update
    B, // 95% read, 5% update
    C, // 100% read
    D, // Read latest
    E, // Short ranges
}

impl YcsbWorkload {
    fn name(&self) -> &'static str {
        match self {
            Self::A => "Workload A (50% read, 50% update)",
            Self::B => "Workload B (95% read, 5% update)",
            Self::C => "Workload C (100% read)",
            Self::D => "Workload D (Read latest/time-series)",
            Self::E => "Workload E (Short range queries)",
        }
    }

    fn operation(&self, op_index: usize, total_records: usize) -> Operation {
        let rand_key = (op_index.wrapping_mul(7919) % total_records) as u64;

        match self {
            Self::A => {
                if op_index % 2 == 0 {
                    Operation::Read(rand_key)
                } else {
                    Operation::Update(rand_key)
                }
            }
            Self::B => {
                if op_index % 20 == 0 {
                    Operation::Update(rand_key)
                } else {
                    Operation::Read(rand_key)
                }
            }
            Self::C => Operation::Read(rand_key),
            Self::D => {
                // Read latest: bias towards newer records
                let latest_bias = (total_records as f64 * 0.2) as u64; // 20% of records
                let adjusted_key = total_records as u64 - (op_index as u64 % latest_bias);
                Operation::Read(adjusted_key)
            }
            Self::E => {
                // Short range: scan 100 records
                let scan_length = 100;
                Operation::Scan(rand_key, scan_length)
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Operation {
    Read(u64),
    Update(u64),
    Scan(u64, usize), // start_key, length
}

// ============================================================================
// Latency Tracker
// ============================================================================

pub struct LatencyTracker {
    latencies: Vec<u128>, // microseconds
}

impl LatencyTracker {
    fn new() -> Self {
        Self {
            latencies: Vec::new(),
        }
    }

    fn record(&mut self, micros: u128) {
        self.latencies.push(micros);
    }

    fn percentile(&self, p: f64) -> u128 {
        if self.latencies.is_empty() {
            return 0;
        }
        let mut sorted = self.latencies.clone();
        sorted.sort();
        let idx = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
        sorted[idx.saturating_sub(1)]
    }

    fn min(&self) -> u128 {
        self.latencies.iter().copied().min().unwrap_or(0)
    }

    fn max(&self) -> u128 {
        self.latencies.iter().copied().max().unwrap_or(0)
    }

    fn avg(&self) -> u128 {
        if self.latencies.is_empty() {
            return 0;
        }
        self.latencies.iter().sum::<u128>() / self.latencies.len() as u128
    }
}

// ============================================================================
// YOUR LSM YCSB IMPLEMENTATION
// ============================================================================

struct YcsbBenchmarkLsm {
    db: Db<BTreeMemTable>,
}

impl YcsbBenchmarkLsm {
    fn new() -> Self {
        std::fs::remove_dir_all("sst_ycsb").ok();
        std::fs::remove_file("wal_ycsb.log").ok();

        let db = Db::new("wal_ycsb.log").unwrap();

        // Spawn background compaction thread (check every 100ms)
        let _compactor = db.spawn_background_compaction(100);

        // Note: We intentionally don't join the compactor thread since it runs indefinitely.
        // It will be cleaned up when the process exits.

        Self { db }
    }

    fn load(&mut self, num_records: usize) {
        println!("\n[YOUR LSM] Load phase: inserting {} records...", num_records);
        let start = Instant::now();

        for i in 0..num_records {
            let key = format!("user{:010}", i);
            let value = format!("field0=value_{};field1=data_{}", i, i % 1000);
            if i % 1000 == 0 && i > 0 {
                eprintln!("  Inserted {} records", i);
            }
            match self.db.put(key.into_bytes(), value.into_bytes()) {
                Ok(_) => {},
                Err(e) => {
                    eprintln!("\nError at record {}: {:?}", i, e);
                    eprintln!("Error string: {}", e);
                    panic!("Load failed at record {}: {:?}", i, e);
                }
            }
        }

        // Flush to ensure data is written to disk
        if let Err(e) = self.db.flush(lsm_db::compression::CompressionType::None) {
            eprintln!("Flush error: {:?}", e);
        }

        let elapsed = start.elapsed();
        println!("  Loaded {} records in {:.2}s ({:.0} ops/sec)",
            num_records,
            elapsed.as_secs_f64(),
            num_records as f64 / elapsed.as_secs_f64()
        );
    }

    fn run(&mut self, workload: YcsbWorkload, num_ops: usize) -> LatencyTracker {
        println!("\n[YOUR LSM] Run phase: {} with {} operations...", workload.name(), num_ops);
        let mut tracker = LatencyTracker::new();
        let start = Instant::now();

        for i in 0..num_ops {
            let op = workload.operation(i, LOAD_SIZE);
            let op_start = Instant::now();

            match op {
                Operation::Read(key_idx) => {
                    let key = format!("user{:010}", key_idx);
                    let _ = self.db.get(key.as_bytes());
                }
                Operation::Update(key_idx) => {
                    let key = format!("user{:010}", key_idx);
                    let value = format!("field0=updated_{};field1=data_{}", i, i % 1000);
                    let _ = self.db.put(key.into_bytes(), value.into_bytes());
                }
                Operation::Scan(start_key, length) => {
                    let start_key_str = format!("user{:010}", start_key);
                    let end_key_str = format!("user{:010}", start_key + length as u64);
                    if let Ok(mut iter) = self.db.get_range(start_key_str.as_bytes(), end_key_str.as_bytes()) {
                        let mut count = 0;
                        while let Some(_) = iter.next() {
                            count += 1;
                            if count >= length {
                                break;
                            }
                        }
                    }
                }
            }

            tracker.record(op_start.elapsed().as_micros());
        }

        let elapsed = start.elapsed();
        println!("  Completed {} operations in {:.2}s ({:.0} ops/sec)",
            num_ops,
            elapsed.as_secs_f64(),
            num_ops as f64 / elapsed.as_secs_f64()
        );

        tracker
    }

    fn cleanup(&self) {
        std::fs::remove_dir_all("sst_ycsb").ok();
    }
}

// ============================================================================
// ROCKSDB YCSB IMPLEMENTATION
// ============================================================================

struct YcsbBenchmarkRocks {
    db: DB,
}

impl YcsbBenchmarkRocks {
    fn new() -> Self {
        std::fs::remove_dir_all("rocksdb_ycsb").ok();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, "rocksdb_ycsb").unwrap();
        Self { db }
    }

    fn load(&self, num_records: usize) {
        println!("\n[RocksDB] Load phase: inserting {} records...", num_records);
        let start = Instant::now();

        for i in 0..num_records {
            let key = format!("user{:010}", i);
            let value = format!("field0=value_{};field1=data_{}", i, i % 1000);
            self.db.put(key.as_bytes(), value.as_bytes()).unwrap();
        }

        let elapsed = start.elapsed();
        println!("  Loaded {} records in {:.2}s ({:.0} ops/sec)",
            num_records,
            elapsed.as_secs_f64(),
            num_records as f64 / elapsed.as_secs_f64()
        );
    }

    fn run(&self, workload: YcsbWorkload, num_ops: usize) -> LatencyTracker {
        println!("\n[RocksDB] Run phase: {} with {} operations...", workload.name(), num_ops);
        let mut tracker = LatencyTracker::new();
        let start = Instant::now();

        for i in 0..num_ops {
            let op = workload.operation(i, LOAD_SIZE);
            let op_start = Instant::now();

            match op {
                Operation::Read(key_idx) => {
                    let key = format!("user{:010}", key_idx);
                    let _ = self.db.get(key.as_bytes());
                }
                Operation::Update(key_idx) => {
                    let key = format!("user{:010}", key_idx);
                    let value = format!("field0=updated_{};field1=data_{}", i, i % 1000);
                    let _ = self.db.put(key.as_bytes(), value.as_bytes());
                }
                Operation::Scan(start_key, length) => {
                    let start_key_str = format!("user{:010}", start_key);
                    let mut iter = self.db.raw_iterator();
                    iter.seek(start_key_str.as_bytes());
                    let mut count = 0;
                    while iter.valid() && count < length {
                        iter.next();
                        count += 1;
                    }
                }
            }

            tracker.record(op_start.elapsed().as_micros());
        }

        let elapsed = start.elapsed();
        println!("  Completed {} operations in {:.2}s ({:.0} ops/sec)",
            num_ops,
            elapsed.as_secs_f64(),
            num_ops as f64 / elapsed.as_secs_f64()
        );

        tracker
    }

    fn cleanup(&self) {
        std::fs::remove_dir_all("rocksdb_ycsb").ok();
    }
}

// ============================================================================
// LATENCY REPORTING
// ============================================================================

fn report_latencies(name: &str, tracker: &LatencyTracker) {
    println!("\n  [{}] Latency Statistics (microseconds):", name);
    println!("    Min:  {:>8} µs", tracker.min());
    println!("    P50:  {:>8} µs", tracker.percentile(50.0));
    println!("    P95:  {:>8} µs", tracker.percentile(95.0));
    println!("    P99:  {:>8} µs", tracker.percentile(99.0));
    println!("    P999: {:>8} µs", tracker.percentile(99.9));
    println!("    Max:  {:>8} µs", tracker.max());
    println!("    Avg:  {:>8} µs", tracker.avg());
}

fn compare_workloads(name: &str, lsm: &LatencyTracker, rocks: &LatencyTracker) {
    println!("\n[COMPARISON] {}", name);
    println!("  P50  - Your LSM: {:>8} µs | RocksDB: {:>8} µs | Ratio: {:.2}x",
        lsm.percentile(50.0), rocks.percentile(50.0),
        lsm.percentile(50.0) as f64 / rocks.percentile(50.0).max(1) as f64
    );
    println!("  P95  - Your LSM: {:>8} µs | RocksDB: {:>8} µs | Ratio: {:.2}x",
        lsm.percentile(95.0), rocks.percentile(95.0),
        lsm.percentile(95.0) as f64 / rocks.percentile(95.0).max(1) as f64
    );
    println!("  P99  - Your LSM: {:>8} µs | RocksDB: {:>8} µs | Ratio: {:.2}x",
        lsm.percentile(99.0), rocks.percentile(99.0),
        lsm.percentile(99.0) as f64 / rocks.percentile(99.0).max(1) as f64
    );
    println!("  P999 - Your LSM: {:>8} µs | RocksDB: {:>8} µs | Ratio: {:.2}x",
        lsm.percentile(99.9), rocks.percentile(99.9),
        lsm.percentile(99.9) as f64 / rocks.percentile(99.9).max(1) as f64
    );
}

// ============================================================================
// BENCHMARK RUNNERS
// ============================================================================

fn run_benchmark_workload(workload: YcsbWorkload) {
    println!("\n{}", "=".repeat(80));
    println!("YCSB BENCHMARK: {}", workload.name());
    println!("Load size: {}, Run size: {}", LOAD_SIZE, RUN_SIZE);
    println!("{}", "=".repeat(80));

    // Run YOUR LSM
    let mut lsm = YcsbBenchmarkLsm::new();
    lsm.load(LOAD_SIZE);
    let lsm_latency = lsm.run(workload, RUN_SIZE);
    report_latencies("YOUR LSM", &lsm_latency);
    lsm.cleanup();

    // Run RocksDB
    let rocks = YcsbBenchmarkRocks::new();
    rocks.load(LOAD_SIZE);
    let rocks_latency = rocks.run(workload, RUN_SIZE);
    report_latencies("RocksDB", &rocks_latency);
    rocks.cleanup();

    // Compare
    compare_workloads(&format!("{:?}", workload), &lsm_latency, &rocks_latency);
}

#[test]
fn ycsb_workload_a() {
    run_benchmark_workload(YcsbWorkload::A);
}

#[test]
fn ycsb_workload_b() {
    run_benchmark_workload(YcsbWorkload::B);
}

#[test]
fn ycsb_workload_c() {
    run_benchmark_workload(YcsbWorkload::C);
}

#[test]
fn ycsb_workload_d() {
    run_benchmark_workload(YcsbWorkload::D);
}

#[test]
fn ycsb_workload_e() {
    run_benchmark_workload(YcsbWorkload::E);
}

#[test]
fn ycsb_all_workloads() {
    println!("\n\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                    YCSB COMPREHENSIVE BENCHMARK SUITE                         ║");
    println!("║                   Your LSM vs RocksDB Comparison                              ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");

    run_benchmark_workload(YcsbWorkload::A);
    run_benchmark_workload(YcsbWorkload::B);
    run_benchmark_workload(YcsbWorkload::C);
    run_benchmark_workload(YcsbWorkload::D);
    run_benchmark_workload(YcsbWorkload::E);

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                          BENCHMARK COMPLETE                                   ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
}
