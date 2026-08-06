// LSM-DB Benchmark Suite
//
// This file serves as documentation for running the benchmarks.
// Run benchmarks with: cargo test --test <benchmark_name> -- --nocapture
//
// Available benchmarks:
//
// 1. Sequential Write Performance
//    cargo test --test perf_microbench -- --nocapture
//    Measures: LSM throughput for 50k sequential writes
//    Expected: ~300k ops/sec
//
// 2. LSM vs RocksDB Comparison
//    cargo test --test compare_rocksdb -- --nocapture
//    Measures: LSM vs RocksDB on same workload
//    Expected: RocksDB ~3.2M ops/sec, LSM ~300k ops/sec (10.7x slower)
//
// 3. Concurrent Mixed Workload
//    cargo test --test concurrent_benchmark -- --nocapture
//    Measures: Read-heavy (95% reads), balanced (50/50), write-heavy (95% writes)
//    Expected: 200-2400 ops/sec (architectural limitation)
//
// 4. YCSB Workload Simulation
//    cargo test --test ycsb_benchmark -- --nocapture
//    Measures: YCSB workload patterns A-E
//    Expected: Varies by workload (50-95% read operations)
//
// Run all tests:
//    cargo test --lib
//    cargo test --tests -- --nocapture
//
// Run with release optimizations:
//    cargo test --test perf_microbench --release -- --nocapture
//
// Profile with performance data:
//    cargo test --test perf_microbench --release -- --nocapture
//
// For detailed profiling, see individual test files in tests/

fn main() {
    println!("LSM-DB Benchmark Suite");
    println!("======================");
    println!();
    println!("To run benchmarks, use:");
    println!("  cargo test --test <name> --release -- --nocapture");
    println!();
    println!("Available benchmarks:");
    println!("  - perf_microbench: Sequential write performance (50k records)");
    println!("  - compare_rocksdb: LSM vs RocksDB comparison");
    println!("  - concurrent_benchmark: Concurrent read/write workloads");
    println!("  - ycsb_benchmark: YCSB workload patterns");
    println!();
    println!("Run all tests:");
    println!("  cargo test --release -- --nocapture");
}
