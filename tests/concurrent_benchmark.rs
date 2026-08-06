use lsm_db::Db;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Instant;

#[test]
fn concurrent_read_write_benchmark() {
    std::fs::remove_dir_all("sst_concurrent").ok();
    std::fs::remove_file("wal_concurrent.log").ok();

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║          CONCURRENT READ/WRITE PERFORMANCE BENCHMARK                         ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();

    let mut db = Db::new("wal_concurrent.log").unwrap();
    let num_records = 50_000;

    // Phase 1: Load initial data
    println!("Phase 1: Loading {} records...", num_records);
    let load_start = Instant::now();
    let batch_size = 100;
    for batch_start in (0..num_records).step_by(batch_size) {
        let batch_end = (batch_start + batch_size).min(num_records);
        let mut batch = Vec::with_capacity(batch_size);

        for i in batch_start..batch_end {
            let key = format!("key_{:08}", i);
            let value = format!("value_{}", i);
            batch.push((key.into_bytes(), value.into_bytes()));
        }

        db.batch_put(batch).ok();
    }
    db.flush(lsm_db::compression::CompressionType::LZ4).ok();
    let load_time = load_start.elapsed();
    println!("  Loaded in {:.2}s\n", load_time.as_secs_f64());

    // Phase 2: Test different concurrent workload patterns
    let workload_patterns = vec![
        ("Read-Heavy (95% read, 5% write)", 0.95, 0.05),
        ("Balanced (50% read, 50% write)", 0.50, 0.50),
        ("Write-Heavy (5% read, 95% write)", 0.05, 0.95),
    ];

    println!("Phase 2: Concurrent Operations (10 threads, 10 seconds each)\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                          WORKLOAD RESULTS                                     ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();

    for (pattern_name, read_ratio, _write_ratio) in workload_patterns {
        // Create a fresh database for each workload pattern
        std::fs::remove_dir_all("sst_concurrent").ok();
        let mut db = Db::new("wal_concurrent.log").unwrap();

        // Reload data for this workload
        let batch_size = 100;
        for batch_start in (0..num_records).step_by(batch_size) {
            let batch_end = (batch_start + batch_size).min(num_records);
            let mut batch = Vec::with_capacity(batch_size);

            for i in batch_start..batch_end {
                let key = format!("key_{:08}", i);
                let value = format!("value_{}", i);
                batch.push((key.into_bytes(), value.into_bytes()));
            }

            db.batch_put(batch).ok();
        }
        db.flush(lsm_db::compression::CompressionType::LZ4).ok();

        let db = Arc::new(std::sync::RwLock::new(db));
        let operation_count = Arc::new(AtomicUsize::new(0));
        let mut handles = vec![];

        let num_threads = 10;
        let duration_secs = 10; // Reduced for faster testing

        let workload_start = Instant::now();

        for thread_id in 0..num_threads {
            let db_clone = Arc::clone(&db);
            let op_count_clone = Arc::clone(&operation_count);
            let start_time = workload_start;

            let handle = thread::spawn(move || {
                let mut local_ops = 0;
                let mut rng = thread_id as u64;

                loop {
                    if start_time.elapsed().as_secs() >= duration_secs {
                        break;
                    }

                    // Simple LCG pseudo-random number generator
                    rng = rng.wrapping_mul(1664525).wrapping_add(1013904223);
                    let rand = (rng as f64) / (u64::MAX as f64);

                    if rand < read_ratio {
                        // Read operation
                        let key_id = ((rng >> 32) as usize) % 50_000;
                        let key = format!("key_{:08}", key_id);
                        if let Ok(db_guard) = db_clone.read() {
                            let _ = db_guard.get(key.as_bytes());
                        }
                    } else {
                        // Write operation
                        let key_id = ((rng >> 32) as usize) % 50_000;
                        let key = format!("key_{:08}", key_id);
                        let value = format!("updated_{}", rng);
                        if let Ok(mut db_guard) = db_clone.write() {
                            let _ = db_guard.put(key.into_bytes(), value.into_bytes());
                        }
                    }

                    local_ops += 1;
                }

                op_count_clone.fetch_add(local_ops, Ordering::Relaxed);
            });

            handles.push(handle);
        }

        // Wait for all threads to complete
        for handle in handles {
            handle.join().ok();
        }

        let elapsed = workload_start.elapsed().as_secs_f64();
        let total_ops = operation_count.load(Ordering::Relaxed);
        let throughput = total_ops as f64 / elapsed;

        println!("  {}:", pattern_name);
        println!("    Total operations: {}", total_ops);
        println!("    Time: {:.1}s", elapsed);
        println!("    Throughput: {:.0} ops/sec", throughput);
        println!();
    }

    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                            ANALYSIS                                           ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();
    println!("  Notes:");
    println!("  • Read-heavy workloads test cache efficiency and lock contention on reads");
    println!("  • Write-heavy workloads test memtable insertion and flush efficiency");
    println!("  • Balanced workload gives overall performance picture");
    println!();
    println!("  If read throughput is low:");
    println!("    → SSTable reading might be slow (cache misses, inefficient search)");
    println!("    → Need to optimize SSTable format or bloom filter");
    println!();
    println!("  If write throughput drops with concurrent access:");
    println!("    → Lock contention on manifest or memtable");
    println!("    → Need finer-grained locking or lock-free structures");
    println!();
}
