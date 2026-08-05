use lsm_db::Db;
use std::time::Instant;

#[test]
fn load_throughput_benchmark() {
    std::fs::remove_dir_all("sst_perf").ok();
    std::fs::remove_file("wal_perf.log").ok();

    let mut db = Db::new("wal_perf.log").unwrap();
    let num_records = 50_000;  // Load 50k records quickly

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║               WRITE THROUGHPUT MICROBENCHMARK (Load Phase)                    ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!("\nLoading {} records...", num_records);

    let start = Instant::now();
    for i in 0..num_records {
        let key = format!("key_{:08}", i);
        let value = format!("value_{}", i);
        db.put(key.into_bytes(), value.into_bytes()).ok();

        if (i + 1) % 5000 == 0 {
            let elapsed = start.elapsed().as_secs_f64();
            let throughput = (i + 1) as f64 / elapsed;
            println!("  {} records: {:.1}s, {:.0} ops/sec", i + 1, elapsed, throughput);
        }
    }

    // Final flush
    db.flush(lsm_db::compression::CompressionType::Snappy).ok();

    let total_time = start.elapsed().as_secs_f64();
    let throughput = num_records as f64 / total_time;

    println!("\n╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                              RESULTS                                          ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!("  Total Records:   {}", num_records);
    println!("  Total Time:      {:.2}s", total_time);
    println!("  Throughput:      {:.0} ops/sec", throughput);
    println!("\n  Key Optimizations Applied:");
    println!("  ✓ RwLock (readers don't block each other)");
    println!("  ✓ WAL batching (sync every 100 writes, not every write)");
    println!("\n");
}
