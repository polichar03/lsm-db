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
    let mut put_time = std::time::Duration::ZERO;
    let mut flush_time = std::time::Duration::ZERO;

    // Batch writes in chunks of 100 for better throughput
    let batch_size = 100;
    for batch_start in (0..num_records).step_by(batch_size) {
        let batch_end = (batch_start + batch_size).min(num_records);
        let mut batch = Vec::with_capacity(batch_size);

        for i in batch_start..batch_end {
            let key = format!("key_{:08}", i);
            let value = format!("value_{}", i);
            batch.push((key.into_bytes(), value.into_bytes()));
        }

        let put_start = Instant::now();
        db.batch_put(batch).ok();
        put_time += put_start.elapsed();

        if batch_end % 5000 < batch_size {
            let elapsed = start.elapsed().as_secs_f64();
            let throughput = batch_end as f64 / elapsed;
            println!("  {} records: {:.1}s, {:.0} ops/sec", batch_end, elapsed, throughput);
        }
    }

    // Final flush
    let flush_start = Instant::now();
    db.flush(lsm_db::compression::CompressionType::Snappy).ok();
    flush_time += flush_start.elapsed();

    let total_time = start.elapsed().as_secs_f64();
    let throughput = num_records as f64 / total_time;

    println!("\n╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                              RESULTS                                          ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!("  Total Records:   {}", num_records);
    println!("  Total Time:      {:.2}s", total_time);
    println!("  Throughput:      {:.0} ops/sec", throughput);
    println!();
    println!("  Time Breakdown:");
    println!("    put() calls:   {:.2}s ({:.1}%)", put_time.as_secs_f64(), (put_time.as_secs_f64() / total_time) * 100.0);
    println!("    flush():       {:.2}s ({:.1}%)", flush_time.as_secs_f64(), (flush_time.as_secs_f64() / total_time) * 100.0);
    println!("    other:         {:.2}s ({:.1}%)",
        total_time - put_time.as_secs_f64() - flush_time.as_secs_f64(),
        ((total_time - put_time.as_secs_f64() - flush_time.as_secs_f64()) / total_time) * 100.0
    );
    println!("\n  Key Optimizations Applied:");
    println!("  ✓ RwLock (readers don't block each other)");
    println!("  ✓ WAL batching (sync every 100 writes, not every write)");
    println!("\n");
}
