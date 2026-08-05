use lsm_db::Db;
use std::time::Instant;

#[test]
fn granular_profile() {
    std::fs::remove_dir_all("sst_granular").ok();
    std::fs::remove_file("wal_granular.log").ok();

    let num_records = 50_000;
    let batch_size = 100;

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║              GRANULAR PROFILING: Insert vs Flush Time                         ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!("\nMeasuring insert time vs flush time for each batch...\n");

    let mut db = Db::new("wal_granular.log").unwrap();

    let total_start = Instant::now();
    let mut total_insert_time = std::time::Duration::ZERO;
    let mut total_flush_time = std::time::Duration::ZERO;
    let mut max_insert_time = std::time::Duration::ZERO;
    let mut max_flush_time = std::time::Duration::ZERO;
    let mut flush_count = 0;

    for batch_start in (0..num_records).step_by(batch_size) {
        let batch_end = (batch_start + batch_size).min(num_records);
        let mut batch = Vec::with_capacity(batch_size);

        for i in batch_start..batch_end {
            let key = format!("key_{:08}", i);
            let value = format!("value_{}", i);
            batch.push((key.into_bytes(), value.into_bytes()));
        }

        let (insert_time, flush_time) = db.batch_put_with_timing(batch).unwrap();
        total_insert_time += insert_time;
        total_flush_time += flush_time;

        if insert_time > max_insert_time {
            max_insert_time = insert_time;
        }
        if flush_time > max_flush_time {
            max_flush_time = flush_time;
            flush_count += 1;
        }
    }

    // Final flush
    let final_flush_start = Instant::now();
    db.flush(lsm_db::compression::CompressionType::Snappy).ok();
    let final_flush_time = final_flush_start.elapsed();
    total_flush_time += final_flush_time;

    let total_time = total_start.elapsed();

    // Calculate statistics
    let num_batches = (num_records + batch_size - 1) / batch_size;
    let avg_insert_time = total_insert_time.as_secs_f64() / num_batches as f64;
    let avg_flush_time = total_flush_time.as_secs_f64() / num_batches as f64;

    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                          DETAILED BREAKDOWN                                   ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();
    println!("  Total Records:           {}", num_records);
    println!("  Batch Size:              {}", batch_size);
    println!("  Number of Batches:       {}", num_batches);
    println!();
    println!("  Insert Operations:");
    println!("    Total Time:            {:.3}s", total_insert_time.as_secs_f64());
    println!("    Average per batch:     {:.6}s ({:.1} µs)", avg_insert_time, avg_insert_time * 1_000_000.0);
    println!("    Max single batch:      {:.6}s ({:.1} µs)", max_insert_time.as_secs_f64(), max_insert_time.as_secs_f64() * 1_000_000.0);
    println!("    Throughput:            {:.0} ops/sec", num_records as f64 / total_insert_time.as_secs_f64());
    println!();
    println!("  Flush Operations:");
    println!("    Total Time:            {:.3}s", total_flush_time.as_secs_f64());
    println!("    Average per batch:     {:.6}s ({:.1} µs)", avg_flush_time, avg_flush_time * 1_000_000.0);
    println!("    Max single flush:      {:.6}s ({:.1} µs)", max_flush_time.as_secs_f64(), max_flush_time.as_secs_f64() * 1_000_000.0);
    println!("    Final flush time:      {:.3}s", final_flush_time.as_secs_f64());
    println!("    Flushes triggered:     {} (auto-flush on threshold)", flush_count);
    println!();
    println!("  Overall:");
    println!("    Total Time:            {:.3}s", total_time.as_secs_f64());
    println!("    Insert % of total:     {:.1}%", (total_insert_time.as_secs_f64() / total_time.as_secs_f64()) * 100.0);
    println!("    Flush % of total:      {:.1}%", (total_flush_time.as_secs_f64() / total_time.as_secs_f64()) * 100.0);
    println!("    Throughput:            {:.0} ops/sec", num_records as f64 / total_time.as_secs_f64());
    println!();

    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                        ANALYSIS                                               ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();

    let insert_percent = (total_insert_time.as_secs_f64() / total_time.as_secs_f64()) * 100.0;
    let flush_percent = (total_flush_time.as_secs_f64() / total_time.as_secs_f64()) * 100.0;

    if insert_percent > 90.0 {
        println!("  🔴 Insert is dominant bottleneck ({:.1}%)", insert_percent);
        println!("     Likely causes:");
        println!("     • BTreeMap operations are O(log n), becomes slower as memtable grows");
        println!("     • Lock contention (even brief) adds up with 500 batches");
        println!("     • Memory allocation for Vec keys/values");
        println!();
        println!("     Possible optimizations:");
        println!("     • Increase batch size (currently 100, try 1000)");
        println!("     • Use lock-free data structure (crossbeam SkipMap)");
        println!("     • Profile CPU cache misses");
    } else if flush_percent > 30.0 {
        println!("  🟡 Flush operations are significant ({:.1}%)", flush_percent);
        println!("     Likely causes:");
        println!("     • SSTable serialization/compression");
        println!("     • Compaction triggered by flushes");
        println!("     • Disk I/O");
        println!();
        println!("     Possible optimizations:");
        println!("     • Optimize compression level");
        println!("     • Tune compaction strategy");
        println!("     • Use async I/O");
    } else {
        println!("  ✓ Time is well balanced");
        println!("     Bottleneck may be cache efficiency or memory layout");
    }
    println!();
}
