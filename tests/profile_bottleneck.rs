use lsm_db::Db;
use std::time::Instant;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[test]
fn profile_bottleneck() {
    std::fs::remove_dir_all("sst_profile").ok();
    std::fs::remove_file("wal_profile.log").ok();

    let num_records = 50_000;
    let batch_size = 100;

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                     DETAILED PROFILING ANALYSIS                               ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!("\nLoading {} records in batches of {}...\n", num_records, batch_size);

    let mut db = Db::new("wal_profile.log").unwrap();

    let total_start = Instant::now();
    let mut batch_put_time = std::time::Duration::ZERO;
    let mut flush_time = std::time::Duration::ZERO;
    let mut compaction_time = std::time::Duration::ZERO;

    // Phase 1: Load data with batch writes
    let load_start = Instant::now();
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
        batch_put_time += put_start.elapsed();

        // Every flush that happens internally is counted implicitly in batch_put
    }
    let load_elapsed = load_start.elapsed();

    // Phase 2: Final flush (may trigger compaction)
    let final_flush_start = Instant::now();
    db.flush(lsm_db::compression::CompressionType::Snappy).ok();
    flush_time = final_flush_start.elapsed();

    let total_time = total_start.elapsed();

    // Statistics
    let batch_put_percent = (batch_put_time.as_secs_f64() / total_time.as_secs_f64()) * 100.0;
    let flush_percent = (flush_time.as_secs_f64() / total_time.as_secs_f64()) * 100.0;
    let other_percent = 100.0 - batch_put_percent - flush_percent;

    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                          TIME BREAKDOWN                                       ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();
    println!("  Total Time:              {:.3}s", total_time.as_secs_f64());
    println!();
    println!("  Phase 1 - Load Phase:    {:.3}s ({:.1}%)", load_elapsed.as_secs_f64(), (load_elapsed.as_secs_f64() / total_time.as_secs_f64()) * 100.0);
    println!("    └─ batch_put():        {:.3}s ({:.1}%)", batch_put_time.as_secs_f64(), batch_put_percent);
    println!("    └─ auto-flushes:       (included in batch_put time)");
    println!();
    println!("  Phase 2 - Final Flush:   {:.3}s ({:.1}%)", flush_time.as_secs_f64(), flush_percent);
    println!("    └─ SSTable write:      (likely included)");
    println!("    └─ Compaction:         (likely included if triggered)");
    println!();
    println!("  Other overhead:          {:.3}s ({:.1}%)", total_time.as_secs_f64() - batch_put_time.as_secs_f64() - flush_time.as_secs_f64(), other_percent);
    println!();

    let throughput = num_records as f64 / total_time.as_secs_f64();
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                         OVERALL PERFORMANCE                                   ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();
    println!("  Throughput:              {:.0} ops/sec", throughput);
    println!("  Records per batch:       {}", batch_size);
    println!("  Total records:           {}", num_records);
    println!();
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                     ANALYSIS & RECOMMENDATIONS                                ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();

    if batch_put_percent > 80.0 {
        println!("  ⚠ batch_put() dominates ({:.1}%)", batch_put_percent);
        println!("    → Bottleneck: Lock contention or memtable insert overhead");
        println!("    → Next: Profile lock contention, consider lock-free data structure");
    } else if flush_percent > 30.0 {
        println!("  ⚠ flush() is significant ({:.1}%)", flush_percent);
        println!("    → Bottleneck: SSTable serialization or compaction");
        println!("    → Next: Optimize compaction strategy or SSTable format");
    } else {
        println!("  ✓ Time is well distributed across phases");
        println!("    → Bottleneck may be cache misses or I/O efficiency");
    }
    println!();
}
