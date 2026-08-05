use lsm_db::Db;
use std::time::Instant;

#[test]
fn compare_with_rocksdb() {
    std::fs::remove_dir_all("sst_compare").ok();
    std::fs::remove_file("wal_compare.log").ok();
    std::fs::remove_dir_all("rocksdb_bench").ok();

    let num_records = 50_000;

    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                    LSM vs RocksDB COMPARISON (50k records)                     ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");

    // Test our LSM implementation
    println!("\n[1/2] Testing LSM-DB (custom implementation)...");
    let mut lsm_db = Db::new("wal_compare.log").unwrap();

    let lsm_start = Instant::now();
    let batch_size = 100;
    for batch_start in (0..num_records).step_by(batch_size) {
        let batch_end = (batch_start + batch_size).min(num_records);
        let mut batch = Vec::with_capacity(batch_size);

        for i in batch_start..batch_end {
            let key = format!("key_{:08}", i);
            let value = format!("value_{}", i);
            batch.push((key.into_bytes(), value.into_bytes()));
        }

        lsm_db.batch_put(batch).ok();
    }
    lsm_db.flush(lsm_db::compression::CompressionType::Snappy).ok();
    let lsm_time = lsm_start.elapsed().as_secs_f64();
    let lsm_throughput = num_records as f64 / lsm_time;

    // Test RocksDB
    println!("[2/2] Testing RocksDB...");
    let mut rocks_opts = rocksdb::Options::default();
    rocks_opts.create_if_missing(true);
    let rocks_db = rocksdb::DB::open(&rocks_opts, "rocksdb_bench").unwrap();

    let rocks_start = Instant::now();
    let batch_size = 100;
    for batch_start in (0..num_records).step_by(batch_size) {
        let batch_end = (batch_start + batch_size).min(num_records);
        let mut batch = rocksdb::WriteBatch::default();

        for i in batch_start..batch_end {
            let key = format!("key_{:08}", i);
            let value = format!("value_{}", i);
            batch.put(key.as_bytes(), value.as_bytes());
        }

        rocks_db.write(batch).ok();
    }
    let rocks_time = rocks_start.elapsed().as_secs_f64();
    let rocks_throughput = num_records as f64 / rocks_time;

    // Print results
    println!("\n╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                              RESULTS                                          ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();
    println!("  LSM-DB (custom):");
    println!("    Time:       {:.2}s", lsm_time);
    println!("    Throughput: {:.0} ops/sec", lsm_throughput);
    println!();
    println!("  RocksDB:");
    println!("    Time:       {:.2}s", rocks_time);
    println!("    Throughput: {:.0} ops/sec", rocks_throughput);
    println!();

    let ratio = rocks_throughput / lsm_throughput;
    if ratio > 1.0 {
        println!("  RocksDB is {:.1}x faster", ratio);
    } else {
        println!("  LSM-DB is {:.1}x faster", 1.0 / ratio);
    }
    println!();
}
