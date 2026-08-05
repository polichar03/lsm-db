use lsm_db::Db;
use std::time::Instant;
use std::fs;

#[test]
fn tune_flush_threshold() {
    println!("\n");
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║            TUNING FLUSH THRESHOLD FOR OPTIMAL THROUGHPUT                      ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();

    let num_records = 50_000;
    let batch_size = 100;
    let thresholds = vec![512, 1024, 2048, 4096, 8192];

    // Save original config
    let original_config = fs::read_to_string("lsm_config.toml")
        .expect("Failed to read original config");

    let mut results = Vec::new();

    for threshold in thresholds {
        // Modify config for this threshold
        let config = format!(
            r#"# LSM Database Configuration

[storage]
# Directory where SSTables are stored
sst_dir = "sst"

# Size of each block in SSTable (bytes)
block_size = 4096

[compaction]
# Number of entries in memtable before flushing to SSTable
flush_threshold = {}

# Number of Level 0 files before triggering compaction
level_0_threshold = 4

# Size multiplier between levels (each level is 10x larger)
level_multiplier = 10

# Maximum number of levels in the LSM tree
max_levels = 4
"#,
            threshold
        );

        fs::write("lsm_config.toml", &config).expect("Failed to write config");

        std::fs::remove_dir_all("sst_tune").ok();
        std::fs::remove_file("wal_tune.log").ok();

        let mut db = Db::new("wal_tune.log").unwrap();

        let start = Instant::now();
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
        db.flush(lsm_db::compression::CompressionType::Snappy).ok();

        let elapsed = start.elapsed().as_secs_f64();
        let throughput = num_records as f64 / elapsed;

        results.push((threshold, elapsed, throughput));

        println!("  Threshold {:5}: {:.3}s  →  {:.0} ops/sec", threshold, elapsed, throughput);
    }

    // Restore original config
    fs::write("lsm_config.toml", &original_config).expect("Failed to restore config");

    println!();
    println!("╔════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                              RESULTS                                          ║");
    println!("╚════════════════════════════════════════════════════════════════════════════════╝");
    println!();

    let (best_threshold, best_time, best_throughput) = results
        .iter()
        .max_by(|a, b| b.2.partial_cmp(&a.2).unwrap())
        .unwrap();

    for (threshold, time, throughput) in &results {
        let marker = if threshold == best_threshold { "★" } else { " " };
        println!(
            "  {} Threshold {:5}: {:.3}s  →  {:.0} ops/sec",
            marker, threshold, time, throughput
        );
    }

    println!();
    println!("  Best: {} entries ({:.0} ops/sec)", best_threshold, best_throughput);
    println!();
}
