use lsm_db::{Db, compression::CompressionType};
use lsm_db::memtable::btree::BTreeMemTable;

#[test]
fn put_get_delete_works() {
    std::fs::remove_dir_all("sst").ok();
    std::fs::remove_file("wal_test1.log").ok();
    let mut db = Db::new("wal_test1.log").unwrap();

    db.put(b"apple".to_vec(), b"10".to_vec()).unwrap();
    assert_eq!(db.get(b"apple"), Some(b"10".to_vec()));

    db.delete(b"apple".to_vec()).unwrap();
    assert_eq!(db.get(b"apple"), None);
}

#[test]
fn all_tombstone_merge() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Write and delete entries to create tombstones
    for i in 0..100 {
        let key = format!("key_{:03}", i);
        db.put(key.into_bytes(), b"value".to_vec()).unwrap();
    }

    // Flush to create L0 file with data
    db.flush(CompressionType::None).unwrap();
    assert_eq!(db.level_file_count(0), 1);

    // Delete all entries (create tombstones)
    for i in 0..100 {
        let key = format!("key_{:03}", i);
        db.delete(key.into_bytes()).unwrap();
    }

    // Flush to create second L0 file with tombstones
    db.flush(CompressionType::None).unwrap();
    assert_eq!(db.level_file_count(0), 2);

    // Now manually trigger compaction - should merge L0 files
    // After merge, all entries are tombstones, so no output file
    db.compact(CompressionType::None).unwrap();

    // After compaction with all-tombstone result:
    // - L0 should be empty (files removed)
    // - L1 should also be empty (no output file created)
    let level_0 = db.level_file_count(0);
    let level_1 = db.level_file_count(1);

    println!("After all-tombstone compaction: L0={}, L1={}", level_0, level_1);
    assert_eq!(level_0, 0, "L0 should be empty after compaction");
    assert_eq!(level_1, 0, "L1 should be empty (no output from tombstone-only merge)");

    // Verify all keys are gone
    for i in 0..100 {
        let key = format!("key_{:03}", i);
        assert_eq!(db.get(key.as_bytes()), None, "Key should be deleted");
    }
}

#[test]
fn partial_tombstone_merge() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Flush 1: keys 0-49
    for i in 0..50 {
        let key = format!("key_{:03}", i);
        db.put(key.into_bytes(), b"value".to_vec()).unwrap();
    }
    db.flush(CompressionType::None).unwrap();

    // Flush 2: delete 0-24, keep 25-49
    for i in 0..25 {
        let key = format!("key_{:03}", i);
        db.delete(key.into_bytes()).unwrap();
    }
    db.flush(CompressionType::None).unwrap();

    assert_eq!(db.level_file_count(0), 2);

    // Compact: some entries are tombstones, some are values
    db.compact(CompressionType::None).unwrap();

    // Should have created L1 file with remaining entries
    assert_eq!(db.level_file_count(0), 0);
    assert!(db.level_file_count(1) >= 1, "L1 should have output file");

    // Verify: 0-24 deleted, 25-49 still there
    for i in 0..25 {
        let key = format!("key_{:03}", i);
        assert_eq!(db.get(key.as_bytes()), None, "Key {} should be deleted", i);
    }
    for i in 25..50 {
        let key = format!("key_{:03}", i);
        assert_eq!(db.get(key.as_bytes()), Some(b"value".to_vec()), "Key {} should exist", i);
    }
}

#[test]
fn reads_during_compaction() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Write initial data
    for i in 0..1000 {
        let key = format!("key_{:04}", i);
        let val = format!("value_{}", i);
        db.put(key.into_bytes(), val.into_bytes()).unwrap();
    }

    // At this point, compaction may have triggered (auto-flush + auto-compact)
    // But let's do more to ensure we're mid-compaction scenario

    // Read while system is compacting
    // (In our single-threaded system, reads can happen between compaction ops)
    for i in [0, 100, 500, 999].iter() {
        let key = format!("key_{:04}", i);
        let expected = format!("value_{}", i);
        assert_eq!(
            db.get(key.as_bytes()),
            Some(expected.into_bytes()),
            "Read {} should work during/after compaction",
            i
        );
    }

    // Verify final state
    let level_0 = db.level_file_count(0);
    let level_1 = db.level_file_count(1);
    println!("Final: L0={}, L1={}", level_0, level_1);

    // Should have compacted at least L0→L1
    assert!(level_0 < 4 || level_1 > 0, "Should have compacted");

    // All keys should still be readable
    for i in [0, 250, 500, 750, 999].iter() {
        let key = format!("key_{:04}", i);
        assert!(db.get(key.as_bytes()).is_some(), "Key {} should be readable", i);
    }
}

#[test]
fn benchmark_write_performance() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    println!("\n=== Benchmark: 10,000 Entries ===");
    let start = std::time::Instant::now();

    for i in 0..10000 {
        let key = format!("key_{:05}", i);
        let val = format!("value_{}", i);
        db.put(key.into_bytes(), val.into_bytes()).unwrap();
    }

    let elapsed = start.elapsed();
    println!("Write time: {} ms", elapsed.as_millis());
    println!("Throughput: {:.0} ops/sec", 10000.0 / elapsed.as_secs_f64());

    db.print_stats();

    println!("\n=== Benchmark: Random Reads ===");
    let start = std::time::Instant::now();
    let mut found = 0;

    for i in (0..10000).step_by(10) {
        let key = format!("key_{:05}", i);
        if db.get(key.as_bytes()).is_some() {
            found += 1;
        }
    }

    let elapsed = start.elapsed();
    println!("Read 1000 keys in {} ms", elapsed.as_millis());
    println!("Found: {} keys", found);
    println!("Throughput: {:.0} ops/sec", 1000.0 / elapsed.as_secs_f64());

    println!("\n=== Benchmark: Negative Lookups (bloom filters) ===");
    let start = std::time::Instant::now();
    let mut not_found = 0;

    for i in 10000..11000 {
        let key = format!("key_{:05}", i);
        if db.get(key.as_bytes()).is_none() {
            not_found += 1;
        }
    }

    let elapsed = start.elapsed();
    println!("Checked 1000 non-existent keys in {} ms", elapsed.as_millis());
    println!("Throughput: {:.0} ops/sec", 1000.0 / elapsed.as_secs_f64());

    std::fs::remove_dir_all("sst").ok();
}

#[test]
fn sorted_iteration_works() {
    std::fs::remove_dir_all("sst").ok();
    std::fs::remove_file("wal_test2.log").ok();
    let mut db = Db::new("wal_test2.log").unwrap();

    db.put(b"banana".to_vec(), b"2".to_vec()).unwrap();
    db.put(b"apple".to_vec(), b"1".to_vec()).unwrap();
    db.put(b"orange".to_vec(), b"3".to_vec()).unwrap();

    let keys: Vec<Vec<u8>> = db
        .dump_memtable_sorted()
        .into_iter()
        .map(|(k, _)| k)
        .collect();

    assert_eq!(keys, vec![b"apple".to_vec(), b"banana".to_vec(), b"orange".to_vec()]);
}

#[test]
fn flush_and_search_works() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Put some data in memtable
    db.put(b"key1".to_vec(), b"value1".to_vec()).unwrap();
    db.put(b"key2".to_vec(), b"value2".to_vec()).unwrap();
    db.put(b"key3".to_vec(), b"value3".to_vec()).unwrap();

    // Verify it's in memtable
    assert_eq!(db.get(b"key1"), Some(b"value1".to_vec()));
    assert_eq!(db.memtable_len(), 3);

    // Flush to SSTable
    db.flush(CompressionType::Snappy).unwrap();

    // Verify memtable is cleared
    assert_eq!(db.memtable_len(), 0);

    // Verify we can still find the data (from SSTable)
    assert_eq!(db.get(b"key1"), Some(b"value1".to_vec()));
    assert_eq!(db.get(b"key2"), Some(b"value2".to_vec()));
    assert_eq!(db.get(b"key3"), Some(b"value3".to_vec()));

    // Add new data to memtable
    db.put(b"key4".to_vec(), b"value4".to_vec()).unwrap();

    // Verify both memtable and SSTable searches work
    assert_eq!(db.get(b"key1"), Some(b"value1".to_vec())); // from SSTable
    assert_eq!(db.get(b"key4"), Some(b"value4".to_vec())); // from memtable

    std::fs::remove_dir_all("sst").ok();
}

#[test]
fn compaction_works() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Create 4 Level 0 files by flushing
    // The 4th flush will trigger auto-compaction
    for batch in 0..4 {
        db.clear_memtable();
        for i in 0..3 {
            let key = format!("key_{:02}_{}", batch, i);
            let val = format!("val_{}", i);
            db.put(key.into_bytes(), val.into_bytes()).unwrap();
        }
        db.flush(CompressionType::None).unwrap();
    }

    // After 4 flushes, the 4th flush triggers auto-compaction
    // So Level 0 should be empty and Level 1 should have files
    let level_0_files = db.level_file_count(0);
    let level_1_files = db.level_file_count(1);

    assert!(level_0_files < 4, "Level 0 should have < 4 files after auto-compaction, got {}", level_0_files);
    assert!(level_1_files >= 1, "Level 1 should have files after auto-compaction, got {}", level_1_files);

    // Verify all data is still readable
    assert_eq!(db.get(b"key_00_0"), Some(b"val_0".to_vec()));
    assert_eq!(db.get(b"key_01_1"), Some(b"val_1".to_vec()));
    assert_eq!(db.get(b"key_03_2"), Some(b"val_2".to_vec()));
}

#[test]
fn auto_flush_works() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Write many entries to trigger auto-flush
    // (threshold is 1024 entries)
    for i in 0..2000 {
        let key = format!("key_{:04}", i);
        let val = format!("value_{}", i);
        db.put(key.into_bytes(), val.into_bytes()).unwrap();
    }

    // After auto-flush, memtable should be smaller than threshold
    assert!(db.memtable_len() < 1024);

    // Level 0 should have at least 1 file from auto-flushing
    let level_0_files = db.level_file_count(0);
    assert!(level_0_files >= 1, "Expected at least 1 Level 0 file from auto-flush, got {}", level_0_files);

    // Verify we can still read the data
    assert_eq!(db.get(b"key_0000"), Some(b"value_0".to_vec()));
    assert_eq!(db.get(b"key_0500"), Some(b"value_500".to_vec()));
    assert_eq!(db.get(b"key_1999"), Some(b"value_1999".to_vec()));
}

#[test]
fn auto_compaction_works() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Write enough data to trigger:
    // - Multiple auto-flushes (threshold: 1024)
    // - Auto-compaction when Level 0 reaches 4 files
    // Need: 4 * 1024 = 4096 entries to fill 4 Level 0 files
    for i in 0..5000 {
        let key = format!("key_{:05}", i);
        let val = format!("value_{}", i);
        db.put(key.into_bytes(), val.into_bytes()).unwrap();
    }

    // After auto-compaction:
    // - Level 0 should have fewer files (< 4)
    // - Level 1 should have at least 1 file (from compaction)
    let level_0_files = db.level_file_count(0);
    let level_1_files = db.level_file_count(1);

    println!("Level 0 files: {}, Level 1 files: {}", level_0_files, level_1_files);

    assert!(level_0_files < 4, "Level 0 should have < 4 files after compaction, got {}", level_0_files);
    assert!(level_1_files >= 1, "Level 1 should have at least 1 file from compaction, got {}", level_1_files);

    // Verify we can still read all data correctly
    assert_eq!(db.get(b"key_00000"), Some(b"value_0".to_vec()));
    assert_eq!(db.get(b"key_02500"), Some(b"value_2500".to_vec()));
    assert_eq!(db.get(b"key_04999"), Some(b"value_4999".to_vec()));

    // Verify intermediate keys work too
    for i in [100, 500, 1000, 2000, 3000, 4000, 4500].iter() {
        let key = format!("key_{:05}", i);
        let val = format!("value_{}", i);
        assert_eq!(db.get(key.as_bytes()), Some(val.into_bytes()),
                   "Failed to find key_{:05}", i);
    }
}

#[test]
fn cascading_compaction_l0_to_l1() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Trigger multiple L0→L1 compactions by writing many entries
    // After 4 flushes, first L0→L1 compaction: 4 L0 files → 1 L1 file
    // This verifies that after compaction, L0 is cleared and can accept more files

    // Write 40,960 entries (40 batches of 1024)
    // This should trigger ~10 L0→L1 compactions
    for i in 0..40960 {
        let key = format!("key_{:05}", i);
        let val = format!("value_{}", i);
        db.put(key.into_bytes(), val.into_bytes()).unwrap();
    }

    let level_0 = db.level_file_count(0);
    let level_1 = db.level_file_count(1);
    let level_2 = db.level_file_count(2);

    println!("After 40k entries: L0={}, L1={}, L2={}", level_0, level_1, level_2);

    // L0 should be under threshold (< 4)
    assert!(level_0 < 4, "L0 should be < 4 after compaction cascade, got {}", level_0);

    // L1 should have accumulated files from multiple L0→L1 compactions
    assert!(level_1 >= 1, "L1 should have at least 1 file, got {}", level_1);

    // L2 may or may not have files depending on L1 filling up
    // (with 40k entries, L1 threshold of 40 should not be reached yet)
    assert!(level_2 == 0, "L2 should be empty with 40k entries, got {}", level_2);

    // Verify data integrity across levels
    assert_eq!(db.get(b"key_00000"), Some(b"value_0".to_vec()));
    assert_eq!(db.get(b"key_20480"), Some(b"value_20480".to_vec()));
    assert_eq!(db.get(b"key_40959"), Some(b"value_40959".to_vec()));
}

#[test]
fn crash_recovery_orphaned_files() {
    std::fs::remove_dir_all("sst").ok();

    // Create an orphaned SSTable file (not in manifest)
    std::fs::create_dir_all("sst").ok();
    let orphaned_path = std::path::Path::new("sst/999999.sst");
    std::fs::write(orphaned_path, b"fake sst data").ok();

    // Create a minimal manifest without the orphaned file
    let manifest_content = r#"{"levels": [{"level": 0, "files": []}]}"#;
    std::fs::write("sst/MANIFEST.json", manifest_content).ok();

    // Verify orphaned file exists
    assert!(orphaned_path.exists(), "Orphaned file should exist before recovery");

    // Open DB - should trigger crash recovery
    let db = Db::with_memtable(BTreeMemTable::new());

    // After opening, orphaned file should be cleaned up
    assert!(!orphaned_path.exists(), "Orphaned file should be removed by crash recovery");

    // DB should still work
    assert_eq!(db.level_file_count(0), 0);

    std::fs::remove_dir_all("sst").ok();
}

#[test]
fn crash_recovery_incomplete_manifest() {
    std::fs::remove_dir_all("sst").ok();

    // Create a valid manifest and a .tmp manifest (incomplete write)
    std::fs::create_dir_all("sst").ok();
    let manifest_content = r#"{"levels": [{"level": 0, "files": []}]}"#;
    std::fs::write("sst/MANIFEST.json", manifest_content).ok();
    std::fs::write("sst/MANIFEST.json.tmp", "incomplete").ok();

    // Verify temp file exists
    assert!(std::path::Path::new("sst/MANIFEST.json.tmp").exists());

    // Open DB - should clean up .tmp file
    let db = Db::with_memtable(BTreeMemTable::new());

    // Temp file should be removed
    assert!(!std::path::Path::new("sst/MANIFEST.json.tmp").exists());

    // Original manifest should still be valid
    assert_eq!(db.level_file_count(0), 0);

    std::fs::remove_dir_all("sst").ok();
}

#[test]
fn cascading_compaction_l0_to_l1_to_l2() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Write enough data to trigger L0→L1→L2 cascading
    // L0 threshold: 4 files
    // L1 threshold: 40 files
    // Need 40 L0→L1 compactions to fill L1, which means 40*4 = 160 L0 files
    // Which means 160*1024 = 163,840 entries

    println!("Writing 163,840 entries to trigger L0→L1→L2 cascading...");
    for i in 0..163840 {
        let key = format!("key_{:06}", i);
        let val = format!("value_{}", i);
        db.put(key.into_bytes(), val.into_bytes()).unwrap();

        // Progress indicator every 20k entries
        if (i + 1) % 20480 == 0 {
            println!("  Wrote {} entries...", i + 1);
        }
    }

    let level_0 = db.level_file_count(0);
    let level_1 = db.level_file_count(1);
    let level_2 = db.level_file_count(2);

    println!("Final state: L0={}, L1={}, L2={}", level_0, level_1, level_2);

    // After cascading compaction
    assert!(level_0 < 4, "L0 should be < 4, got {}", level_0);
    assert!(level_1 < 40, "L1 should be < 40 after cascading to L2, got {}", level_1);
    assert!(level_2 >= 1, "L2 should have at least 1 file from cascading, got {}", level_2);

    // Verify data integrity across all levels
    assert_eq!(db.get(b"key_000000"), Some(b"value_0".to_vec()));
    assert_eq!(db.get(b"key_081920"), Some(b"value_81920".to_vec()));
    assert_eq!(db.get(b"key_163839"), Some(b"value_163839".to_vec()));

    // Spot check multiple keys from different ranges
    for i in [100, 1000, 10000, 50000, 100000, 160000].iter() {
        let key = format!("key_{:06}", i);
        let val = format!("value_{}", i);
        assert_eq!(db.get(key.as_bytes()), Some(val.into_bytes()),
                   "Failed to find key_{:06}", i);
    }
}

#[test]
fn test_range_iterator() {
    std::fs::remove_dir_all("sst").ok();
    let mut db: Db<BTreeMemTable> = Db::with_memtable(BTreeMemTable::new());

    // Write data to create multiple levels
    for i in 0..5000 {
        let key = format!("key_{:04}", i);
        let val = format!("value_{}", i);
        db.put(key.into_bytes(), val.into_bytes()).unwrap();
    }

    println!("Data written. Levels: L0={}, L1={}, L2={}",
             db.level_file_count(0), db.level_file_count(1), db.level_file_count(2));

    // Test 1: Query a range that spans memtable and multiple levels
    let min_key = b"key_0100".to_vec();
    let max_key = b"key_0200".to_vec();

    let mut range_iter = db.get_range(&min_key, &max_key).unwrap();
    let mut count = 0;
    let mut results = Vec::new();

    while let Some((key, value)) = range_iter.next() {
        count += 1;
        results.push((key.clone(), value.clone()));
        // Verify key is in range
        assert!(key >= min_key && key <= max_key, "Key out of range: {:?}", String::from_utf8_lossy(&key));
    }

    println!("Range query [key_0100, key_0200] returned {} entries", count);
    assert!(count >= 100, "Should find at least 100 keys in range, got {}", count);

    // Verify no duplicates (deduplication works)
    let unique_keys: std::collections::HashSet<_> = results.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(unique_keys.len(), count, "Found {} results but {} unique keys", count, unique_keys.len());

    // Test 2: Query different range
    let min_key2 = b"key_1000".to_vec();
    let max_key2 = b"key_1100".to_vec();

    let mut range_iter2 = db.get_range(&min_key2, &max_key2).unwrap();
    let mut count2 = 0;

    while let Some((key, value)) = range_iter2.next() {
        count2 += 1;
        // Verify correct range
        assert!(key >= min_key2 && key <= max_key2, "Key out of range: {:?}", String::from_utf8_lossy(&key));
        // Verify value is correct
        let expected_idx = key[4..].iter()
            .fold(0usize, |acc, &b| acc * 10 + (b - b'0') as usize);
        let expected_val = format!("value_{}", expected_idx);
        assert_eq!(value, expected_val.into_bytes(), "Value mismatch for key {:?}", String::from_utf8_lossy(&key));
    }

    println!("Range query [key_1000, key_1100] returned {} entries", count2);
    assert!(count2 >= 100, "Should find at least 100 keys in second range, got {}", count2);

    // Test 3: Full range query
    let mut range_iter3 = db.get_range(b"key_0000", b"key_9999").unwrap();
    let mut count3 = 0;

    while let Some(_) = range_iter3.next() {
        count3 += 1;
    }

    println!("Full range query returned {} entries", count3);
    assert!(count3 >= 5000, "Should find at least 5000 keys in full range, got {}", count3);

    std::fs::remove_dir_all("sst").ok();
}