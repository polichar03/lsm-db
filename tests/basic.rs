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