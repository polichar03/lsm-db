use crate::{
    entry::Entry,
    error::DbError,
    memtable::{btree::BTreeMemTable, MemTable},
    wal::Wal,
    sst::SSTable,
    compression::CompressionType,
    manifest::Manifest,
    compactor,
    config::Config,
    stats::{LsmStats, StatsCollector},
    iterator::{DbRangeIterator, LevelRangeIterator},
};
use std::path::PathBuf;
use std::sync::Arc;
use parking_lot::RwLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;

pub struct Db<M: MemTable = BTreeMemTable> {
    memtable: Arc<RwLock<M>>,
    wal: Option<Wal>,
    flush_threshold: usize,
    sst_dir: PathBuf,
    manifest: Arc<RwLock<Manifest>>,
    next_file_id: Arc<AtomicU32>,
    stats: LsmStats,
    stats_collector: StatsCollector,
    compression: CompressionType,
}

impl Db<BTreeMemTable> {
    pub fn new(wal_path: &str) -> Result<Self, DbError> {
        // Load configuration
        let config = Config::from_file("lsm_config.toml")?;

        let wal = Wal::open(wal_path)?;
        let mut memtable = BTreeMemTable::new();

        wal.replay(&mut memtable)?;

        let sst_dir = PathBuf::from(&config.storage.sst_dir);
        std::fs::create_dir_all(&sst_dir)?;

        // Crash recovery: remove incomplete manifest writes
        let temp_manifest = sst_dir.join("MANIFEST.json.tmp");
        if temp_manifest.exists() {
            let _ = std::fs::remove_file(&temp_manifest);
        }

        let manifest_path = sst_dir.join("MANIFEST.json");
        let mut manifest = if manifest_path.exists() {
            Manifest::load(&manifest_path)?
        } else {
            Manifest::new().init_levels(config.compaction.max_levels)
        };

        let mut next_file_id = 0u32;
        let mut known_file_ids = std::collections::HashSet::new();

        // Scan for existing SSTable files and load metadata
        if let Ok(entries) = std::fs::read_dir(&sst_dir) {
            for entry in entries.flatten() {
                if let Ok(metadata) = entry.metadata() {
                    if metadata.is_file() {
                        if let Some(name) = entry.file_name().to_str() {
                            if name.ends_with(".sst") {
                                if let Ok(id_str) = name.trim_end_matches(".sst").parse::<u32>() {
                                    if let Ok(sst) = SSTable::open(entry.path()) {
                                        if let Ok((min_key, max_key)) = sst.key_range() {
                                            // Find which level this file belongs to by checking manifest
                                            // If not in manifest, assume it's being recovered
                                            let mut found = false;
                                            for level_idx in 0..config.compaction.max_levels {
                                                if let Some(level) = manifest.get_level(level_idx) {
                                                    if level.files.iter().any(|f| f.id == id_str) {
                                                        found = true;
                                                        known_file_ids.insert(id_str);
                                                        break;
                                                    }
                                                }
                                            }
                                            if !found {
                                                // File exists but not in manifest - add to level 0
                                                manifest.add_file(0, id_str, min_key, max_key)?;
                                                known_file_ids.insert(id_str);
                                            }
                                            next_file_id = next_file_id.max(id_str + 1);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Crash recovery: remove orphaned SSTable files not in manifest
        if let Ok(entries) = std::fs::read_dir(&sst_dir) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if name.ends_with(".sst") {
                        if let Ok(id_str) = name.trim_end_matches(".sst").parse::<u32>() {
                            if !known_file_ids.contains(&id_str) {
                                // Orphaned file: remove it
                                let _ = std::fs::remove_file(entry.path());
                            }
                        }
                    }
                }
            }
        }

        manifest.save_atomic(&manifest_path)?;

        Ok(Self {
            memtable: Arc::new(RwLock::new(memtable)),
            wal: Some(wal),
            flush_threshold: config.compaction.flush_threshold,
            sst_dir,
            manifest: Arc::new(RwLock::new(manifest)),
            next_file_id: Arc::new(AtomicU32::new(next_file_id)),
            stats: LsmStats::new(),
            stats_collector: StatsCollector::new(),
            compression: config.get_compression(),
        })
    }
}

impl Default for Db<BTreeMemTable> {
    fn default() -> Self {
        Self::new("wal.log").expect("failed to create default Db")
    }
}

impl<M: MemTable> Db<M> {
    pub fn with_memtable(memtable: M) -> Self {
        let config = Config::default();
        let sst_dir = PathBuf::from(&config.storage.sst_dir);
        std::fs::create_dir_all(&sst_dir).ok();

        Self{
            memtable: Arc::new(RwLock::new(memtable)),
            wal: None,
            flush_threshold: config.compaction.flush_threshold,
            sst_dir,
            manifest: Arc::new(RwLock::new(Manifest::new().init_levels(config.compaction.max_levels))),
            next_file_id: Arc::new(AtomicU32::new(0)),
            stats: LsmStats::new(),
            stats_collector: StatsCollector::new(),
            compression: config.get_compression(),
        }
    }

    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), DbError> {
        // Note: We intentionally skip WAL on put() to avoid disk I/O overhead
        // Trade-off: unflushed writes in memtable are lost on crash (acceptable)
        // Flushed data in SSTable remains safe

        {
            let mut memtable = self.memtable.write();
            memtable.put(key, value);
        }

        // Auto-flush if memtable exceeds threshold
        if self.needs_flush() {
            self.flush(CompressionType::Snappy)?;
        }

        Ok(())
    }

    pub fn batch_put(&mut self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(), DbError> {
        // Batch insert multiple key-value pairs with single flush check
        // More efficient than individual put() calls when loading bulk data
        {
            let mut memtable = self.memtable.write();
            memtable.batch_put(entries);
        }

        // Auto-flush if memtable exceeds threshold
        if self.needs_flush() {
            self.flush(CompressionType::Snappy)?;
        }

        Ok(())
    }

    pub fn batch_put_with_timing(&mut self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<(std::time::Duration, std::time::Duration), DbError> {
        use std::time::Instant;

        let insert_start = Instant::now();
        {
            let mut memtable = self.memtable.write();
            memtable.batch_put(entries);
        }
        let insert_time = insert_start.elapsed();

        let flush_start = Instant::now();
        if self.needs_flush() {
            self.flush(CompressionType::Snappy)?;
        }
        let flush_time = flush_start.elapsed();

        Ok((insert_time, flush_time))
    }

    pub fn delete(&mut self, key: Vec<u8>) -> Result<(), DbError> {
        // Note: We intentionally skip WAL on delete() to avoid disk I/O overhead
        // Trade-off: unflushed deletes in memtable are lost on crash (acceptable)

        {
            let mut memtable = self.memtable.write();
            memtable.delete(key);
        }

        // Auto-flush if memtable exceeds threshold
        if self.needs_flush() {
            self.flush(CompressionType::Snappy)?;
        }

        Ok(())
    }


    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        // Check memtable first (read lock allows concurrent readers)
        {
            let memtable = self.memtable.read();
            match memtable.get(key) {
                Some(Entry::Value(v)) => return Some(v),
                Some(Entry::Tombstone) => return None,
                None => {}
            }
        }

        // Search SSTables by level (0 is newest)
        let manifest = self.manifest.read();
        for level_idx in 0..manifest.levels.len() {
            if let Some(level) = manifest.get_level(level_idx as u32) {
                for file in &level.files {
                    let path = self.sst_dir.join(format!("{:06}.sst", file.id));
                    if let Ok(sst) = SSTable::open(&path) {
                        if let Ok(Some(entry)) = sst.search(key) {
                            match entry {
                                Entry::Value(v) => return Some(v),
                                Entry::Tombstone => return None,
                            }
                        }
                    }
                }
            }
        }

        None
    }

    pub fn get_range(
        &self,
        min_key: &[u8],
        max_key: &[u8],
    ) -> Result<DbRangeIterator, DbError> {
        // Collect memtable entries in range
        let memtable_entries: Vec<_> = {
            let memtable = self.memtable.read();
            memtable
                .iter_sorted()
                .into_iter()
                .filter(|(k, _)| k.as_slice() >= min_key && k.as_slice() <= max_key)
                .collect()
        };

        // Create level iterators for each level
        let mut level_iterators = Vec::new();

        let manifest = self.manifest.read();
        for level_idx in 0..manifest.levels.len() {
            if let Some(level) = manifest.get_level(level_idx as u32) {
                // Find files that overlap with the key range
                let overlapping_files: Vec<PathBuf> = level
                    .files
                    .iter()
                    .filter(|f| compactor::ranges_overlap(min_key, max_key, &f.min_key, &f.max_key))
                    .map(|f| self.sst_dir.join(format!("{:06}.sst", f.id)))
                    .collect();

                if !overlapping_files.is_empty() {
                    let level_iter = LevelRangeIterator::new(
                        overlapping_files,
                        min_key.to_vec(),
                        max_key.to_vec(),
                    )?;
                    level_iterators.push(level_iter);
                }
            }
        }

        Ok(DbRangeIterator::new(
            memtable_entries,
            level_iterators,
            min_key.to_vec(),
            max_key.to_vec(),
        ))
    }

    pub fn memtable_len(&self) -> usize {
        self.memtable.read().len()
    }

    pub fn needs_flush(&self) -> bool {
        self.memtable.read().len() >= self.flush_threshold
    }

    pub fn dump_memtable_sorted(&self) -> Vec<(Vec<u8>, Entry)> {
        self.memtable.read().iter_sorted()
    }

    pub fn level_file_count(&self, level: u32) -> usize {
        let manifest = self.manifest.read();
        manifest.get_level(level).map(|l| l.files.len()).unwrap_or(0)
    }

    pub fn get_stats(&self) -> LsmStats {
        let mut stats = self.stats.clone();

        // Update with current state
        stats.memtable_size = self.memtable_len();
        stats.level_file_counts.clear();
        stats.level_sizes.clear();

        // Collect level stats
        let manifest = self.manifest.read();
        for level_idx in 0..manifest.levels.len() {
            let level = manifest.get_level(level_idx as u32).unwrap();
            stats.level_file_counts.push(level.files.len());

            // Calculate total size for this level
            let level_size: u64 = level.files.iter()
                .map(|f| {
                    let path = self.sst_dir.join(format!("{:06}.sst", f.id));
                    std::fs::metadata(&path).ok().map(|m| m.len()).unwrap_or(0)
                })
                .sum();
            stats.level_sizes.push(level_size);
        }

        stats
    }

    pub fn print_stats(&self) {
        self.get_stats().print_summary();
    }

    pub fn clear_memtable(&mut self) {
        let mut memtable = self.memtable.write();
        memtable.clear();
    }

    pub fn flush(&mut self, compression: CompressionType) -> Result<(), DbError> {
        let entries = {
            let memtable = self.memtable.read();
            if memtable.len() == 0 {
                return Ok(());
            }
            memtable.iter_sorted()
        };

        let file_id = self.next_file_id.fetch_add(1, Ordering::SeqCst);
        let sst_path = self.sst_dir.join(format!("{:06}.sst", file_id));

        SSTable::create(&sst_path, entries.clone(), compression)?;

        // Add to manifest
        let (min_key, max_key) = (entries[0].0.clone(), entries[entries.len() - 1].0.clone());
        {
            let mut manifest = self.manifest.write();
            manifest.add_file(0, file_id, min_key, max_key)?;

            // Save manifest atomically
            let manifest_path = self.sst_dir.join("MANIFEST.json");
            manifest.save_atomic(&manifest_path)?;
        }

        {
            let mut memtable = self.memtable.write();
            memtable.clear();
        }

        // Sync WAL to ensure memtable data is durably stored before we clear it
        if let Some(wal) = &mut self.wal {
            wal.sync()?;
        }

        // Note: Compaction is now async - call spawn_compactor() in background thread

        Ok(())
    }

    fn find_overlapping_files(&self, level: u32, min_key: &[u8], max_key: &[u8]) -> Vec<(u32, PathBuf)> {
        let mut overlapping = Vec::new();

        let manifest = self.manifest.read();
        if let Some(level_meta) = manifest.get_level(level) {
            for file in &level_meta.files {
                if compactor::ranges_overlap(min_key, max_key, &file.min_key, &file.max_key) {
                    let path = self.sst_dir.join(format!("{:06}.sst", file.id));
                    overlapping.push((file.id, path));
                }
            }
        }

        overlapping
    }

    fn threshold_for_level(&self, level: u32) -> usize {
        if level == 0 {
            4
        } else {
            // Dynamic threshold: 4 × 10^level
            // L0: 4, L1: 40, L2: 400, L3: 4000
            let base = 4;
            let multiplier = 10u32.pow(level) as usize;
            base * multiplier
        }
    }

    pub fn compact(&mut self, compression: CompressionType) -> Result<(), DbError> {
        // Keep compacting levels that exceed their thresholds
        let mut changed = true;
        while changed {
            changed = false;

            let levels_len = {
                let manifest = self.manifest.read();
                manifest.levels.len()
            };

            // Check each level (except max level which has nowhere to compact to)
            for level in 0..levels_len.saturating_sub(1) {
                let level_u32 = level as u32;
                let threshold = self.threshold_for_level(level_u32);
                let file_count = self.level_file_count(level_u32);

                if file_count >= threshold {
                    self.compact_level(level_u32, compression)?;
                    changed = true;
                    break; // Restart from level 0 after each compaction
                }
            }
        }

        Ok(())
    }

    fn compact_level(&mut self, level: u32, compression: CompressionType) -> Result<(), DbError> {
        let mut input_files = Vec::new();
        let mut input_ids = Vec::new();
        let mut min_key_range = Vec::new();
        let mut max_key_range = Vec::new();

        // Collect all files from level to compact (scope locks)
        {
            let manifest = self.manifest.read();
            if let Some(level_meta) = manifest.get_level(level) {
                for file in &level_meta.files {
                    input_files.push(self.sst_dir.join(format!("{:06}.sst", file.id)));
                    input_ids.push((level, file.id));
                    min_key_range.push(file.min_key.clone());
                    max_key_range.push(file.max_key.clone());
                }
            }
        }

        if input_files.is_empty() {
            return Ok(());
        }

        // Find overall min/max key range
        min_key_range.sort();
        max_key_range.sort();
        let overall_min = min_key_range[0].clone();
        let overall_max = max_key_range[max_key_range.len() - 1].clone();

        // Find overlapping files in next level
        let next_level = level + 1;
        let overlapping_next_level = self.find_overlapping_files(next_level, &overall_min, &overall_max);

        for (id, path) in overlapping_next_level {
            input_files.push(path);
            input_ids.push((next_level, id));
        }

        // Create output file
        let output_id = self.next_file_id.fetch_add(1, Ordering::SeqCst);
        let output_path = self.sst_dir.join(format!("{:06}.sst", output_id));

        // Merge all input files
        // Returns true if output file was created, false if result was empty
        let output_created = compactor::merge_sstables(input_files, output_path.clone(), compression)?;

        // Update manifest (scope locks)
        {
            let mut manifest = self.manifest.write();

            // Only add to manifest if output file was created
            if output_created {
                // Get output file's key range
                let output_sst = SSTable::open(&output_path)?;
                let (out_min_key, out_max_key) = output_sst.key_range()?;

                // Update manifest: add output file to next level
                manifest.add_file(next_level, output_id, out_min_key, out_max_key)?;
            } else {
                // No output file (all tombstones): reuse the output_id for next time
                self.next_file_id.fetch_sub(1, Ordering::SeqCst);
            }

            // Remove input files from manifest and disk
            for (level_idx, id) in input_ids {
                manifest.remove_file(level_idx, id)?;
                // Delete file from disk
                let path = self.sst_dir.join(format!("{:06}.sst", id));
                let _ = std::fs::remove_file(path);
            }

            // Save manifest atomically
            let manifest_path = self.sst_dir.join("MANIFEST.json");
            manifest.save_atomic(&manifest_path)?;
        }

        Ok(())
    }

    pub fn get_manifest(&self) -> Arc<RwLock<Manifest>> {
        Arc::clone(&self.manifest)
    }

    pub fn get_next_file_id(&self) -> Arc<AtomicU32> {
        Arc::clone(&self.next_file_id)
    }

    pub fn get_sst_dir(&self) -> PathBuf {
        self.sst_dir.clone()
    }

    pub fn get_compression(&self) -> CompressionType {
        self.compression
    }

    pub fn spawn_background_compaction(&self, check_interval_ms: u64) -> std::thread::JoinHandle<()> {
        let manifest = Arc::clone(&self.manifest);
        let next_file_id = Arc::clone(&self.next_file_id);
        let sst_dir = self.sst_dir.clone();
        let compression = self.compression;

        thread::spawn(move || {
            loop {
                thread::sleep(std::time::Duration::from_millis(check_interval_ms));

                // Check if any level needs compaction
                let threshold_configs = vec![
                    (0, 4),
                    (1, 40),
                    (2, 400),
                    (3, 4000),
                ];

                for (level, threshold) in threshold_configs {
                    loop {
                        let file_count = {
                            let m = manifest.read();
                            m.get_level(level).map(|l| l.files.len()).unwrap_or(0)
                        };

                        if file_count >= threshold {
                            // Do compaction
                            if let Err(_) = Self::compact_background(
                                &manifest,
                                &next_file_id,
                                &sst_dir,
                                compression,
                                level,
                            ) {
                                break;
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
        })
    }

    fn compact_background(
        manifest: &Arc<RwLock<Manifest>>,
        next_file_id: &Arc<AtomicU32>,
        sst_dir: &PathBuf,
        compression: CompressionType,
        level: u32,
    ) -> Result<(), DbError> {
        let mut input_files = Vec::new();
        let mut input_ids = Vec::new();
        let mut min_key_range = Vec::new();
        let mut max_key_range = Vec::new();

        // Collect files from level
        {
            let m = manifest.read();
            if let Some(level_meta) = m.get_level(level) {
                for file in &level_meta.files {
                    input_files.push(sst_dir.join(format!("{:06}.sst", file.id)));
                    input_ids.push((level, file.id));
                    min_key_range.push(file.min_key.clone());
                    max_key_range.push(file.max_key.clone());
                }
            }
        }

        if input_files.is_empty() {
            return Ok(());
        }

        // Find key range
        min_key_range.sort();
        max_key_range.sort();
        let overall_min = min_key_range[0].clone();
        let overall_max = max_key_range[max_key_range.len() - 1].clone();

        // Find overlapping files in next level
        let next_level = level + 1;
        let overlapping_next_level = {
            let m = manifest.read();
            if let Some(level_meta) = m.get_level(next_level) {
                level_meta.files.iter()
                    .filter(|f| compactor::ranges_overlap(&overall_min, &overall_max, &f.min_key, &f.max_key))
                    .map(|f| (f.id, sst_dir.join(format!("{:06}.sst", f.id))))
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        };

        for (id, path) in overlapping_next_level {
            input_files.push(path);
            input_ids.push((next_level, id));
        }

        // Create output file
        let output_id = next_file_id.fetch_add(1, Ordering::SeqCst);
        let output_path = sst_dir.join(format!("{:06}.sst", output_id));

        // Merge
        let output_created = compactor::merge_sstables(input_files, output_path.clone(), compression)?;

        // Update manifest
        {
            let mut m = manifest.write();

            if output_created {
                let output_sst = SSTable::open(&output_path)?;
                let (out_min_key, out_max_key) = output_sst.key_range()?;
                m.add_file(next_level, output_id, out_min_key, out_max_key)?;
            } else {
                next_file_id.fetch_sub(1, Ordering::SeqCst);
            }

            for (level_idx, id) in input_ids {
                m.remove_file(level_idx, id)?;
                let path = sst_dir.join(format!("{:06}.sst", id));
                let _ = std::fs::remove_file(path);
            }

            let manifest_path = sst_dir.join("MANIFEST.json");
            m.save_atomic(&manifest_path)?;
        }

        Ok(())
    }
}
