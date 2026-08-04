use crate::entry::Entry;
use crate::error::DbError;
use crate::sst::SSTable;
use std::path::PathBuf;

/// Iterator over key-value pairs in a range
pub trait RangeIterator {
    fn next(&mut self) -> Option<(Vec<u8>, Vec<u8>)>;
}

/// Iterates through entries in a single SSTable within a key range
pub struct SstableRangeIterator {
    entries: Vec<(Vec<u8>, Entry)>,
    index: usize,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
}

impl SstableRangeIterator {
    pub fn new(
        sst: &SSTable,
        min_key: Vec<u8>,
        max_key: Vec<u8>,
    ) -> Result<Self, DbError> {
        // Read all entries from SSTable
        let all_entries = sst.read_all_entries()?;

        // Filter to entries within range
        let entries: Vec<_> = all_entries
            .into_iter()
            .filter(|(k, _)| k >= &min_key && k <= &max_key)
            .collect();

        Ok(SstableRangeIterator {
            entries,
            index: 0,
            min_key,
            max_key,
        })
    }

    pub fn next(&mut self) -> Option<(Vec<u8>, Entry)> {
        if self.index < self.entries.len() {
            let result = self.entries[self.index].clone();
            self.index += 1;
            Some(result)
        } else {
            None
        }
    }
}

/// Iterates through multiple SSTables in a level, merging results
pub struct LevelRangeIterator {
    iterators: Vec<SstableRangeIterator>,
    current_iter_idx: usize,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
}

impl LevelRangeIterator {
    pub fn new(
        sst_paths: Vec<PathBuf>,
        min_key: Vec<u8>,
        max_key: Vec<u8>,
    ) -> Result<Self, DbError> {
        let mut iterators = Vec::new();

        for path in sst_paths {
            let sst = SSTable::open(&path)?;
            let iter = SstableRangeIterator::new(&sst, min_key.clone(), max_key.clone())?;
            iterators.push(iter);
        }

        Ok(LevelRangeIterator {
            iterators,
            current_iter_idx: 0,
            min_key,
            max_key,
        })
    }

    pub fn next(&mut self) -> Option<(Vec<u8>, Entry)> {
        while self.current_iter_idx < self.iterators.len() {
            if let Some(entry) = self.iterators[self.current_iter_idx].next() {
                return Some(entry);
            }
            self.current_iter_idx += 1;
        }
        None
    }
}

/// Merges iterators from all levels, with deduplication
pub struct DbRangeIterator {
    memtable_entries: Vec<(Vec<u8>, Entry)>,
    memtable_idx: usize,
    level_iterators: Vec<LevelRangeIterator>,
    seen_keys: std::collections::HashSet<Vec<u8>>,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    exhausted: bool,
}

impl DbRangeIterator {
    pub fn new(
        memtable_entries: Vec<(Vec<u8>, Entry)>,
        level_iterators: Vec<LevelRangeIterator>,
        min_key: Vec<u8>,
        max_key: Vec<u8>,
    ) -> Self {
        DbRangeIterator {
            memtable_entries,
            memtable_idx: 0,
            level_iterators,
            seen_keys: std::collections::HashSet::new(),
            min_key,
            max_key,
            exhausted: false,
        }
    }

    pub fn next(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        if self.exhausted {
            return None;
        }

        // First: yield from memtable (newest data)
        while self.memtable_idx < self.memtable_entries.len() {
            let (key, entry) = &self.memtable_entries[self.memtable_idx];
            self.memtable_idx += 1;

            // Skip if already seen (shouldn't happen from memtable, but be safe)
            if self.seen_keys.contains(key) {
                continue;
            }
            self.seen_keys.insert(key.clone());

            // Skip tombstones
            if let Entry::Value(value) = entry {
                return Some((key.clone(), value.clone()));
            }
        }

        // Then: yield from level iterators (L0, L1, L2, L3)
        for level_iter in &mut self.level_iterators {
            while let Some((key, entry)) = level_iter.next() {
                // Skip if already seen (from memtable or higher level)
                if self.seen_keys.contains(&key) {
                    continue;
                }
                self.seen_keys.insert(key.clone());

                // Skip tombstones
                if let Entry::Value(value) = entry {
                    return Some((key, value));
                }
            }
        }

        self.exhausted = true;
        None
    }
}
