use std::collections::BTreeMap;

use crate::entry::Entry;
use super::MemTable;

pub struct BTreeMemTable {
    entries: BTreeMap<Vec<u8>, Entry>
}

impl BTreeMemTable {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }
}

impl MemTable for BTreeMemTable {
   fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.entries.insert(key, Entry::Value(value));
    }

    fn delete(&mut self, key: Vec<u8>) {
        self.entries.insert(key, Entry::Tombstone);
    }

    fn get(&self, key: &[u8]) -> Option<Entry> {
        self.entries.get(key).cloned()
    }

    fn iter_sorted(&self) -> Vec<(Vec<u8>, Entry)> {
        self.entries.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn clear(&mut self) {
        self.entries.clear();
    }

    fn batch_put(&mut self, entries: Vec<(Vec<u8>, Vec<u8>)>) {
        // Optimized batch insert: insert all at once instead of individual locks
        for (key, value) in entries {
            self.entries.insert(key, Entry::Value(value));
        }
    }
}
