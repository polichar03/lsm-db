use crate::entry::Entry;

pub trait MemTable{
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>);
    fn delete(&mut self, key: Vec<u8>);
    fn get(&self, key: &[u8]) -> Option<Entry>;
    fn iter_sorted(&self) -> Vec<(Vec<u8>, Entry)>;
    fn len(&self) -> usize;
    fn clear(&mut self);
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // Batch insert multiple key-value pairs (reduces lock overhead)
    fn batch_put(&mut self, entries: Vec<(Vec<u8>, Vec<u8>)>) {
        for (key, value) in entries {
            self.put(key, value);
        }
    }
}

pub mod btree;