use crate::{
    entry::Entry,
    error::DbError,
    memtable::{btree::BTreeMemTable, MemTable},
};

pub struct Db<M: MemTable = BTreeMemTable> {
    memtable: M,
    flush_threshold: usize,
}

impl Db<BTreeMemTable> {
    pub fn new() -> Self{
        Self{
            memtable: BTreeMemTable::new(),
            flush_threshold: 1024,
        }
    }
}

impl Default for Db<BTreeMemTable> {
    fn default() -> Self {
        Self::new()
    }   
}

impl<M: MemTable> Db<M> {
    pub fn with_memtable(memtable: M) -> Self {
        Self{
            memtable,
            flush_threshold: 1024,
        }
    }

    pub fn put(&mut self,key: Vec<u8>, value: Vec<u8>) -> Result<(), DbError> {
        self.memtable.put(key, value);
        Ok(())
    }

    pub fn delete(&mut self, key: Vec<u8>){
        self.memtable.delete(key);
    }


    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        match self.memtable.get(key) {
            Some(Entry::Value(v)) => Some(v),
            Some(Entry::Tombstone) | None => None,
        }
    }

    pub fn memtable_len(&self) -> usize {
        self.memtable.len()
    }

    pub fn needs_flush(&self) -> bool {
        self.memtable.len() >= self.flush_threshold
    }

    pub fn dump_memtable_sorted(&self) -> Vec<(Vec<u8>, Entry)> {
        self.memtable.iter_sorted()
    }
}
