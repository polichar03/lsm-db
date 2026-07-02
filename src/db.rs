use crate::{
    entry::Entry,
    error::DbError,
    memtable::{btree::BTreeMemTable, MemTable},
    wal::Wal,
};

pub struct Db<M: MemTable = BTreeMemTable> {
    memtable: M,
    wal: Option<Wal>,
    flush_threshold: usize,
}

impl Db<BTreeMemTable> {
    pub fn new(wal_path: &str) -> Result<Self, DbError> {
        let wal = Wal::open(wal_path)?;
        let mut memtable = BTreeMemTable::new();

        wal.replay(&mut memtable)?;

        Ok(Self {
            memtable,
            wal: Some(wal),
            flush_threshold: 1024,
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
        Self{
            memtable,
            wal: None,
            flush_threshold: 1024,
        }
    }

    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), DbError> {
        if let Some(wal) = &mut self.wal {
            wal.append(crate::wal::WalRecord::Put(key.clone(), value.clone()))?;
        }
        self.memtable.put(key, value);
        Ok(())
    }

    pub fn delete(&mut self, key: Vec<u8>) -> Result<(), DbError> {
        if let Some(wal) = &mut self.wal {
            wal.append_delete(key.clone())?;
        }
        self.memtable.delete(key);
        Ok(())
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
