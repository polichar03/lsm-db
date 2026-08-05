use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::{error::DbError, memtable::MemTable};

const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalRecord {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

pub struct Wal {
    file: File,
    batch_size: usize,     // Number of writes before sync
    batch_count: usize,    // Current writes since last sync
}


impl Wal{
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, DbError>{
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path.as_ref())?;
        file.seek(SeekFrom::End(0))?;
        Ok(Wal {
            file,
            batch_size: 100,  // Sync every 100 writes
            batch_count: 0,
        })
    }

    pub fn append(&mut self, record: WalRecord) -> Result<(), DbError> {
        match record {
            WalRecord::Put(key, value) => {
                self.file.write_all(&[OP_PUT])?;
                Self::write_len(&mut self.file, key.len())?;
                Self::write_len(&mut self.file, value.len())?;
                self.file.write_all(&key)?;
                self.file.write_all(&value)?;
            }
            WalRecord::Delete(key) => {
                self.file.write_all(&[OP_DELETE])?;
                Self::write_len(&mut self.file, key.len())?;
                self.file.write_all(&key)?;
            }
        }

        self.batch_count += 1;

        // Only sync every batch_size writes
        if self.batch_count >= self.batch_size {
            self.file.flush()?;
            self.file.sync_data()?;
            self.batch_count = 0;
        } else {
            self.file.flush()?;  // Still flush to buffer, just don't sync to disk
        }
        Ok(())
    }

    pub fn append_delete(&mut self, key: Vec<u8>) -> Result<(), DbError> {
        self.append(WalRecord::Delete(key))
    }

    // Force a sync to disk (for critical points like flush)
    pub fn sync(&mut self) -> Result<(), DbError> {
        self.file.flush()?;
        self.file.sync_data()?;
        self.batch_count = 0;
        Ok(())
    }

    fn write_len(file: &mut File, len: usize) -> Result<(), DbError> {
        file.write_all(&(len as u64).to_le_bytes())?;
        Ok(())
    }

    fn read_len(file: &mut File) -> Result<usize, DbError> {
        let mut buf = [0u8; 8];
        file.read_exact(&mut buf)
            .map_err(|_| DbError::CorruptedWal("failed to read length"))?;
        Ok(u64::from_le_bytes(buf) as usize)
    }

    pub fn replay<M: MemTable>(&self, memtable: &mut M) -> Result<(), DbError> {
        let mut file = self.file.try_clone()?;
        file.seek(SeekFrom::Start(0))?;

        loop {
            let mut op_type = [0u8; 1];
            match file.read_exact(&mut op_type) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(DbError::Io(e)),
            }

            match op_type[0] {
                OP_PUT => {
                    let key_len = Self::read_len(&mut file)?;
                    let value_len = Self::read_len(&mut file)?;
                    let mut key = vec![0u8; key_len];
                    let mut value = vec![0u8; value_len];
                    file.read_exact(&mut key)
                        .map_err(|_| DbError::CorruptedWal("failed to read key"))?;
                    file.read_exact(&mut value)
                        .map_err(|_| DbError::CorruptedWal("failed to read value"))?;
                    memtable.put(key, value);
                }
                OP_DELETE => {
                    let key_len = Self::read_len(&mut file)?;
                    let mut key = vec![0u8; key_len];
                    file.read_exact(&mut key)
                        .map_err(|_| DbError::CorruptedWal("failed to read key"))?;
                    memtable.delete(key);
                }
                _ => return Err(DbError::CorruptedWal("invalid operation type")),
            }
        }

        Ok(())
    }
}