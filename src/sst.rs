use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use memmap2::Mmap;

use crate::entry::Entry;
use crate::error::DbError;
use crate::compression::CompressionType;
use crate::bloom_filter::BloomFilter;
use crate::fast_block_cache::FastBlockCache;
use serde::{Serialize, Deserialize};

const BLOCK_SIZE: usize = 4096; // 4KB

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Footer {
    pub num_blocks: u32,
    pub block_offsets: Vec<u32>,
    pub compression_type: CompressionType,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub bloom_filter: Vec<u8>,
    pub bloom_filter_num_bits: usize,
    pub bloom_filter_num_hashes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockHeader {
    pub num_entries: u32,
    pub compression_type: CompressionType,
    pub uncompressed_size: u32,
}

impl BlockHeader {
    pub fn to_bytes(&self) -> Result<Vec<u8>, DbError> {
        bincode::serialize(self)
            .map_err(|_| DbError::CorruptedWal("failed to serialize block header"))
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self, DbError> {
        bincode::deserialize(data)
            .map_err(|_| DbError::CorruptedWal("failed to deserialize block header"))
    }
}

pub struct Block {
    pub header: BlockHeader,
    pub entries: Vec<(Vec<u8>, Entry)>,
}

fn calculate_entry_offsets(entries: &[(Vec<u8>, Entry)]) -> Result<Vec<u32>, DbError> {
    let mut offsets = Vec::new();
    let mut current_offset = 0u32;

    for (key, entry) in entries {
        offsets.push(current_offset);
        let serialized = bincode::serialize(&(key, entry))
            .map_err(|_| DbError::CorruptedWal("failed to serialize entry"))?;
        current_offset += serialized.len() as u32;
    }

    Ok(offsets)
}

impl Block {
    pub fn new(compression_type: CompressionType) -> Self {
        Self {
            header: BlockHeader {
                num_entries: 0,
                compression_type,
                uncompressed_size: 0,
            },
            entries: Vec::new(),
        }
    }

    pub fn add_entry(&mut self, key: Vec<u8>, entry: Entry) {
        self.entries.push((key, entry));
        self.header.num_entries += 1;
    }

    pub fn is_full(&self) -> bool {
        if let Ok(serialized) = bincode::serialize(&self.entries) {
            serialized.len() >= BLOCK_SIZE
        } else {
            false
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, DbError> {
        let offsets = calculate_entry_offsets(&self.entries)?;

        let header_bytes = self.header.to_bytes()?;

        let mut offsets_bytes = Vec::new();
        for offset in &offsets {
            offsets_bytes.extend(offset.to_le_bytes());
        }

        let entries_bytes = bincode::serialize(&self.entries)
            .map_err(|_| DbError::CorruptedWal("failed to serialize entries"))?;

        let mut block_data = Vec::new();
        block_data.extend(header_bytes);
        block_data.extend(offsets_bytes);
        block_data.extend(entries_bytes);

        let compressed = self.header.compression_type.compress(&block_data)?;

        Ok(compressed)
    }

    pub fn from_bytes(data: &[u8], compression_type: CompressionType) -> Result<Self, DbError> {
        let decompressed = compression_type.decompress(data)?;

        let header_size = bincode::serialized_size(&BlockHeader {
            num_entries: 0,
            compression_type,
            uncompressed_size: 0,
        })
        .map_err(|_| DbError::CorruptedWal("failed to calculate header size"))? as usize;

        let header = BlockHeader::from_bytes(&decompressed[..header_size])?;
        let mut pos = header_size;

        let offset_table_size = (header.num_entries as usize) * 4;
        let _offsets: Vec<u32> = decompressed[pos..pos + offset_table_size]
            .chunks(4)
            .map(|chunk| u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
            .collect();
        pos += offset_table_size;

        let entries = bincode::deserialize(&decompressed[pos..])
            .map_err(|_| DbError::CorruptedWal("failed to deserialize entries"))?;

        Ok(Block { header, entries })
    }

    pub fn search(&self, key: &[u8]) -> Option<Entry> {
        self.entries
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
            .ok()
            .map(|idx| self.entries[idx].1.clone())
    }
}

pub struct SSTable {
    file: File,
    mmap: Option<Mmap>,
    bloom_filter: BloomFilter,
    block_cache: FastBlockCache,
}

impl SSTable {
    pub fn create<P: AsRef<Path>>(
        path: P,
        entries: Vec<(Vec<u8>, Entry)>,
        compression: CompressionType,
    ) -> Result<Self, DbError> {
        if entries.is_empty() {
            return Err(DbError::CorruptedWal("cannot create SSTable with no entries"));
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path.as_ref())?;

        let min_key = entries[0].0.clone();
        let max_key = entries[entries.len() - 1].0.clone();

        let mut block_offsets = Vec::new();
        let mut current_block = Block::new(compression);
        let mut bloom_filter = BloomFilter::new(entries.len(), 0.01);

        // 1. Split entries into blocks and build bloom filter
        for (key, entry) in entries {
            bloom_filter.insert(&key);
            current_block.add_entry(key, entry);

            if current_block.is_full() {
                block_offsets.push(file.stream_position()? as u32);
                let block_bytes = current_block.to_bytes()?;
                file.write_all(&block_bytes)?;
                current_block = Block::new(compression);
            }
        }

        // 2. Write remaining entries
        if current_block.header.num_entries > 0 {
            block_offsets.push(file.stream_position()? as u32);
            let block_bytes = current_block.to_bytes()?;
            file.write_all(&block_bytes)?;
        }

        // 3. Serialize bloom filter
        let bloom_filter_bytes = bloom_filter.serialize();

        // 4. Write footer
        let footer = Footer {
            num_blocks: block_offsets.len() as u32,
            block_offsets,
            compression_type: compression,
            min_key,
            max_key,
            bloom_filter: bloom_filter_bytes,
            bloom_filter_num_bits: bloom_filter.get_num_bits(),
            bloom_filter_num_hashes: bloom_filter.get_num_hashes(),
        };

        let footer_bytes = bincode::serialize(&footer)
            .map_err(|_| DbError::CorruptedWal("failed to serialize footer"))?;
        file.write_all(&footer_bytes)?;

        // 5. Write footer size (so we know how many bytes to read when loading)
        let footer_size = footer_bytes.len() as u32;
        file.write_all(&footer_size.to_le_bytes())?;

        file.flush()?;
        file.sync_all()?;  // Use sync_all instead of sync_data for more thorough sync

        Ok(SSTable {
            file,
            mmap: None,
            bloom_filter,
            block_cache: FastBlockCache::new(32),
        })
    }

    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, DbError> {
        let file = OpenOptions::new()
            .read(true)
            .open(path.as_ref())?;

        // Create memory-mapped view of the file for faster reads
        let mmap = unsafe { Mmap::map(&file) }.ok();

        // Load footer to get bloom filter
        let footer_size_and_bloom = if let Some(ref mmap_ref) = mmap {
            // Use mmap for reading
            let file_len = mmap_ref.len();
            if file_len < 4 {
                return Err(DbError::CorruptedWal("file too small"));
            }
            let footer_size_bytes = &mmap_ref[file_len - 4..];
            let footer_size = u32::from_le_bytes([
                footer_size_bytes[0],
                footer_size_bytes[1],
                footer_size_bytes[2],
                footer_size_bytes[3],
            ]) as usize;

            if file_len < footer_size + 4 {
                return Err(DbError::CorruptedWal("invalid footer size"));
            }

            let footer_start = file_len - footer_size - 4;
            let footer_bytes = &mmap_ref[footer_start..footer_start + footer_size];
            let footer: Footer = bincode::deserialize(footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?;
            footer
        } else {
            // Fallback to regular file I/O if mmap fails
            let mut file_mut = file.try_clone()?;
            file_mut.seek(SeekFrom::End(-4))?;
            let mut footer_size_bytes = [0u8; 4];
            file_mut.read_exact(&mut footer_size_bytes)?;
            let footer_size = u32::from_le_bytes(footer_size_bytes) as usize;

            file_mut.seek(SeekFrom::End(-(footer_size as i64 + 4)))?;
            let mut footer_bytes = vec![0u8; footer_size];
            file_mut.read_exact(&mut footer_bytes)?;
            bincode::deserialize(&footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?
        };

        // Deserialize bloom filter using the stored metadata
        let bloom_filter = BloomFilter::deserialize_with_params(
            footer_size_and_bloom.bloom_filter,
            footer_size_and_bloom.bloom_filter_num_bits,
            footer_size_and_bloom.bloom_filter_num_hashes,
        );

        Ok(SSTable {
            file,
            mmap,
            bloom_filter,
            block_cache: FastBlockCache::new(32),
        })
    }

    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.bloom_filter.contains(key)
    }

    pub fn search(&self, key: &[u8]) -> Result<Option<Entry>, DbError> {
        // Quick check: if bloom filter says key is definitely NOT here, skip search
        if !self.contains_key(key) {
            return Ok(None);
        }

        // Use mmap if available, otherwise fall back to file I/O
        if let Some(ref mmap) = self.mmap {
            let file_len = mmap.len();
            if file_len < 4 {
                return Err(DbError::CorruptedWal("file too small"));
            }

            // Read footer from mmap
            let footer_size_bytes = &mmap[file_len - 4..];
            let footer_size = u32::from_le_bytes([
                footer_size_bytes[0],
                footer_size_bytes[1],
                footer_size_bytes[2],
                footer_size_bytes[3],
            ]) as usize;

            let footer_start = file_len - footer_size - 4;
            let footer_bytes = &mmap[footer_start..footer_start + footer_size];
            let footer: Footer = bincode::deserialize(footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?;

            // Search blocks using mmap with block cache (aggressive optimization)
            for (i, block_offset) in footer.block_offsets.iter().enumerate() {
                let block_id = i as u32;

                // Check cache first (no decompression needed!)
                let block = if let Some(cached) = self.block_cache.get(block_id) {
                    Block::from_bytes(&cached, footer.compression_type)?
                } else {
                    // Not cached, decompress and cache it
                    let block_end = if i + 1 < footer.block_offsets.len() {
                        footer.block_offsets[i + 1]
                    } else {
                        file_len as u32 - footer_size as u32 - 4
                    };

                    let block_size = (block_end - block_offset) as usize;
                    let block_data = &mmap[*block_offset as usize..*block_offset as usize + block_size];

                    let compressed = block_data.to_vec();
                    self.block_cache.insert(block_id, compressed.clone());

                    Block::from_bytes(&compressed, footer.compression_type)?
                };

                if let Some(entry) = block.search(key) {
                    return Ok(Some(entry));
                }
            }

            Ok(None)
        } else {
            // Fallback: use regular file I/O
            let mut file = self.file.try_clone()?;

            file.seek(SeekFrom::End(-4))?;
            let mut footer_size_bytes = [0u8; 4];
            file.read_exact(&mut footer_size_bytes)?;
            let footer_size = u32::from_le_bytes(footer_size_bytes) as usize;

            file.seek(SeekFrom::End(-(footer_size as i64 + 4)))?;
            let mut footer_bytes = vec![0u8; footer_size];
            file.read_exact(&mut footer_bytes)?;
            let footer: Footer = bincode::deserialize(&footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?;

            for (i, block_offset) in footer.block_offsets.iter().enumerate() {
                let block_id = i as u32;

                // Check cache first
                let block = if let Some(cached) = self.block_cache.get(block_id) {
                    Block::from_bytes(&cached, footer.compression_type)?
                } else {
                    // Not cached, read and cache it
                    file.seek(SeekFrom::Start(*block_offset as u64))?;

                    let block_end = if i + 1 < footer.block_offsets.len() {
                        footer.block_offsets[i + 1]
                    } else {
                        file.metadata()?.len() as u32 - footer_size as u32 - 4
                    };

                    let block_size = (block_end - block_offset) as usize;
                    let mut block_data = vec![0u8; block_size];
                    file.read_exact(&mut block_data)?;

                    self.block_cache.insert(block_id, block_data.clone());

                    Block::from_bytes(&block_data, footer.compression_type)?
                };

                if let Some(entry) = block.search(key) {
                    return Ok(Some(entry));
                }
            }

            Ok(None)
        }
    }

    pub fn key_range(&self) -> Result<(Vec<u8>, Vec<u8>), DbError> {
        if let Some(ref mmap) = self.mmap {
            let file_len = mmap.len();
            if file_len < 4 {
                return Err(DbError::CorruptedWal("file too small"));
            }

            let footer_size_bytes = &mmap[file_len - 4..];
            let footer_size = u32::from_le_bytes([
                footer_size_bytes[0],
                footer_size_bytes[1],
                footer_size_bytes[2],
                footer_size_bytes[3],
            ]) as usize;

            let footer_start = file_len - footer_size - 4;
            let footer_bytes = &mmap[footer_start..footer_start + footer_size];
            let footer: Footer = bincode::deserialize(footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?;

            Ok((footer.min_key, footer.max_key))
        } else {
            let mut file = self.file.try_clone()?;

            file.seek(SeekFrom::End(-4))?;
            let mut footer_size_bytes = [0u8; 4];
            file.read_exact(&mut footer_size_bytes)?;
            let footer_size = u32::from_le_bytes(footer_size_bytes) as usize;

            file.seek(SeekFrom::End(-(footer_size as i64 + 4)))?;
            let mut footer_bytes = vec![0u8; footer_size];
            file.read_exact(&mut footer_bytes)?;
            let footer: Footer = bincode::deserialize(&footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?;

            Ok((footer.min_key, footer.max_key))
        }
    }

    pub fn read_all_entries(&self) -> Result<Vec<(Vec<u8>, Entry)>, DbError> {
        if let Some(ref mmap) = self.mmap {
            let file_len = mmap.len();
            if file_len < 4 {
                return Err(DbError::CorruptedWal("file too small"));
            }

            let footer_size_bytes = &mmap[file_len - 4..];
            let footer_size = u32::from_le_bytes([
                footer_size_bytes[0],
                footer_size_bytes[1],
                footer_size_bytes[2],
                footer_size_bytes[3],
            ]) as usize;

            let footer_start = file_len - footer_size - 4;
            let footer_bytes = &mmap[footer_start..footer_start + footer_size];
            let footer: Footer = bincode::deserialize(footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?;

            let mut all_entries = Vec::new();

            for (i, block_offset) in footer.block_offsets.iter().enumerate() {
                let block_end = if i + 1 < footer.block_offsets.len() {
                    footer.block_offsets[i + 1]
                } else {
                    file_len as u32 - footer_size as u32 - 4
                };

                let block_size = (block_end - block_offset) as usize;
                let block_data = &mmap[*block_offset as usize..*block_offset as usize + block_size];

                let block = Block::from_bytes(block_data, footer.compression_type)?;
                all_entries.extend(block.entries.clone());
            }

            Ok(all_entries)
        } else {
            let mut file = self.file.try_clone()?;

            file.seek(SeekFrom::End(-4))?;
            let mut footer_size_bytes = [0u8; 4];
            file.read_exact(&mut footer_size_bytes)?;
            let footer_size = u32::from_le_bytes(footer_size_bytes) as usize;

            file.seek(SeekFrom::End(-(footer_size as i64 + 4)))?;
            let mut footer_bytes = vec![0u8; footer_size];
            file.read_exact(&mut footer_bytes)?;
            let footer: Footer = bincode::deserialize(&footer_bytes)
                .map_err(|_| DbError::CorruptedWal("failed to deserialize footer"))?;

            let mut all_entries = Vec::new();

            for (i, block_offset) in footer.block_offsets.iter().enumerate() {
                file.seek(SeekFrom::Start(*block_offset as u64))?;

                let block_end = if i + 1 < footer.block_offsets.len() {
                    footer.block_offsets[i + 1]
                } else {
                    file.metadata()?.len() as u32 - footer_size as u32 - 4
                };

                let block_size = (block_end - block_offset) as usize;
                let mut block_data = vec![0u8; block_size];
                file.read_exact(&mut block_data)?;

                let block = Block::from_bytes(&block_data, footer.compression_type)?;
                all_entries.extend(block.entries.clone());
            }

            Ok(all_entries)
        }
    }
}
