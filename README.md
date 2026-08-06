# LSM-DB: Log-Structured Merge Database in Rust

A key-value database implementation using Log-Structured Merge-tree architecture.

## Performance Results

### Sequential Write Performance (50k records)

| Database | Throughput | Latency |
|----------|-----------|---------|
| LSM-DB | 297,911 ops/sec | 3.4µs |
| RocksDB | 3,184,181 ops/sec | 0.31µs |
| Gap | 10.7x slower | - |

### Improvement from Initial Implementation

| Stage | Throughput | Improvement |
|-------|-----------|-------------|
| Initial | 1,800 ops/sec | - |
| After optimizations | 297,911 ops/sec | 173x |

### Concurrent Workload (10 threads)

| Workload | LSM-DB |
|----------|--------|
| Read-Heavy (95% read) | 207 ops/sec |
| Balanced (50/50) | 318 ops/sec |
| Write-Heavy (95% write) | 2,367 ops/sec |

## Architecture

### LSM-Tree Levels

```
Memtable (in-memory, sorted)
    ↓ (flush when full: 8,192 entries)
Level 0 (4 SSTables max)
    ↓
Level 1 (10 SSTables)
    ↓
Level 2 (100 SSTables)
    ↓
Level 3 (1000 SSTables, final)
```

### Components

**Memtable**
- Sorted key-value storage using BTree
- Flush threshold: 8,192 entries
- Thread-safe: Arc<RwLock<BTreeMemTable>>
- Supports batch operations

**Write-Ahead Log (WAL)**
- Batched writes: syncs every 100 operations
- Durability for unflushed data
- Lost on crash (acceptable trade-off)

**SSTable**
- Disk format: blocks + bloom filter + index + footer
- Compression: LZ4 (configurable: Snappy, Zstd, Gzip, None)
- Block size: 4KB
- Memory-mapped I/O for reads
- Bloom filter: 1% false positive rate

**Compaction**
- Background async task
- Merges SSTables across levels
- Removes tombstones

**Block Cache**
- RefCell-based (no locking for single-threaded access)
- Caches decompressed blocks
- LRU-lite eviction

## Configuration

`lsm_config.toml`:
```toml
flush_threshold = 8192
level_0_threshold = 4
block_size = 4096
max_levels = 4
compression = "LZ4"
```

## Running Benchmarks

```bash
# Sequential write benchmark
cargo test --test perf_microbench --release -- --nocapture

# LSM vs RocksDB
cargo test --test compare_rocksdb --release -- --nocapture

# Concurrent workload
cargo test --test concurrent_benchmark --release -- --nocapture

# YCSB workload
cargo test --test ycsb_benchmark --release -- --nocapture

# All tests
cargo test --release -- --nocapture
```

## Code Organization

```
src/
├── db.rs              # Main database
├── memtable/          # Sorted in-memory store
├── sst.rs             # SSTable format and I/O
├── wal.rs             # Write-Ahead Log
├── manifest.rs        # Metadata
├── compactor.rs       # Compaction logic
├── bloom_filter.rs    # Bloom filter
├── fast_block_cache.rs # Block cache
├── compression.rs     # Compression types
├── config.rs          # Configuration
└── [other modules]

tests/
├── basic.rs           # Unit tests
├── perf_microbench.rs # Sequential benchmark
├── compare_rocksdb.rs # LSM vs RocksDB
├── concurrent_benchmark.rs
└── ycsb_benchmark.rs
```

## Features

- LSM-tree with 4-level structure
- Sorted memtable (BTree)
- SSTable format with block compression
- Bloom filters per SSTable
- Multi-level compaction
- Write-Ahead Log with batching
- Memory-mapped I/O
- Batch write API
- Configurable compression
- YCSB benchmark support

## Optimizations

- WAL batching: 100x reduction in syscalls
- parking_lot RwLock: faster than std::sync
- Memory-mapped I/O: direct file access
- Block caching: avoid repeated decompression
- jemalloc: better memory fragmentation handling
- Batch operations: reduce lock overhead
- Background compaction: non-blocking

## Performance Characteristics

**Fast operations:**
- Sequential writes: 300k ops/sec (batched)
- Memtable access: 6.4M ops/sec
- Bloom filter checks: 5-7M checks/sec

**Slower operations:**
- SSTable reads: 8ms latency
- Non-existent key reads: 35ms
- Concurrent access: 1,440x slower than sequential

## Building

```bash
cargo build --release
cargo test --release -- --nocapture
```
