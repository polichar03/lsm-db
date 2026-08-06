#[global_allocator]
static GLOBAL: jemallocator::Jemalloc = jemallocator::Jemalloc;

pub mod db;
pub mod fast_block_cache;
pub mod entry;
pub mod error;
pub mod memtable;
pub mod wal;
pub mod compression;
pub mod sst;
pub mod manifest;
pub mod compactor;
pub mod config;
pub mod bloom_filter;
pub mod stats;
pub mod iterator;

pub use db::Db;
pub use entry::Entry;
pub use error::DbError;