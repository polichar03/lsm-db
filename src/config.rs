use serde::{Serialize, Deserialize};
use std::path::Path;
use crate::error::DbError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub storage: StorageConfig,
    pub compaction: CompactionConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub sst_dir: String,
    pub block_size: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionConfig {
    pub flush_threshold: usize,
    pub level_0_threshold: usize,
    pub level_multiplier: usize,
    pub max_levels: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            storage: StorageConfig {
                sst_dir: "sst".to_string(),
                block_size: 4096,
            },
            compaction: CompactionConfig {
                flush_threshold: 1024,
                level_0_threshold: 4,
                level_multiplier: 10,
                max_levels: 4,
            },
        }
    }
}

impl Config {
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self, DbError> {
        if path.as_ref().exists() {
            let contents = std::fs::read_to_string(path)
                .map_err(|_| DbError::CorruptedWal("failed to read config file"))?;
            toml::from_str(&contents)
                .map_err(|_| DbError::CorruptedWal("failed to parse config file"))
        } else {
            Ok(Config::default())
        }
    }

    pub fn to_file<P: AsRef<Path>>(&self, path: P) -> Result<(), DbError> {
        let contents = toml::to_string_pretty(self)
            .map_err(|_| DbError::CorruptedWal("failed to serialize config"))?;
        std::fs::write(path, contents)?;
        Ok(())
    }
}
