use serde::{Serialize, Deserialize};
use std::path::Path;
use crate::error::DbError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMetadata {
    pub id: u32,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LevelMetadata {
    pub level: u32,
    pub files: Vec<FileMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub levels: Vec<LevelMetadata>,
}

impl Manifest {
    pub fn new() -> Self {
        Self {
            levels: Vec::new(),
        }
    }

    pub fn init_levels(mut self, num_levels: u32) -> Self {
        for i in 0..num_levels {
            self.levels.push(LevelMetadata {
                level: i,
                files: Vec::new(),
            });
        }
        self
    }

    pub fn add_file(&mut self, level: u32, id: u32, min_key: Vec<u8>, max_key: Vec<u8>) -> Result<(), DbError> {
        let level_meta = self.levels.get_mut(level as usize)
            .ok_or(DbError::CorruptedWal("level does not exist in manifest"))?;

        level_meta.files.push(FileMetadata {
            id,
            min_key,
            max_key,
        });
        Ok(())
    }

    pub fn remove_file(&mut self, level: u32, id: u32) -> Result<(), DbError> {
        let level_meta = self.levels.get_mut(level as usize)
            .ok_or(DbError::CorruptedWal("level does not exist in manifest"))?;

        level_meta.files.retain(|f| f.id != id);
        Ok(())
    }

    pub fn get_level(&self, level: u32) -> Option<&LevelMetadata> {
        self.levels.get(level as usize)
    }

    pub fn get_level_mut(&mut self, level: u32) -> Option<&mut LevelMetadata> {
        self.levels.get_mut(level as usize)
    }

    pub fn save<P: AsRef<Path>>(&self, path: P) -> Result<(), DbError> {
        let json = serde_json::to_string_pretty(self)
            .map_err(|_| DbError::CorruptedWal("failed to serialize manifest"))?;
        std::fs::write(path, json)?;
        Ok(())
    }

<<<<<<< HEAD
    pub fn save_atomic<P: AsRef<Path>>(&self, path: P) -> Result<(), DbError> {
        let path_ref = path.as_ref();
        let temp_path = path_ref.with_file_name(
            format!("{}.tmp", path_ref.file_name().unwrap_or_default().to_string_lossy())
        );

        let json = serde_json::to_string_pretty(self)
            .map_err(|_| DbError::CorruptedWal("failed to serialize manifest"))?;
        std::fs::write(&temp_path, json)?;

        // Atomic rename: temp -> final
        #[cfg(unix)]
        std::fs::rename(&temp_path, path_ref)?;

        #[cfg(windows)]
        {
            // On Windows, we need to remove the old file first
            let _ = std::fs::remove_file(path_ref);
            std::fs::rename(&temp_path, path_ref)?;
        }

        Ok(())
    }

=======
>>>>>>> origin/main
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self, DbError> {
        let json = std::fs::read_to_string(path)
            .map_err(|_| DbError::CorruptedWal("failed to read manifest"))?;
        let manifest = serde_json::from_str(&json)
            .map_err(|_| DbError::CorruptedWal("failed to deserialize manifest"))?;
        Ok(manifest)
    }
}
