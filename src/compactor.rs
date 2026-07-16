use crate::error::DbError;
use crate::entry::Entry;
use crate::sst::SSTable;
use crate::compression::CompressionType;
use std::path::PathBuf;

pub fn ranges_overlap(min1: &[u8], max1: &[u8], min2: &[u8], max2: &[u8]) -> bool {
    min1 <= max2 && min2 <= max1
}

pub fn merge_sstables(
    input_files: Vec<PathBuf>,
    output_path: PathBuf,
    compression: CompressionType,
<<<<<<< HEAD
) -> Result<bool, DbError> {
=======
) -> Result<(), DbError> {
>>>>>>> origin/main
    if input_files.is_empty() {
        return Err(DbError::CorruptedWal("no input files for merge"));
    }

    // Read all entries from all input files
    let mut all_entries: Vec<(Vec<u8>, Entry)> = Vec::new();

    for file_path in &input_files {
        let sst = SSTable::open(file_path)?;
        let entries = sst.read_all_entries()?;
        all_entries.extend(entries);
    }

<<<<<<< HEAD
    // If no entries at all, nothing to merge
    if all_entries.is_empty() {
        return Ok(false);  // Return false: no output file created
=======
    if all_entries.is_empty() {
        return Err(DbError::CorruptedWal("no entries to merge"));
>>>>>>> origin/main
    }

    // Sort by key (already mostly sorted since input files are sorted)
    all_entries.sort_by(|a, b| a.0.cmp(&b.0));

    // Deduplicate: keep last (newest) occurrence of each key
    let mut deduped = Vec::new();
    let mut current_key: Option<Vec<u8>> = None;
    let mut current_idx = 0;

    for i in 0..all_entries.len() {
        let key = &all_entries[i].0;
        if current_key.as_ref() != Some(key) {
            if current_key.is_some() {
                // Add the previous key's final value
                deduped.push(all_entries[current_idx].clone());
            }
            current_key = Some(key.clone());
            current_idx = i;
        } else {
            // Same key, just update current_idx to newer version
            current_idx = i;
        }
    }

    // Add the last key
    if let Some(_) = current_key {
        deduped.push(all_entries[current_idx].clone());
    }

    // Filter out tombstones
    deduped.retain(|(_, entry)| !matches!(entry, Entry::Tombstone));

<<<<<<< HEAD
    // If all entries were tombstones, nothing to write
    if deduped.is_empty() {
        return Ok(false);  // Return false: no output file created
=======
    if deduped.is_empty() {
        return Err(DbError::CorruptedWal("all entries are tombstones"));
>>>>>>> origin/main
    }

    // Write to new SSTable
    SSTable::create(output_path, deduped, compression)?;

<<<<<<< HEAD
    Ok(true)  // Return true: output file was created
=======
    Ok(())
>>>>>>> origin/main
}
