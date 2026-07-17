use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct CompactionStats {
    pub level_from: u32,
    pub level_to: u32,
    pub files_merged: usize,
    pub duration: Duration,
    pub output_size: u64,
}

#[derive(Debug, Clone, Default)]
pub struct LsmStats {
    pub level_file_counts: Vec<usize>,
    pub level_sizes: Vec<u64>,
    pub memtable_size: usize,
    pub total_compactions: u32,
    pub last_compaction: Option<CompactionStats>,
    pub total_keys_written: u64,
}

impl LsmStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn total_size(&self) -> u64 {
        self.level_sizes.iter().sum::<u64>() + self.memtable_size as u64
    }

    pub fn total_files(&self) -> usize {
        self.level_file_counts.iter().sum()
    }

    pub fn print_summary(&self) {
        println!("\n=== LSM Database Statistics ===");
        println!("Memtable size: {} bytes", self.memtable_size);
        println!("Total keys written: {}", self.total_keys_written);
        println!("\nLevel breakdown:");
        for (level, (files, size)) in self.level_file_counts.iter().zip(&self.level_sizes).enumerate() {
            let avg_file_size = if *files > 0 { size / *files as u64 } else { 0 };
            println!(
                "  L{}: {} files, {} bytes ({} avg per file)",
                level, files, size, avg_file_size
            );
        }
        println!("\nTotal size: {} bytes", self.total_size());
        println!("Total files: {}", self.total_files());
        println!("Total compactions: {}", self.total_compactions);

        if let Some(last_comp) = &self.last_compaction {
            println!(
                "\nLast compaction: L{}→L{}, {} files merged, {} ms, {} bytes output",
                last_comp.level_from,
                last_comp.level_to,
                last_comp.files_merged,
                last_comp.duration.as_millis(),
                last_comp.output_size
            );
        }
        println!("===========================\n");
    }
}

pub struct StatsCollector {
    compaction_start: Option<Instant>,
    compaction_level_from: Option<u32>,
    compaction_level_to: Option<u32>,
    compaction_files_count: usize,
}

impl StatsCollector {
    pub fn new() -> Self {
        Self {
            compaction_start: None,
            compaction_level_from: None,
            compaction_level_to: None,
            compaction_files_count: 0,
        }
    }

    pub fn start_compaction(&mut self, level_from: u32, level_to: u32, files_count: usize) {
        self.compaction_start = Some(Instant::now());
        self.compaction_level_from = Some(level_from);
        self.compaction_level_to = Some(level_to);
        self.compaction_files_count = files_count;
    }

    pub fn finish_compaction(&mut self, output_size: u64) -> Option<CompactionStats> {
        if let (Some(start), Some(from), Some(to)) = (
            self.compaction_start.take(),
            self.compaction_level_from.take(),
            self.compaction_level_to.take(),
        ) {
            Some(CompactionStats {
                level_from: from,
                level_to: to,
                files_merged: self.compaction_files_count,
                duration: start.elapsed(),
                output_size,
            })
        } else {
            None
        }
    }
}
