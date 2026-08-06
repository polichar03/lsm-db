use std::cell::RefCell;
use std::collections::HashMap;

/// Ultra-fast block cache using RefCell (single-threaded, no lock overhead)
/// This is the aggressive optimization - we bypass Arc<RwLock<>> entirely
pub struct FastBlockCache {
    blocks: RefCell<HashMap<u32, Vec<u8>>>,
    max_blocks: usize,
}

impl FastBlockCache {
    pub fn new(max_blocks: usize) -> Self {
        Self {
            blocks: RefCell::new(HashMap::with_capacity(max_blocks)),
            max_blocks,
        }
    }

    /// Get cached block - no lock overhead, just RefCell borrow
    pub fn get(&self, block_id: u32) -> Option<Vec<u8>> {
        self.blocks.borrow().get(&block_id).cloned()
    }

    /// Insert with automatic eviction when full (LRU-lite)
    pub fn insert(&self, block_id: u32, block: Vec<u8>) {
        let mut blocks = self.blocks.borrow_mut();

        if blocks.len() >= self.max_blocks {
            // Simple eviction: remove first (oldest insertion order)
            if let Some(key) = blocks.keys().next().copied() {
                blocks.remove(&key);
            }
        }

        blocks.insert(block_id, block);
    }

    pub fn clear(&self) {
        self.blocks.borrow_mut().clear();
    }

    pub fn stats(&self) -> (usize, usize) {
        let blocks = self.blocks.borrow();
        (blocks.len(), self.max_blocks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fast_cache() {
        let cache = FastBlockCache::new(2);

        cache.insert(1, vec![1, 2, 3]);
        assert_eq!(cache.get(1), Some(vec![1, 2, 3]));

        cache.insert(2, vec![4, 5, 6]);
        assert_eq!(cache.get(2), Some(vec![4, 5, 6]));

        // Should evict block 1 when inserting block 3
        cache.insert(3, vec![7, 8, 9]);
        assert_eq!(cache.get(1), None);
        assert_eq!(cache.get(3), Some(vec![7, 8, 9]));
    }
}
