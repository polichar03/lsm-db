use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Clone)]
pub struct BloomFilter {
    bits: Vec<u8>,
    num_bits: usize,
    num_hashes: usize,
}

impl BloomFilter {
    pub fn new(expected_elements: usize, false_positive_rate: f64) -> Self {
        let num_bits = Self::calculate_num_bits(expected_elements, false_positive_rate);
        let num_hashes = Self::calculate_num_hashes(num_bits, expected_elements);
        let num_bytes = (num_bits + 7) / 8;

        BloomFilter {
            bits: vec![0u8; num_bytes],
            num_bits,
            num_hashes,
        }
    }

    fn calculate_num_bits(n: usize, p: f64) -> usize {
        if n == 0 {
            return 8;
        }
        let ln2_squared = std::f64::consts::LN_2 * std::f64::consts::LN_2;
        let m = -(n as f64) * p.ln() / ln2_squared;
        (m as usize).max(8)
    }

    fn calculate_num_hashes(m: usize, n: usize) -> usize {
        if n == 0 {
            return 1;
        }
        let k = (m as f64 / n as f64) * std::f64::consts::LN_2;
        (k as usize).max(1).min(16)
    }

    pub fn insert(&mut self, data: &[u8]) {
        for i in 0..self.num_hashes {
            let bit_pos = self.hash(data, i) % self.num_bits;
            let byte_idx = bit_pos / 8;
            let bit_idx = bit_pos % 8;
            self.bits[byte_idx] |= 1 << bit_idx;
        }
    }

    pub fn contains(&self, data: &[u8]) -> bool {
        for i in 0..self.num_hashes {
            let bit_pos = self.hash(data, i) % self.num_bits;
            let byte_idx = bit_pos / 8;
            let bit_idx = bit_pos % 8;

            if (self.bits[byte_idx] & (1 << bit_idx)) == 0 {
                return false;
            }
        }
        true
    }

    fn hash(&self, data: &[u8], seed: usize) -> usize {
        let mut hasher = DefaultHasher::new();
        data.hash(&mut hasher);
        seed.hash(&mut hasher);
        hasher.finish() as usize
    }

    pub fn serialize(&self) -> Vec<u8> {
        self.bits.clone()
    }

    pub fn deserialize(data: Vec<u8>, expected_elements: usize, false_positive_rate: f64) -> Self {
        let num_bits = Self::calculate_num_bits(expected_elements, false_positive_rate);
        let num_hashes = Self::calculate_num_hashes(num_bits, expected_elements);

        BloomFilter {
            bits: data,
            num_bits,
            num_hashes,
        }
    }

    pub fn deserialize_with_params(data: Vec<u8>, num_bits: usize, num_hashes: usize) -> Self {
        BloomFilter {
            bits: data,
            num_bits,
            num_hashes,
        }
    }

    pub fn size_bytes(&self) -> usize {
        self.bits.len()
    }

    pub fn get_num_bits(&self) -> usize {
        self.num_bits
    }

    pub fn get_num_hashes(&self) -> usize {
        self.num_hashes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bloom_filter_basic() {
        let mut bf = BloomFilter::new(100, 0.01);

        bf.insert(b"apple");
        bf.insert(b"banana");
        bf.insert(b"cherry");

        assert!(bf.contains(b"apple"));
        assert!(bf.contains(b"banana"));
        assert!(bf.contains(b"cherry"));
    }

    #[test]
    fn bloom_filter_serialization() {
        let mut bf = BloomFilter::new(50, 0.01);
        bf.insert(b"test1");
        bf.insert(b"test2");

        let serialized = bf.serialize();
        let bf2 = BloomFilter::deserialize(serialized, 50, 0.01);

        assert!(bf2.contains(b"test1"));
        assert!(bf2.contains(b"test2"));
    }

    #[test]
    fn bloom_filter_false_positive_rate() {
        let mut bf = BloomFilter::new(1000, 0.01);

        for i in 0..1000 {
            let key = format!("key_{:04}", i);
            bf.insert(key.as_bytes());
        }

        let mut false_positives = 0;
        for i in 1000..2000 {
            let key = format!("key_{:04}", i);
            if bf.contains(key.as_bytes()) {
                false_positives += 1;
            }
        }

        let fp_rate = false_positives as f64 / 1000.0;
        println!("False positive rate: {:.4} (expected ~0.01)", fp_rate);
        assert!(fp_rate < 0.05, "False positive rate too high: {}", fp_rate);
    }
}
