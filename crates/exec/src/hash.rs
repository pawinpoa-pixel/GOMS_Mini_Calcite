//! A fast hasher for the encoded row keys of joins, aggregates and hash partitioning.
//!
//! The standard library's default hasher (SipHash) resists hash-flooding attacks, which
//! a query engine reading its own tables does not need, and it showed up as one of the
//! most expensive functions when profiling joins and GROUP BY. This one reads 8 bytes at a
//! time and mixes them with a 64×64→128-bit multiply.
//!
//! It has no random seed, so equal keys hash the same in every process. Hash partitioning
//! relies on that: workers must agree on which bucket a key belongs to.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// A `HashMap` that uses [`KeyHasher`].
pub type KeyMap<K, V> = HashMap<K, V, BuildHasherDefault<KeyHasher>>;

const SEED: u64 = 0x243f_6a88_85a3_08d3;
const MULTIPLIER: u64 = 0x9e37_79b9_7f4a_7c15;

#[derive(Debug, Clone, Copy)]
pub struct KeyHasher(u64);

impl Default for KeyHasher {
    fn default() -> Self {
        KeyHasher(SEED)
    }
}

/// Multiplies into 128 bits and folds the halves together, so every input bit affects
/// every output bit.
fn mix(value: u64, multiplier: u64) -> u64 {
    let product = u128::from(value) * u128::from(multiplier);
    (product as u64) ^ ((product >> 64) as u64)
}

impl Hasher for KeyHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.0 = mix(self.0 ^ u64::from_le_bytes(*word), MULTIPLIER);
        }
        if !rest.is_empty() {
            let mut word = [0u8; 8];
            word[..rest.len()].copy_from_slice(rest);
            self.0 = mix(self.0 ^ u64::from_le_bytes(word), MULTIPLIER);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = mix(self.0 ^ value, MULTIPLIER);
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }

    fn finish(&self) -> u64 {
        mix(self.0, SEED)
    }
}

/// The hash of one encoded key. The same in every process.
pub fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut hasher = KeyHasher::default();
    hasher.write_usize(bytes.len());
    hasher.write(bytes);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_bytes_hash_equal_and_lengths_matter() {
        assert_eq!(hash_bytes(b"ASIA"), hash_bytes(b"ASIA"));
        assert_ne!(hash_bytes(b"ASIA"), hash_bytes(b"EUROPE"));
        // Zero padding of the last word must not make these equal.
        assert_ne!(hash_bytes(&[0]), hash_bytes(&[0, 0]));
        assert_ne!(hash_bytes(&[]), hash_bytes(&[0]));
    }

    #[test]
    fn spreads_consecutive_integers_over_buckets() {
        // Encoded integer keys differ only in their low bytes; they must still spread out.
        let mut buckets = [0usize; 8];
        for key in 0..8000u64 {
            buckets[(hash_bytes(&key.to_be_bytes()) % 8) as usize] += 1;
        }
        assert!(
            buckets.iter().all(|&n| (800..1200).contains(&n)),
            "{buckets:?}"
        );
    }
}
