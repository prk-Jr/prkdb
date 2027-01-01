//! Hashing for the key index, whose keys clients choose.
//!
//! It is the standard library's hasher, SipHash with a random secret per map, so a client
//! cannot pick keys that collide. The one difference is that it does not hash the key's
//! length ahead of its bytes. `Hash` for a slice adds the length so that `("ab", "c")` and
//! `("a", "bc")` differ when several fields share a hasher. An index key is a single byte
//! string, there is nothing to run it into, and SipHash is itself defined over strings of
//! any length and mixes that length in when it finishes.

use std::collections::hash_map::{DefaultHasher, RandomState};
use std::hash::{BuildHasher, Hasher};

/// Builds hashers for maps keyed by one byte string (`Vec<u8>`, looked up by `[u8]`). Not
/// for any other key: the lengths and `usize` fields of a compound key would be left out.
#[derive(Clone, Default)]
pub(crate) struct ByteKeyState(RandomState);

impl BuildHasher for ByteKeyState {
    type Hasher = ByteKeyHasher;

    #[inline]
    fn build_hasher(&self) -> ByteKeyHasher {
        ByteKeyHasher(self.0.build_hasher())
    }
}

pub(crate) struct ByteKeyHasher(DefaultHasher);

impl Hasher for ByteKeyHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.0.write(bytes);
    }

    /// The length prefix, the only `usize` in the hash of a byte string.
    #[inline]
    fn write_usize(&mut self, _len: usize) {}

    #[inline]
    fn finish(&self) -> u64 {
        self.0.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn stored_and_borrowed_keys_hash_alike_and_as_siphash_of_the_bytes() {
        let state = ByteKeyState::default();
        for len in 0..70 {
            let key: Vec<u8> = (0..len).collect();
            let mut plain = state.0.build_hasher();
            plain.write(&key);
            assert_eq!(state.hash_one(&key), plain.finish(), "{len}");
            assert_eq!(state.hash_one(&key[..]), plain.finish(), "{len}");
        }
    }

    /// Keys that differ only in trailing zeros are the ones a missing length could confuse.
    #[test]
    fn keys_that_differ_only_in_length_hash_apart() {
        let state = ByteKeyState::default();
        let hashes: HashSet<u64> = (0..2_000)
            .map(|len| state.hash_one(vec![0u8; len]))
            .collect();
        assert_eq!(hashes.len(), 2_000);
    }

    #[test]
    fn each_map_has_its_own_secret() {
        let key = b"key".to_vec();
        let (a, b) = (ByteKeyState::default(), ByteKeyState::default());
        assert_ne!(a.hash_one(&key), b.hash_one(&key));
        assert_eq!(a.hash_one(&key), a.clone().hash_one(&key));
    }
}
