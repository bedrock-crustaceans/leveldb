#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use std::sync::Arc;

/// A filter algorithm that lets reads skip blocks that cannot hold a key.
pub trait FilterPolicy: Send + Sync {
    /// The name of this policy. A table is only filtered by a policy with the name its filter
    /// block was built with, so change the name when the filter encoding changes incompatibly.
    fn name(&self) -> &'static str;
    /// Appends a filter for `keys` to `dst`, leaving existing bytes untouched. `keys` may contain
    /// duplicates.
    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>);
    /// Whether `key` may be in the set `filter` was built from. It must return true for every
    /// key of that set and should return false for most others.
    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool;
}

pub(crate) type SharedFilterPolicy = Arc<dyn FilterPolicy>;

const BLOOM_SEED: u32 = 0xbc9f_1d34;

const MAX_BLOOM_BITS: u32 = !7;

/// A filter policy that uses a bloom filter.
#[derive(Clone, Debug)]
pub struct BloomPolicy {
    bits_per_key: u32,
    k: u8,
}

impl BloomPolicy {
    /// Creates a policy with `bits_per_key` bits per key.
    #[must_use]
    pub fn new(bits_per_key: u32) -> BloomPolicy {
        let k = (bits_per_key.saturating_mul(69) / 100).clamp(1, 30);
        let k = u8::try_from(k).unwrap_or(30);

        BloomPolicy { bits_per_key, k }
    }

    #[allow(clippy::cast_possible_truncation)]
    fn bloom_hash(data: &[u8]) -> u32 {
        let m: u32 = 0xc6a4_a793;
        let r: u32 = 24;

        let mut h: u32 = BLOOM_SEED ^ (data.len() as u32).wrapping_mul(m);

        let (words, rest) = data.as_chunks::<4>();
        for &word in words {
            h = h.wrapping_add(u32::from_le_bytes(word));
            h = h.wrapping_mul(m);
            h ^= h >> 16;
        }

        if !rest.is_empty() {
            for (b, shift) in rest.iter().zip([0u32, 8, 16]) {
                h = h.wrapping_add(u32::from(*b) << shift);
            }

            h = h.wrapping_mul(m);
            h ^= h >> r;
        }
        h
    }
}

impl FilterPolicy for BloomPolicy {
    fn name(&self) -> &'static str {
        "leveldb.BuiltinBloomFilter2"
    }
    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        let wanted = keys.len().saturating_mul(self.bits_per_key as usize);
        let bits = u32::try_from(wanted)
            .map_or(MAX_BLOOM_BITS, |bits| bits.min(MAX_BLOOM_BITS))
            .max(64)
            .div_ceil(8)
            .saturating_mul(8);
        let bytes = bits as usize / 8;

        let start = dst.len();
        let end = start.saturating_add(bytes);
        dst.resize(end, 0);
        dst.push(self.k);
        let Some(filter) = dst.get_mut(start..end) else {
            return;
        };

        for key in keys {
            let mut h = Self::bloom_hash(key);
            let delta = h.rotate_left(15);
            for _ in 0..self.k {
                let Some(rem) = h.checked_rem(bits) else {
                    return;
                };
                let bitpos = rem as usize;
                if let Some(byte) = filter.get_mut(bitpos / 8) {
                    *byte |= 1 << (bitpos % 8);
                }
                h = h.wrapping_add(delta);
            }
        }
    }
    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        let Some((&k, filter_adj)) = filter.split_last().filter(|(_, bits)| !bits.is_empty())
        else {
            return false;
        };

        let Some(bits) = u32::try_from(filter_adj.len())
            .ok()
            .and_then(|bytes| bytes.checked_mul(8))
        else {
            return true;
        };

        if k > 30 {
            return true;
        }

        let mut h = Self::bloom_hash(key);
        let delta = h.rotate_left(15);
        for _ in 0..k {
            let Some(rem) = h.checked_rem(bits) else {
                return true;
            };
            let bitpos = rem as usize;
            let Some(byte) = filter_adj.get(bitpos / 8) else {
                return true;
            };
            if (byte & (1 << (bitpos % 8))) == 0 {
                return false;
            }
            h = h.wrapping_add(delta);
        }
        true
    }
}

/// A filter policy that wraps another and applies it to the user keys of internal keys.
#[derive(Clone)]
pub struct InternalFilterPolicy {
    user: SharedFilterPolicy,
}

impl InternalFilterPolicy {
    pub fn new(user: SharedFilterPolicy) -> InternalFilterPolicy {
        InternalFilterPolicy { user }
    }
}

impl FilterPolicy for InternalFilterPolicy {
    fn name(&self) -> &'static str {
        self.user.name()
    }

    fn create_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        let user_keys: Vec<&[u8]> = keys
            .iter()
            .filter_map(|key| key.get(..key.len().checked_sub(8)?))
            .collect();
        self.user.create_filter(&user_keys, dst);
    }

    fn key_may_match(&self, key: &[u8], filter: &[u8]) -> bool {
        match key.len().checked_sub(8).and_then(|len| key.get(..len)) {
            Some(user_key) => self.user.key_may_match(user_key, filter),
            None => true,
        }
    }
}

#[cfg(test)]
mod tests;
