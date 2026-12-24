#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use std::sync::Arc;

/// A filter algorithm that lets reads skip blocks that cannot hold a key. A policy chosen at run
/// time can be passed as an `Arc<dyn FilterPolicy>` or `Box<dyn FilterPolicy>`.
///
/// If the comparator treats different bytes as the same key, the policy must too, or reads miss
/// entries.
pub trait FilterPolicy: Send + Sync {
    /// The name of this policy. A table is only filtered by a policy with the name its filter
    /// block was built with, so change the name when the filter encoding changes incompatibly.
    fn name(&self) -> &str;
    /// Appends a filter for `keys` to `dst`, leaving existing bytes untouched. `keys` may contain
    /// duplicates.
    fn build_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>);
    /// Whether `key` may be in the set `filter` was built from. It must return true for every
    /// key of that set and should return false for most others.
    fn may_contain(&self, key: &[u8], filter: &[u8]) -> bool;
}

macro_rules! forward_filter_policy {
    ($($pointer:ident),*) => {$(
        impl<T: FilterPolicy + ?Sized> FilterPolicy for $pointer<T> {
            fn name(&self) -> &str {
                (**self).name()
            }

            fn build_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
                (**self).build_filter(keys, dst);
            }

            fn may_contain(&self, key: &[u8], filter: &[u8]) -> bool {
                (**self).may_contain(key, filter)
            }
        }
    )*};
}

forward_filter_policy!(Arc, Box);

pub(crate) type SharedFilterPolicy = Arc<dyn FilterPolicy>;

const BLOOM_SEED: u32 = 0xbc9f_1d34;
const BLOOM_MULTIPLIER: u32 = 0xc6a4_a793;
const MAX_BLOOM_BITS: u32 = !7;
const MIN_BLOOM_BITS: u32 = 64;
const MAX_PROBES: u8 = 30;
const MAX_BITS_PER_KEY: u32 = 100;

/// A filter policy that uses a bloom filter.
#[derive(Clone, Debug)]
pub struct BloomPolicy {
    bits_per_key: u32,
    probes: u8,
}

fn probe_bits(hash: u32, probes: u8, bits: u32) -> impl Iterator<Item = usize> {
    let delta = hash.rotate_left(15);
    std::iter::successors(Some(hash), move |h| Some(h.wrapping_add(delta)))
        .take(usize::from(probes))
        .filter_map(move |h| h.checked_rem(bits))
        .map(|bit| bit as usize)
}

impl BloomPolicy {
    /// Creates a policy with `bits_per_key` bits per key, at most 100.
    #[must_use]
    pub fn new(bits_per_key: u32) -> BloomPolicy {
        let bits_per_key = bits_per_key.min(MAX_BITS_PER_KEY);
        let wanted = bits_per_key.saturating_mul(69) / 100;
        let probes = u8::try_from(wanted.clamp(1, u32::from(MAX_PROBES))).unwrap_or(MAX_PROBES);
        BloomPolicy {
            bits_per_key,
            probes,
        }
    }

    #[allow(clippy::cast_possible_truncation)]
    fn bloom_hash(data: &[u8]) -> u32 {
        let seed = BLOOM_SEED ^ (data.len() as u32).wrapping_mul(BLOOM_MULTIPLIER);
        let (words, tail) = data.as_chunks::<4>();
        let mut hash = words.iter().fold(seed, |h, word| {
            let h = h
                .wrapping_add(u32::from_le_bytes(*word))
                .wrapping_mul(BLOOM_MULTIPLIER);
            h ^ (h >> 16)
        });
        if !tail.is_empty() {
            hash = tail
                .iter()
                .zip([0_u32, 8, 16])
                .fold(hash, |h, (&byte, shift)| {
                    h.wrapping_add(u32::from(byte) << shift)
                })
                .wrapping_mul(BLOOM_MULTIPLIER);
            hash ^= hash >> 24;
        }
        hash
    }

    fn filter_bits(&self, key_count: usize) -> u32 {
        let wanted = key_count.saturating_mul(self.bits_per_key as usize);
        let capped = u32::try_from(wanted).map_or(MAX_BLOOM_BITS, |bits| bits.min(MAX_BLOOM_BITS));
        capped.max(MIN_BLOOM_BITS).next_multiple_of(8)
    }
}

impl FilterPolicy for BloomPolicy {
    fn name(&self) -> &'static str {
        "leveldb.BuiltinBloomFilter2"
    }

    fn build_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        let bits = self.filter_bits(keys.len());
        let byte_len = (bits / 8) as usize;
        let start = dst.len();
        dst.resize(start.saturating_add(byte_len), 0);
        dst.push(self.probes);
        let Some((array, _)) = dst
            .get_mut(start..)
            .and_then(|tail| tail.split_at_mut_checked(byte_len))
        else {
            return;
        };
        for key in keys {
            for bit in probe_bits(BloomPolicy::bloom_hash(key), self.probes, bits) {
                if let Some(byte) = array.get_mut(bit / 8) {
                    *byte |= 1 << (bit % 8);
                }
            }
        }
    }

    fn may_contain(&self, key: &[u8], filter: &[u8]) -> bool {
        let Some((&probes, array)) = filter.split_last() else {
            return false;
        };
        if array.is_empty() {
            return false;
        }
        let Some(bits) = u32::try_from(array.len())
            .ok()
            .and_then(|len| len.checked_mul(8))
        else {
            return true;
        };
        if probes > MAX_PROBES {
            return true;
        }
        let mut hash = BloomPolicy::bloom_hash(key);
        let delta = hash.rotate_left(15);
        for _ in 0..probes {
            let Some(bit) = hash.checked_rem(bits) else {
                return true;
            };
            let bit = bit as usize;
            match array.get(bit / 8) {
                Some(byte) if byte & (1 << (bit % 8)) == 0 => return false,
                _ => {}
            }
            hash = hash.wrapping_add(delta);
        }
        true
    }
}

const INTERNAL_KEY_TAG_LEN: usize = 8;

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

fn user_part(internal_key: &[u8]) -> Option<&[u8]> {
    let (user, _) = internal_key.split_last_chunk::<INTERNAL_KEY_TAG_LEN>()?;
    Some(user)
}

impl FilterPolicy for InternalFilterPolicy {
    fn name(&self) -> &str {
        self.user.name()
    }

    fn build_filter(&self, keys: &[&[u8]], dst: &mut Vec<u8>) {
        let user_keys: Vec<&[u8]> = keys.iter().filter_map(|key| user_part(key)).collect();
        self.user.build_filter(&user_keys, dst);
    }

    fn may_contain(&self, key: &[u8], filter: &[u8]) -> bool {
        user_part(key).is_none_or(|user| self.user.may_contain(user, filter))
    }
}

#[cfg(test)]
mod tests;
