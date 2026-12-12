use lru::LruCache;
use rustc_hash::FxBuildHasher;
use std::hash::Hash;

const PROTECTED_PERCENT: usize = 80;

struct Entry<T> {
    value: T,
    charge: usize,
}

type Segment<K, T> = LruCache<K, Entry<T>, FxBuildHasher>;

fn new_segment<K: Hash + Eq, T>() -> Segment<K, T> {
    LruCache::unbounded_with_hasher(FxBuildHasher)
}

/// An LRU cache with a byte budget. Each entry is inserted with a `charge` in bytes, and entries
/// are evicted while the total charge exceeds the capacity.
///
/// [`Cache::new`] is a plain LRU. [`Cache::segmented`] is a segmented LRU: new entries enter a
/// probation segment and a second hit promotes them to a protected segment, so a one-pass scan
/// only displaces other probation entries.
///
/// The cache has a single owner. Operations that touch the ordering take `&mut self`.
pub struct Cache<K: Hash + Eq, T> {
    probation: Segment<K, T>,
    protected: Segment<K, T>,
    usage: usize,
    protected_usage: usize,
    cap: usize,
    protected_cap: usize,
}

impl<K: Copy + Eq + Hash, T> Cache<K, T> {
    /// Creates a plain LRU cache with a byte budget of `capacity`. A capacity of 0 retains
    /// nothing.
    pub fn new(capacity: usize) -> Cache<K, T> {
        Cache::with_protected(capacity, 0)
    }

    /// Creates a segmented LRU cache whose protected segment may hold 80% of `capacity`.
    pub fn segmented(capacity: usize) -> Cache<K, T> {
        Cache::with_protected(capacity, capacity / 100 * PROTECTED_PERCENT)
    }

    fn with_protected(cap: usize, protected_cap: usize) -> Cache<K, T> {
        Cache {
            probation: new_segment(),
            protected: new_segment(),
            usage: 0,
            protected_usage: 0,
            cap,
            protected_cap,
        }
    }

    /// The number of entries.
    pub fn count(&self) -> usize {
        self.probation.len() + self.protected.len()
    }

    /// The total charge of all entries.
    pub fn usage(&self) -> usize {
        self.usage
    }

    /// The byte budget.
    pub fn cap(&self) -> usize {
        self.cap
    }

    #[cfg(test)]
    fn protected_usage(&self) -> usize {
        self.protected_usage
    }

    /// Inserts an element charged `charge` bytes, then evicts entries while usage exceeds the
    /// capacity. An entry larger than the capacity is still inserted, unless the capacity is 0,
    /// and is evicted by the next insert.
    pub fn insert(&mut self, key: &K, elem: T, charge: usize) {
        self.insert_evicting(key, elem, charge, |_| {});
    }

    /// Like [`insert`](Cache::insert), and calls `evicted` with the key of each evicted entry.
    pub fn insert_evicting(&mut self, key: &K, elem: T, charge: usize, mut evicted: impl FnMut(K)) {
        if self.cap == 0 {
            return;
        }
        self.remove(key);
        self.probation.put(
            *key,
            Entry {
                value: elem,
                charge,
            },
        );
        self.usage = self.usage.saturating_add(charge);

        while self.usage > self.cap && self.count() > 1 {
            let Some((victim, entry)) = self.evict_coldest() else {
                break;
            };
            self.usage = self.usage.saturating_sub(entry.charge);
            evicted(victim);
        }
    }

    fn evict_coldest(&mut self) -> Option<(K, Entry<T>)> {
        if let Some(found) = self.probation.pop_lru() {
            return Some(found);
        }
        let (key, entry) = self.protected.pop_lru()?;
        self.protected_usage = self.protected_usage.saturating_sub(entry.charge);
        Some((key, entry))
    }

    /// Returns a copy of an element and marks it recently used. In a segmented cache a hit in
    /// probation promotes the element. Returns `None` if the key is not cached.
    pub fn get(&mut self, key: &K) -> Option<T>
    where
        T: Clone,
    {
        if self.protected_cap == 0 {
            return self.probation.get(key).map(|e| e.value.clone());
        }
        if let Some(entry) = self.protected.get(key) {
            return Some(entry.value.clone());
        }
        let (key, entry) = self.probation.pop_entry(key)?;
        let value = entry.value.clone();
        self.protected_usage = self.protected_usage.saturating_add(entry.charge);
        self.protected.put(key, entry);
        self.demote_overflow();
        Some(value)
    }

    fn demote_overflow(&mut self) {
        while self.protected_usage > self.protected_cap {
            let Some((key, entry)) = self.protected.pop_lru() else {
                break;
            };
            self.protected_usage = self.protected_usage.saturating_sub(entry.charge);
            self.probation.put(key, entry);
        }
    }

    /// Replaces the element of a resident key without changing the eviction order. Returns
    /// `false` and drops `elem` if the key is not resident.
    pub fn replace(&mut self, key: &K, elem: T) -> bool {
        let slot = match self.probation.peek_mut(key) {
            Some(entry) => Some(entry),
            None => self.protected.peek_mut(key),
        };
        slot.map(|entry| entry.value = elem).is_some()
    }

    /// Returns a copy of an element without changing the eviction order.
    pub fn peek(&self, key: &K) -> Option<T>
    where
        T: Clone,
    {
        let entry = self
            .probation
            .peek(key)
            .or_else(|| self.protected.peek(key))?;
        Some(entry.value.clone())
    }

    /// Removes an entry and returns its element.
    pub fn remove(&mut self, key: &K) -> Option<T> {
        let entry = if let Some(entry) = self.probation.pop(key) {
            entry
        } else {
            let entry = self.protected.pop(key)?;
            self.protected_usage = self.protected_usage.saturating_sub(entry.charge);
            entry
        };
        self.usage = self.usage.saturating_sub(entry.charge);
        Some(entry.value)
    }
}

#[cfg(test)]
mod tests;
