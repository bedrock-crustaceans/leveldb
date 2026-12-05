use rustc_hash::FxHashMap;
use std::hash::Hash;
use std::marker::PhantomData;

struct LRUHandle<T>(usize, PhantomData<T>);

struct LRUSlot<T> {
    data: Option<T>,
    prev: Option<usize>,
    next: Option<usize>,
}

struct LRUList<T> {
    slots: Vec<LRUSlot<T>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    count: usize,
}

#[allow(clippy::indexing_slicing)]
impl<T> LRUList<T> {
    fn new() -> LRUList<T> {
        LRUList {
            slots: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            count: 0,
        }
    }

    fn alloc(&mut self, data: T) -> usize {
        let slot = LRUSlot {
            data: Some(data),
            prev: None,
            next: None,
        };
        if let Some(i) = self.free.pop() {
            self.slots[i] = slot;
            i
        } else {
            self.slots.push(slot);
            self.slots.len() - 1
        }
    }

    fn unlink(&mut self, i: usize) {
        let prev = self.slots[i].prev;
        let next = self.slots[i].next;
        match prev {
            Some(p) => self.slots[p].next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.slots[n].prev = prev,
            None => self.tail = prev,
        }
    }

    fn link_front(&mut self, i: usize) {
        self.slots[i].prev = None;
        self.slots[i].next = self.head;
        match self.head {
            Some(h) => self.slots[h].prev = Some(i),
            None => self.tail = Some(i),
        }
        self.head = Some(i);
    }

    fn insert(&mut self, elem: T) -> LRUHandle<T> {
        let i = self.alloc(elem);
        self.link_front(i);
        self.count += 1;
        LRUHandle(i, PhantomData)
    }

    fn remove_last(&mut self) -> Option<T> {
        let i = self.tail?;
        self.unlink(i);
        let data = self.slots[i].data.take();
        self.free.push(i);
        self.count -= 1;
        data
    }

    #[allow(clippy::needless_pass_by_value)]
    fn remove(&mut self, node_handle: LRUHandle<T>) -> Option<T> {
        let i = node_handle.0;
        let d = self.slots.get_mut(i)?.data.take()?;
        self.unlink(i);
        self.free.push(i);
        self.count -= 1;
        Some(d)
    }

    fn reinsert_front(&mut self, node_handle: &LRUHandle<T>) {
        let i = node_handle.0;
        if self.head == Some(i) {
            return;
        }
        self.unlink(i);
        self.link_front(i);
    }

    fn count(&self) -> usize {
        self.count
    }

    #[cfg(test)]
    fn head_ref(&self) -> Option<&T> {
        self.head.and_then(|i| self.slots[i].data.as_ref())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Segment {
    Probation,
    Protected,
}

struct CacheEntry<K, T> {
    value: T,
    handle: LRUHandle<K>,
    charge: usize,
    segment: Segment,
}

/// A cache with a byte budget, like LevelDB's `LRUCache` (a single shard of its
/// `ShardedLRUCache`). Based on a `HashMap`; the elements are linked in order to support the
/// eviction ordering.
///
/// The cache capacity is a BYTE budget: each entry is inserted with a `charge` (its byte size) and
/// the cache evicts entries while the summed `usage` exceeds `cap`.
///
/// [`Cache::new`] is a plain LRU. [`Cache::segmented`] is a segmented LRU: new entries enter a
/// probation segment and a second hit promotes them to a protected segment limited to a fraction
/// of the capacity, so a one-pass scan only ever displaces other probation entries. Overflow of
/// the protected segment demotes its least recently used entries to the front of probation, and
/// eviction takes probation's least recently used entry first.
///
/// The cache has a single owner and needs `&mut self` for every operation that touches the
/// ordering.
pub struct Cache<K, T> {
    probation: LRUList<K>,
    protected: LRUList<K>,
    map: FxHashMap<K, CacheEntry<K, T>>,
    usage: usize,
    protected_usage: usize,
    cap: usize,
    protected_cap: usize,
}

const PROTECTED_PERCENT: usize = 80;

impl<K: Copy + Eq + Hash, T> Cache<K, T> {
    /// Creates a plain LRU cache with the given capacity, expressed as a BYTE budget. The cache
    /// evicts the least-recently-used entries while the total charge of cached entries exceeds
    /// `capacity`. A zero capacity disables caching: nothing is ever retained.
    pub fn new(capacity: usize) -> Cache<K, T> {
        Cache::with_protected(capacity, 0)
    }

    /// Creates a segmented LRU cache whose protected segment holds up to 80% of `capacity` bytes.
    pub fn segmented(capacity: usize) -> Cache<K, T> {
        Cache::with_protected(capacity, capacity / 100 * PROTECTED_PERCENT)
    }

    fn with_protected(capacity: usize, protected_cap: usize) -> Cache<K, T> {
        Cache {
            probation: LRUList::new(),
            protected: LRUList::new(),
            map: FxHashMap::with_capacity_and_hasher(1024, rustc_hash::FxBuildHasher),
            usage: 0,
            protected_usage: 0,
            cap: capacity,
            protected_cap,
        }
    }

    /// How many entries the cache currently contains.
    #[cfg(test)]
    pub fn count(&self) -> usize {
        self.probation.count() + self.protected.count()
    }

    /// The current byte usage of this cache (the sum of all entries' charges).
    pub fn usage(&self) -> usize {
        self.usage
    }

    /// The capacity of this cache, expressed as a BYTE budget.
    pub fn cap(&self) -> usize {
        self.cap
    }

    #[cfg(test)]
    fn protected_usage(&self) -> usize {
        self.protected_usage
    }

    /// Insert a new element into the cache, charged `charge` bytes against the cache's capacity.
    ///
    /// After insertion, elements are evicted while the cache's total byte usage exceeds its
    /// capacity. Note that an entry whose charge by itself exceeds the capacity is still
    /// inserted, unless the capacity is 0; it then gets evicted by the next insert (it survives
    /// only as the single entry until then).
    pub fn insert(&mut self, key: &K, elem: T, charge: usize) {
        self.insert_evicting(key, elem, charge, |_| {});
    }

    /// Like [`insert`](Cache::insert), calling `evicted` with the key of each entry it evicts.
    pub fn insert_evicting(&mut self, key: &K, elem: T, charge: usize, mut evicted: impl FnMut(K)) {
        if self.cap == 0 {
            return;
        }
        let key = *key;
        self.remove(&key);

        let handle = self.probation.insert(key);
        self.map.insert(
            key,
            CacheEntry {
                value: elem,
                handle,
                charge,
                segment: Segment::Probation,
            },
        );
        self.usage += charge;

        while self.usage > self.cap && self.probation.count() + self.protected.count() > 1 {
            let victim = if self.probation.count() > 0 {
                self.probation.remove_last()
            } else {
                self.protected.remove_last()
            };
            let Some(victim) = victim else {
                break;
            };
            let Some(entry) = self.map.remove(&victim) else {
                break;
            };
            self.usage -= entry.charge;
            if entry.segment == Segment::Protected {
                self.protected_usage -= entry.charge;
            }
            evicted(victim);
        }
    }

    /// Retrieve a copy of an element from the cache, marking it recently used. In a segmented
    /// cache a hit in probation promotes the element to the protected segment.
    /// If the element has been preempted from the cache in the meantime, this returns None.
    pub fn get(&mut self, key: &K) -> Option<T>
    where
        T: Clone,
    {
        let entry = self.map.get(key)?;
        let value = entry.value.clone();
        match entry.segment {
            Segment::Protected => self.protected.reinsert_front(&entry.handle),
            Segment::Probation if self.protected_cap == 0 => {
                self.probation.reinsert_front(&entry.handle);
            }
            Segment::Probation => self.promote(key),
        }
        Some(value)
    }

    /// Replaces the element of a resident key without changing the eviction order. Returns
    /// `false` and drops `elem` if the key is not resident.
    pub fn replace(&mut self, key: &K, elem: T) -> bool {
        match self.map.get_mut(key) {
            Some(entry) => {
                entry.value = elem;
                true
            }
            None => false,
        }
    }

    /// Retrieve a copy of an element without changing the eviction order.
    pub fn peek(&self, key: &K) -> Option<T>
    where
        T: Clone,
    {
        self.map.get(key).map(|entry| entry.value.clone())
    }

    fn promote(&mut self, key: &K) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let handle = std::mem::replace(&mut entry.handle, LRUHandle(usize::MAX, PhantomData));
        let Some(moved) = self.probation.remove(handle) else {
            debug_assert!(false, "a cache entry lost its list node");
            if let Some(lost) = self.map.remove(key) {
                self.usage -= lost.charge;
            }
            return;
        };
        entry.handle = self.protected.insert(moved);
        entry.segment = Segment::Protected;
        self.protected_usage += entry.charge;

        while self.protected_usage > self.protected_cap {
            let Some(demoted) = self.protected.remove_last() else {
                break;
            };
            let Some(entry) = self.map.get_mut(&demoted) else {
                break;
            };
            entry.handle = self.probation.insert(demoted);
            entry.segment = Segment::Probation;
            self.protected_usage -= entry.charge;
        }
    }

    pub fn remove(&mut self, key: &K) -> Option<T> {
        let entry = self.map.remove(key)?;
        match entry.segment {
            Segment::Probation => {
                self.probation.remove(entry.handle);
            }
            Segment::Protected => {
                self.protected.remove(entry.handle);
                self.protected_usage -= entry.charge;
            }
        }
        self.usage -= entry.charge;
        Some(entry.value)
    }
}

#[cfg(test)]
mod tests;
