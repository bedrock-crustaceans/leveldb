use rustc_hash::FxHashMap;
use std::hash::Hash;
use std::marker::PhantomData;

// No clone, no copy! That asserts that an LRUHandle exists only once. It is an index into the
// list's backing slab; a handle must only be used with the list it was obtained from, and only
// until the corresponding node is removed (after which the slot may be reused).
struct LRUHandle<T>(usize, PhantomData<T>);

/// A slot in the slab backing an `LRUList`. When part of the free list, `data` is `None` and the
/// links are irrelevant. `prev` points toward the front (most-recently-used) end, `next` toward the
/// back (least-recently-used) end.
struct LRUSlot<T> {
    data: Option<T>,
    prev: Option<usize>,
    next: Option<usize>,
}

/// A doubly-linked LRU list backed by a slab (`Vec` of slots) with a free list of indices.
/// The front (`head`) is the most-recently-used end; the back (`tail`) is the least-recently-used
/// end that is evicted first. Contains no raw pointers.
struct LRUList<T> {
    slots: Vec<LRUSlot<T>>,
    // Indices of free (reusable) slots.
    free: Vec<usize>,
    // Front = most recently used, back = least recently used.
    head: Option<usize>,
    tail: Option<usize>,
    count: usize,
}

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

    /// Allocates a slot (reusing a free one if available) holding `data`, with null links.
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

    /// Unlinks the node at index `i` from the list without freeing its slot or touching `count`.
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

    /// Links the (already-allocated, currently-unlinked) node at index `i` at the front.
    fn link_front(&mut self, i: usize) {
        self.slots[i].prev = None;
        self.slots[i].next = self.head;
        match self.head {
            Some(h) => self.slots[h].prev = Some(i),
            None => self.tail = Some(i),
        }
        self.head = Some(i);
    }

    /// Inserts a new element at the front (most-recently-used end).
    fn insert(&mut self, elem: T) -> LRUHandle<T> {
        let i = self.alloc(elem);
        self.link_front(i);
        self.count += 1;
        LRUHandle(i, PhantomData)
    }

    /// Removes and returns the least-recently-used element (the back of the list).
    fn remove_last(&mut self) -> Option<T> {
        let i = self.tail?;
        self.unlink(i);
        let data = self.slots[i].data.take();
        self.free.push(i);
        self.count -= 1;
        data
    }

    // Taking the handle by value retires it: handles are neither `Clone` nor `Copy`, so it cannot
    // be used again once its slot is freed and possibly reused.
    #[allow(clippy::needless_pass_by_value)]
    fn remove(&mut self, node_handle: LRUHandle<T>) -> T {
        let i = node_handle.0;
        self.unlink(i);
        let d = self.slots[i].data.take().unwrap();
        self.free.push(i);
        self.count -= 1;
        d
    }

    /// Reinserts the referenced node at the front (marks it most-recently-used).
    fn reinsert_front(&mut self, node_handle: &LRUHandle<T>) {
        let i = node_handle.0;
        // Already at the front: nothing to do.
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
                panic!("could not remove_last(); bug!");
            };
            let Some(entry) = self.map.remove(&victim) else {
                panic!("evicted key missing from map; bug!");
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
        let moved = self.probation.remove(handle);
        entry.handle = self.protected.insert(moved);
        entry.segment = Segment::Protected;
        self.protected_usage += entry.charge;

        while self.protected_usage > self.protected_cap {
            let Some(demoted) = self.protected.remove_last() else {
                break;
            };
            let Some(entry) = self.map.get_mut(&demoted) else {
                panic!("demoted key missing from map; bug!");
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
mod tests {
    use super::LRUList;
    use super::*;

    type CacheKey = [u8; 16];

    fn make_key(a: u8, b: u8, c: u8) -> CacheKey {
        [a, b, c, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
    }

    #[test]
    fn test_blockcache_cache_add_rm() {
        // Large byte budget so nothing is evicted; each entry charged 1 byte.
        let mut cache = Cache::new(128);

        let h_123 = make_key(1, 2, 3);
        let h_521 = make_key(1, 2, 4);
        let h_372 = make_key(3, 4, 5);
        let h_332 = make_key(6, 3, 1);
        let h_899 = make_key(8, 2, 1);

        cache.insert(&h_123, 123, 1);
        cache.insert(&h_332, 332, 1);
        cache.insert(&h_521, 521, 1);
        cache.insert(&h_372, 372, 1);
        cache.insert(&h_899, 899, 1);

        assert_eq!(cache.count(), 5);
        assert_eq!(cache.usage(), 5);

        assert_eq!(cache.get(&h_123), Some(123));
        assert_eq!(cache.get(&h_372), Some(372));

        assert_eq!(cache.remove(&h_521), Some(521));
        assert_eq!(cache.get(&h_521), None);
        assert_eq!(cache.remove(&h_521), None);

        assert_eq!(cache.count(), 4);
        assert_eq!(cache.usage(), 4);
    }

    #[test]
    fn test_blockcache_cache_capacity() {
        // Capacity of 3 bytes; each entry charged 1 byte, so 3 entries fit.
        let mut cache = Cache::new(3);

        let h_123 = make_key(1, 2, 3);
        let h_521 = make_key(1, 2, 4);
        let h_372 = make_key(3, 4, 5);
        let h_332 = make_key(6, 3, 1);
        let h_899 = make_key(8, 2, 1);

        cache.insert(&h_123, 123, 1);
        cache.insert(&h_332, 332, 1);
        cache.insert(&h_521, 521, 1);
        cache.insert(&h_372, 372, 1);
        cache.insert(&h_899, 899, 1);

        assert_eq!(cache.count(), 3);
        assert!(cache.usage() <= cache.cap());

        assert_eq!(cache.get(&h_123), None);
        assert_eq!(cache.get(&h_332), None);
        assert_eq!(cache.get(&h_521), Some(521));
        assert_eq!(cache.get(&h_372), Some(372));
        assert_eq!(cache.get(&h_899), Some(899));
    }

    #[test]
    fn test_blockcache_cache_byte_budget() {
        // Capacity is a BYTE budget, not an entry count. With a 100-byte budget and entries of
        // varying charges, the cache must evict by bytes down to <= capacity.
        let mut cache = Cache::new(100);

        let h_a = make_key(1, 0, 0);
        let h_b = make_key(2, 0, 0);
        let h_c = make_key(3, 0, 0);

        // 40 + 40 = 80 bytes, both fit.
        cache.insert(&h_a, 1, 40);
        cache.insert(&h_b, 2, 40);
        assert_eq!(cache.count(), 2);
        assert_eq!(cache.usage(), 80);

        // Inserting another 40 bytes -> 120 > 100, so the LRU entry (h_a) is evicted.
        cache.insert(&h_c, 3, 40);
        assert!(cache.usage() <= cache.cap());
        assert_eq!(cache.usage(), 80);
        assert_eq!(cache.count(), 2);
        assert_eq!(cache.get(&h_a), None); // evicted
        assert_eq!(cache.get(&h_b), Some(2));
        assert_eq!(cache.get(&h_c), Some(3));
    }

    #[test]
    fn test_blockcache_cache_byte_budget_lru_order() {
        // The most-recently-used entry must survive eviction.
        let mut cache = Cache::new(100);

        let h_a = make_key(1, 0, 0);
        let h_b = make_key(2, 0, 0);
        let h_c = make_key(3, 0, 0);

        cache.insert(&h_a, 1, 40);
        cache.insert(&h_b, 2, 40);
        // Touch h_a so it becomes most-recently-used; h_b is now the LRU.
        assert_eq!(cache.get(&h_a), Some(1));

        // Insert pushes usage to 120 > 100; h_b (LRU) is evicted, h_a survives.
        cache.insert(&h_c, 3, 40);
        assert!(cache.usage() <= cache.cap());
        assert_eq!(cache.get(&h_b), None);
        assert_eq!(cache.get(&h_a), Some(1));
        assert_eq!(cache.get(&h_c), Some(3));
    }

    #[test]
    fn test_blockcache_cache_oversized_entry() {
        // A single entry larger than the whole capacity is still inserted, and remains as the
        // sole entry; it is evicted by the next insert.
        let mut cache = Cache::new(50);

        let h_big = make_key(1, 0, 0);
        let h_small = make_key(2, 0, 0);

        cache.insert(&h_big, 1, 200);
        assert_eq!(cache.count(), 1);
        assert_eq!(cache.get(&h_big), Some(1));

        // Inserting a second entry evicts the oversized LRU entry.
        cache.insert(&h_small, 2, 10);
        assert_eq!(cache.get(&h_big), None);
        assert_eq!(cache.get(&h_small), Some(2));
        assert_eq!(cache.usage(), 10);
    }

    #[test]
    fn test_blockcache_lru_remove() {
        let mut lru = LRUList::<usize>::new();

        let h_56 = lru.insert(56);
        lru.insert(22);
        lru.insert(223);
        let h_244 = lru.insert(244);
        lru.insert(1111);
        let h_12 = lru.insert(12);

        assert_eq!(lru.count(), 6);
        assert_eq!(244, lru.remove(h_244));
        assert_eq!(lru.count(), 5);
        assert_eq!(12, lru.remove(h_12));
        assert_eq!(lru.count(), 4);
        assert_eq!(56, lru.remove(h_56));
        assert_eq!(lru.count(), 3);
    }

    #[test]
    fn test_blockcache_lru_1() {
        let mut lru = LRUList::<usize>::new();

        lru.insert(56);
        lru.insert(22);
        lru.insert(244);
        lru.insert(12);

        assert_eq!(lru.count(), 4);

        assert_eq!(Some(56), lru.remove_last());
        assert_eq!(Some(22), lru.remove_last());
        assert_eq!(Some(244), lru.remove_last());

        assert_eq!(lru.count(), 1);

        assert_eq!(Some(12), lru.remove_last());

        assert_eq!(lru.count(), 0);

        assert_eq!(None, lru.remove_last());
    }

    #[test]
    fn test_blockcache_lru_reinsert() {
        let mut lru = LRUList::<usize>::new();

        let handle1 = lru.insert(56);
        let handle2 = lru.insert(22);
        let handle3 = lru.insert(244);

        assert_eq!(lru.head_ref().copied().unwrap(), 244);

        lru.reinsert_front(&handle1);

        assert_eq!(lru.head_ref().copied().unwrap(), 56);

        lru.reinsert_front(&handle3);

        assert_eq!(lru.head_ref().copied().unwrap(), 244);

        lru.reinsert_front(&handle2);

        assert_eq!(lru.head_ref().copied().unwrap(), 22);

        assert_eq!(lru.remove_last(), Some(56));
        assert_eq!(lru.remove_last(), Some(244));
        assert_eq!(lru.remove_last(), Some(22));
    }

    #[test]
    fn test_blockcache_lru_reinsert_2() {
        let mut lru = LRUList::<usize>::new();

        let handles = [
            lru.insert(0),
            lru.insert(1),
            lru.insert(2),
            lru.insert(3),
            lru.insert(4),
            lru.insert(5),
            lru.insert(6),
            lru.insert(7),
            lru.insert(8),
        ];

        (0..9).for_each(|i| {
            lru.reinsert_front(&handles[i]);
            assert_eq!(lru.head_ref().copied(), Some(i));
        });
    }

    // This `Cache` has no deleter-callback mechanism: eviction/overwrite just drops the stored
    // `T`. The tests below reproduce the same observability by making `T` a value whose `Drop`
    // impl records itself into a shared log -- insert-overwrite and LRU-eviction both drop the old
    // `T` in place (see `Cache::insert`), and `Cache::remove` returns the `T` to the caller, who
    // drops it by discarding the return value.
    use std::cell::RefCell;
    use std::rc::Rc;

    #[derive(Clone)]
    struct DeleteLog(Rc<RefCell<Vec<(i32, i32)>>>);

    impl DeleteLog {
        fn new() -> DeleteLog {
            DeleteLog(Rc::new(RefCell::new(vec![])))
        }
        fn keys(&self) -> Vec<i32> {
            self.0.borrow().iter().map(|(k, _)| *k).collect()
        }
        fn values(&self) -> Vec<i32> {
            self.0.borrow().iter().map(|(_, v)| *v).collect()
        }
        fn len(&self) -> usize {
            self.0.borrow().len()
        }
    }

    struct TrackedValue {
        key: i32,
        value: i32,
        log: DeleteLog,
    }

    impl Drop for TrackedValue {
        fn drop(&mut self) {
            self.log.0.borrow_mut().push((self.key, self.value));
        }
    }

    fn encode_key(k: i32) -> CacheKey {
        let mut buf = [0u8; 16];
        buf[0..4].copy_from_slice(&k.to_le_bytes());
        buf
    }

    // The values are shared so that `get`, which returns a copy, does not drop a `TrackedValue`.
    struct CacheHarness {
        cache: Cache<CacheKey, Rc<TrackedValue>>,
        log: DeleteLog,
    }

    impl CacheHarness {
        fn new(cap: usize) -> CacheHarness {
            CacheHarness {
                cache: Cache::new(cap),
                log: DeleteLog::new(),
            }
        }

        fn insert(&mut self, key: i32, value: i32) {
            self.insert_charge(key, value, 1);
        }

        fn insert_charge(&mut self, key: i32, value: i32, charge: usize) {
            self.cache.insert(
                &encode_key(key),
                Rc::new(TrackedValue {
                    key,
                    value,
                    log: self.log.clone(),
                }),
                charge,
            );
        }

        fn lookup(&mut self, key: i32) -> i32 {
            match self.cache.get(&encode_key(key)) {
                Some(v) => v.value,
                None => -1,
            }
        }

        fn erase(&mut self, key: i32) {
            self.cache.remove(&encode_key(key));
        }
    }

    #[test]
    fn test_cpp_port_cache_hit_and_miss() {
        let mut h = CacheHarness::new(1000);

        assert_eq!(-1, h.lookup(100));

        h.insert(100, 101);
        assert_eq!(101, h.lookup(100));
        assert_eq!(-1, h.lookup(200));
        assert_eq!(-1, h.lookup(300));

        h.insert(200, 201);
        assert_eq!(101, h.lookup(100));
        assert_eq!(201, h.lookup(200));
        assert_eq!(-1, h.lookup(300));

        h.insert(100, 102);
        assert_eq!(102, h.lookup(100));
        assert_eq!(201, h.lookup(200));
        assert_eq!(-1, h.lookup(300));

        assert_eq!(1, h.log.len());
        assert_eq!(100, h.log.keys()[0]);
        assert_eq!(101, h.log.values()[0]);
    }

    #[test]
    fn test_cpp_port_cache_erase() {
        let mut h = CacheHarness::new(1000);

        h.erase(200);
        assert_eq!(0, h.log.len());

        h.insert(100, 101);
        h.insert(200, 201);
        h.erase(100);
        assert_eq!(-1, h.lookup(100));
        assert_eq!(201, h.lookup(200));
        assert_eq!(1, h.log.len());
        assert_eq!(100, h.log.keys()[0]);
        assert_eq!(101, h.log.values()[0]);

        h.erase(100);
        assert_eq!(-1, h.lookup(100));
        assert_eq!(201, h.lookup(200));
        assert_eq!(1, h.log.len());
    }

    // This `Cache` has no handle type that can pin an entry independently of
    // LRU bookkeeping: `get` returns a copy of the value, and there is no
    // way to keep an old, overwritten/erased entry alive via an outstanding
    // handle. There is therefore no pinning behavior to test.

    // Entry 300, touched only once and never again, is evicted by LRU order just
    // like untouched entry 200, since there is no handle-pinning mechanism to keep
    // it artificially alive. Only entry 100 (looked up every iteration) survives.
    #[test]
    fn test_cpp_port_cache_eviction_policy() {
        const CACHE_SIZE: i32 = 1000;
        let mut h = CacheHarness::new(CACHE_SIZE as usize);

        h.insert(100, 101);
        h.insert(200, 201);
        h.insert(300, 301);

        // Frequently used entry must be kept around.
        for i in 0..(CACHE_SIZE + 100) {
            h.insert(1000 + i, 2000 + i);
            assert_eq!(2000 + i, h.lookup(1000 + i));
            assert_eq!(101, h.lookup(100));
        }
        assert_eq!(101, h.lookup(100));
        assert_eq!(-1, h.lookup(200));
        assert_eq!(-1, h.lookup(300)); // no pinning support: 300 is evicted too
    }

    // No handle type exists to pin entries past eviction, so there is no case
    // where holding references to every inserted entry keeps them all reachable
    // despite exceeding capacity.

    #[test]
    fn test_cpp_port_cache_heavy_entries() {
        const CACHE_SIZE: usize = 1000;
        const LIGHT: usize = 1;
        const HEAVY: usize = 10;
        let mut h = CacheHarness::new(CACHE_SIZE);
        let mut added = 0;
        let mut index = 0;
        while added < 2 * CACHE_SIZE {
            let weight = if index & 1 != 0 { LIGHT } else { HEAVY };
            h.insert_charge(index, 1000 + index, weight);
            added += weight;
            index += 1;
        }

        let mut cached_weight = 0;
        for i in 0..index {
            let weight = if i & 1 != 0 { LIGHT } else { HEAVY };
            let r = h.lookup(i);
            if r >= 0 {
                cached_weight += weight;
                assert_eq!(1000 + i, r);
            }
        }
        assert!(cached_weight <= CACHE_SIZE + CACHE_SIZE / 10);
    }

    // There is no `Prune` operation (evicting all entries with no outstanding
    // handle) since there is no handle-pinning concept here to make such an
    // operation meaningful.

    #[test]
    fn test_cpp_port_cache_zero_size_cache() {
        let mut cache = Cache::new(0);
        let k = make_key(1, 0, 0);
        cache.insert(&k, 100, 1);
        assert_eq!(cache.get(&k), None);
        assert_eq!(cache.count(), 0);
        assert_eq!(cache.usage(), 0);
    }

    #[test]
    fn test_blockcache_lru_edge_cases() {
        let mut lru = LRUList::<usize>::new();

        let handle = lru.insert(3);

        lru.reinsert_front(&handle);
        assert_eq!(lru.head_ref().copied(), Some(3));
        assert_eq!(lru.remove_last(), Some(3));
        assert_eq!(lru.remove_last(), None);
        assert_eq!(lru.remove_last(), None);
    }

    #[test]
    fn test_segmented_hot_set_survives_scan() {
        let mut cache = Cache::segmented(100);
        for k in 0..10u8 {
            cache.insert(&make_key(k, 0, 0), k, 5);
        }
        for k in 0..10u8 {
            assert_eq!(cache.get(&make_key(k, 0, 0)), Some(k));
        }
        for i in 0..1000u32 {
            let [lo, hi, ..] = i.to_le_bytes();
            let key = make_key(100, lo, hi);
            cache.insert(&key, 0, 5);
            if i % 50 == 0 {
                for k in 0..10u8 {
                    assert_eq!(cache.get(&make_key(k, 0, 0)), Some(k));
                }
            }
        }
        for k in 0..10u8 {
            assert_eq!(cache.get(&make_key(k, 0, 0)), Some(k));
        }
        assert!(cache.usage() <= cache.cap());
    }

    #[test]
    fn test_plain_lru_hot_set_lost_to_scan() {
        let mut cache = Cache::new(100);
        for k in 0..10u8 {
            cache.insert(&make_key(k, 0, 0), k, 5);
            cache.get(&make_key(k, 0, 0));
        }
        for i in 0..30u8 {
            cache.insert(&make_key(100, i, 0), 0, 5);
        }
        assert_eq!(cache.get(&make_key(0, 0, 0)), None);
    }

    #[test]
    fn test_segmented_promotion_and_demotion() {
        let mut cache = Cache::segmented(100);
        let a = make_key(1, 0, 0);
        let b = make_key(2, 0, 0);
        cache.insert(&a, 1, 50);
        cache.insert(&b, 2, 50);
        assert_eq!(cache.protected_usage(), 0);
        assert_eq!(cache.get(&a), Some(1));
        assert_eq!(cache.protected_usage(), 50);
        assert_eq!(cache.get(&b), Some(2));
        assert_eq!(cache.protected_usage(), 50);
        assert_eq!(cache.count(), 2);
        assert_eq!(cache.usage(), 100);
    }

    #[test]
    fn test_segmented_demoted_entry_is_evicted_after_probation() {
        let mut cache = Cache::segmented(100);
        let [a, b, c, d] = [1, 2, 3, 4].map(|n| make_key(n, 0, 0));
        for (key, value) in [(a, 1), (b, 2), (c, 3)] {
            cache.insert(&key, value, 30);
            cache.get(&key);
        }
        assert_eq!(cache.protected_usage(), 60);
        assert_eq!(cache.usage(), 90);
        cache.insert(&d, 4, 30);
        assert_eq!(cache.peek(&a), None);
        assert_eq!(cache.peek(&b), Some(2));
        assert_eq!(cache.peek(&c), Some(3));
        assert_eq!(cache.peek(&d), Some(4));
    }

    #[test]
    fn test_peek_does_not_promote() {
        let mut cache = Cache::segmented(100);
        let a = make_key(1, 0, 0);
        cache.insert(&a, 1, 10);
        assert_eq!(cache.peek(&a), Some(1));
        assert_eq!(cache.protected_usage(), 0);
    }

    #[test]
    fn test_segmented_remove_and_reinsert() {
        let mut cache = Cache::segmented(100);
        let a = make_key(1, 0, 0);
        cache.insert(&a, 1, 10);
        cache.get(&a);
        assert_eq!(cache.protected_usage(), 10);
        assert_eq!(cache.remove(&a), Some(1));
        assert_eq!(cache.protected_usage(), 0);
        assert_eq!(cache.usage(), 0);
        cache.insert(&a, 2, 10);
        cache.get(&a);
        cache.insert(&a, 3, 20);
        assert_eq!(cache.protected_usage(), 0);
        assert_eq!(cache.usage(), 20);
        assert_eq!(cache.count(), 1);
        assert_eq!(cache.get(&a), Some(3));
    }

    #[test]
    fn test_segmented_zero_capacity_and_oversized() {
        let mut zero = Cache::segmented(0);
        zero.insert(&make_key(1, 0, 0), 1, 1);
        assert_eq!(zero.get(&make_key(1, 0, 0)), None);
        assert_eq!(zero.count(), 0);

        let mut cache = Cache::segmented(50);
        let big = make_key(1, 0, 0);
        cache.insert(&big, 1, 200);
        assert_eq!(cache.get(&big), Some(1));
        cache.insert(&make_key(2, 0, 0), 2, 10);
        assert_eq!(cache.get(&big), None);
        assert_eq!(cache.usage(), 10);
    }

    #[test]
    fn test_insert_evicting_reports_the_least_recently_used_key() {
        let mut cache: Cache<u64, ()> = Cache::new(2);
        let mut evicted = Vec::new();
        cache.insert_evicting(&1, (), 1, |k| evicted.push(k));
        cache.insert_evicting(&2, (), 1, |k| evicted.push(k));
        assert!(cache.get(&1).is_some());
        cache.insert_evicting(&3, (), 1, |k| evicted.push(k));
        assert_eq!(evicted, vec![2]);
    }
}
