use std::collections::HashMap;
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

/// A safe doubly-linked LRU list backed by a slab (`Vec` of slots) with a free list of indices.
/// The front (`head`) is the most-recently-used end; the back (`tail`) is the least-recently-used
/// end that is evicted first. This replaces the previous raw-pointer intrusive list; it contains
/// no `unsafe` and no raw pointers, so `Cache` gets its `Send`/`Sync` for free.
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

    fn _testing_head_ref(&self) -> Option<&T> {
        self.head.and_then(|i| self.slots[i].data.as_ref())
    }
}

pub type CacheKey = [u8; 16];
pub type CacheID = u64;
// Each entry stores the cached value, the LRU handle keeping it ordered, and the byte `charge`
// accounted against the cache's capacity (mirroring C++ `LRUHandle::charge`).
type CacheEntry<T> = (T, LRUHandle<CacheKey>, usize);

/// Implementation of `ShardedLRUCache`.
/// Based on a HashMap; the elements are linked in order to support the LRU ordering.
///
/// The cache capacity is a BYTE budget: each entry is inserted with a `charge` (its byte size) and
/// the cache evicts least-recently-used entries while the summed `usage` exceeds `cap`. This
/// matches C++ LevelDB's `LRUCache` (`util/cache.cc`), where blocks are charged `block->size()`.
pub struct Cache<T> {
    // note: CacheKeys (Vec<u8>) are duplicated between list and map. If this turns out to be a
    // performance bottleneck, another layer of indirection™ can solve this by mapping the key
    // to a numeric handle that keys both list and map.
    list: LRUList<CacheKey>,
    map: HashMap<CacheKey, CacheEntry<T>>,
    // Byte budget for the cache. Eviction happens while `usage > cap`.
    cap: usize,
    // Sum of the charges of all currently-cached entries.
    usage: usize,
    id: u64,
}

// The LRU list is now a safe slab-backed structure (no raw pointers), so `Cache<T>` derives its
// `Send`/`Sync` automatically from its fields (a `HashMap` and a `Vec`-backed list). No `unsafe`
// impls are needed.

impl<T> Cache<T> {
    /// Creates a cache with the given capacity, expressed as a BYTE budget. The cache evicts the
    /// least-recently-used entries while the total charge of cached entries exceeds `capacity`.
    pub fn new(capacity: usize) -> Cache<T> {
        assert!(capacity > 0);
        Cache {
            list: LRUList::new(),
            map: HashMap::with_capacity(1024),
            cap: capacity,
            usage: 0,
            id: 0,
        }
    }

    /// Returns an ID that is unique for this cache and that can be used to partition the cache
    /// among several users.
    pub fn new_cache_id(&mut self) -> CacheID {
        self.id += 1;
        self.id
    }

    /// How many entries the cache currently contains.
    pub fn count(&self) -> usize {
        self.list.count()
    }

    /// The current byte usage of this cache (the sum of all entries' charges).
    pub fn usage(&self) -> usize {
        self.usage
    }

    /// The capacity of this cache, expressed as a BYTE budget.
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Insert a new element into the cache, charged `charge` bytes against the cache's capacity.
    ///
    /// After insertion, the least recently used elements are evicted while the cache's total byte
    /// usage exceeds its capacity (matching C++ `LRUCache::Insert`). Note that, as in C++, an entry
    /// whose charge by itself exceeds the capacity is still inserted; it then gets evicted by the
    /// next insert (it survives only as the single most-recently-used entry until then).
    pub fn insert(&mut self, key: &CacheKey, elem: T, charge: usize) {
        // If the key already exists, drop the old entry first so its charge is accounted correctly.
        if let Some((_, old_handle, old_charge)) = self.map.remove(key) {
            self.list.remove(old_handle);
            self.usage -= old_charge;
        }

        let lru_handle = self.list.insert(*key);
        self.map.insert(*key, (elem, lru_handle, charge));
        self.usage += charge;

        // Evict least-recently-used entries while over the byte budget. Keep at least one entry so
        // that an oversized single entry is still cached (matching C++ `lru_.next != &lru_`).
        while self.usage > self.cap && self.list.count() > 1 {
            if let Some(removed_key) = self.list.remove_last() {
                match self.map.remove(&removed_key) {
                    Some((_, _, removed_charge)) => self.usage -= removed_charge,
                    None => panic!("evicted key missing from map; bug!"),
                }
            } else {
                panic!("could not remove_last(); bug!");
            }
        }
    }

    /// Retrieve an element from the cache.
    /// If the element has been preempted from the cache in the meantime, this returns None.
    pub fn get<'a>(&'a mut self, key: &CacheKey) -> Option<&'a T> {
        match self.map.get(key) {
            None => None,
            Some((elem, lru_handle, _)) => {
                self.list.reinsert_front(lru_handle);
                Some(elem)
            }
        }
    }

    /// Remove an element from the cache (for invalidation).
    pub fn remove(&mut self, key: &CacheKey) -> Option<T> {
        match self.map.remove(key) {
            None => None,
            Some((elem, lru_handle, charge)) => {
                self.list.remove(lru_handle);
                self.usage -= charge;
                Some(elem)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::LRUList;
    use super::*;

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

        assert_eq!(cache.get(&h_123), Some(&123));
        assert_eq!(cache.get(&h_372), Some(&372));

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
        assert_eq!(cache.get(&h_521), Some(&521));
        assert_eq!(cache.get(&h_372), Some(&372));
        assert_eq!(cache.get(&h_899), Some(&899));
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
        assert_eq!(cache.get(&h_b), Some(&2));
        assert_eq!(cache.get(&h_c), Some(&3));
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
        assert_eq!(cache.get(&h_a), Some(&1));

        // Insert pushes usage to 120 > 100; h_b (LRU) is evicted, h_a survives.
        cache.insert(&h_c, 3, 40);
        assert!(cache.usage() <= cache.cap());
        assert_eq!(cache.get(&h_b), None);
        assert_eq!(cache.get(&h_a), Some(&1));
        assert_eq!(cache.get(&h_c), Some(&3));
    }

    #[test]
    fn test_blockcache_cache_oversized_entry() {
        // A single entry larger than the whole capacity is still inserted (matching C++), and
        // remains as the sole entry; it is evicted by the next insert.
        let mut cache = Cache::new(50);

        let h_big = make_key(1, 0, 0);
        let h_small = make_key(2, 0, 0);

        cache.insert(&h_big, 1, 200);
        assert_eq!(cache.count(), 1);
        assert_eq!(cache.get(&h_big), Some(&1));

        // Inserting a second entry evicts the oversized LRU entry.
        cache.insert(&h_small, 2, 10);
        assert_eq!(cache.get(&h_big), None);
        assert_eq!(cache.get(&h_small), Some(&2));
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

        assert_eq!(lru._testing_head_ref().copied().unwrap(), 244);

        lru.reinsert_front(&handle1);

        assert_eq!(lru._testing_head_ref().copied().unwrap(), 56);

        lru.reinsert_front(&handle3);

        assert_eq!(lru._testing_head_ref().copied().unwrap(), 244);

        lru.reinsert_front(&handle2);

        assert_eq!(lru._testing_head_ref().copied().unwrap(), 22);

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
            assert_eq!(lru._testing_head_ref().copied(), Some(i));
        });
    }

    // C++ CacheTest port. The C++ cache_test.cc harness uses a Deleter callback invoked when an
    // entry is evicted or overwritten, tracking (key, value) pairs into `deleted_keys_` /
    // `deleted_values_`. This Rust `Cache<T>` has no deleter callback: eviction/overwrite just
    // drops the stored `T`. We reproduce the same observability by making `T` a value type whose
    // `Drop` impl records itself into a shared log -- Insert-overwrite and LRU-eviction both drop
    // the old `T` in place (see `Cache::insert`), and `Cache::remove` returns the `T` to the
    // caller, who drops it by discarding the return value, exactly mirroring the C++ callback
    // firing points (overwrite, eviction, explicit Erase).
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

    struct CacheHarness {
        cache: Cache<TrackedValue>,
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
                TrackedValue {
                    key,
                    value,
                    log: self.log.clone(),
                },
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

    // C++: CacheTest.HitAndMiss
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

    // C++: CacheTest.Erase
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

    // C++: CacheTest.EntriesArePinned -- N/A. That test relies on Cache::Handle
    // objects that keep an entry alive (pinned) independently of the cache's own
    // LRU bookkeeping, even after the entry is logically overwritten/erased, until
    // every outstanding handle is Release()d. This Rust `Cache<T>` has no handle
    // type: `get` returns a borrow tied to `&mut self` and there is no way to keep
    // an old, overwritten/erased entry alive via an outstanding handle. Skipped.

    // C++: CacheTest.EvictionPolicy
    // Divergence: in C++, `Cache::Handle* h = cache_->Lookup(EncodeKey(300))` is
    // held for the whole loop, pinning entry 300 in the cache regardless of LRU
    // order (it survives purely because the handle is outstanding, not because
    // it's "frequently used"). This Rust `Cache<T>` has no handle type -- `get`
    // borrows tied to `&mut self` and cannot pin an entry past subsequent
    // operations (see EntriesArePinned note above) -- so entry 300, touched only
    // once and never again, is evicted by LRU order just like untouched entry
    // 200. Only entry 100 (looked up every iteration) survives. Assert the Rust
    // (capacity/LRU-only, no pinning) contract.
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

    // C++: CacheTest.UseExceedsCacheSize -- N/A. Relies on holding Cache::Handles
    // for every inserted entry so all of them remain reachable despite exceeding
    // capacity; this Rust cache has no handle type to pin entries past eviction.
    // Skipped (see EntriesArePinned note above).

    // C++: CacheTest.HeavyEntries
    #[test]
    fn test_cpp_port_cache_heavy_entries() {
        const CACHE_SIZE: i32 = 1000;
        let mut h = CacheHarness::new(CACHE_SIZE as usize);
        const LIGHT: i32 = 1;
        const HEAVY: i32 = 10;
        let mut added = 0;
        let mut index = 0;
        while added < 2 * CACHE_SIZE {
            let weight = if index & 1 != 0 { LIGHT } else { HEAVY };
            h.insert_charge(index, 1000 + index, weight as usize);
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

    // C++: CacheTest.NewId
    #[test]
    fn test_cpp_port_cache_new_id() {
        let mut cache = Cache::<i32>::new(1000);
        let a = cache.new_cache_id();
        let b = cache.new_cache_id();
        assert_ne!(a, b);
    }

    // C++: CacheTest.Prune -- N/A. This Rust `Cache` has no `Prune` method (an
    // operation that evicts all entries with no outstanding handle); since there
    // is also no handle-pinning concept here (see EntriesArePinned note), there is
    // nothing for Prune to distinguish. Skipped.

    // C++: CacheTest.ZeroSizeCache
    // Divergence: C++ NewLRUCache(0) is legal and simply evicts every entry
    // immediately (capacity 0 means nothing fits). This Rust `Cache::new` instead
    // enforces `capacity > 0` via assert, treating a zero-size cache as a
    // programmer error rather than a degenerate-but-legal configuration. Assert
    // the Rust contract (the constructor panics) instead of the C++ behavior.
    #[test]
    #[should_panic]
    fn test_cpp_port_cache_zero_size_cache() {
        let _cache = Cache::<i32>::new(0);
    }

    #[test]
    fn test_blockcache_lru_edge_cases() {
        let mut lru = LRUList::<usize>::new();

        let handle = lru.insert(3);

        lru.reinsert_front(&handle);
        assert_eq!(lru._testing_head_ref().copied(), Some(3));
        assert_eq!(lru.remove_last(), Some(3));
        assert_eq!(lru.remove_last(), None);
        assert_eq!(lru.remove_last(), None);
    }
}
