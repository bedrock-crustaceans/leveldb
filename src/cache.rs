use std::collections::HashMap;
use std::mem::swap;

// No clone, no copy! That asserts that an LRUHandle exists only once.
struct LRUHandle<T>(*mut LRUNode<T>);

struct LRUNode<T> {
    next: Option<Box<LRUNode<T>>>, // None in the list's last node
    prev: Option<*mut LRUNode<T>>,
    data: Option<T>, // if None, then we have reached the head node
}

struct LRUList<T> {
    head: LRUNode<T>,
    count: usize,
}

/// This is likely unstable; more investigation is needed into correct behavior!
impl<T> LRUList<T> {
    fn new() -> LRUList<T> {
        LRUList {
            head: LRUNode {
                data: None,
                next: None,
                prev: None,
            },
            count: 0,
        }
    }

    /// Inserts new element at front (least recently used element)
    fn insert(&mut self, elem: T) -> LRUHandle<T> {
        self.count += 1;
        // Not first element
        if self.head.next.is_some() {
            let mut new = Box::new(LRUNode {
                data: Some(elem),
                next: None,
                prev: Some(&mut self.head as *mut LRUNode<T>),
            });
            let newp = new.as_mut() as *mut LRUNode<T>;

            // Set up the node after the new one
            self.head.next.as_mut().unwrap().prev = Some(newp);
            // Replace head.next with None and set the new node's next to that
            new.next = self.head.next.take();
            self.head.next = Some(new);

            LRUHandle(newp)
        } else {
            // First node; the only node right now is an empty head node
            let mut new = Box::new(LRUNode {
                data: Some(elem),
                next: None,
                prev: Some(&mut self.head as *mut LRUNode<T>),
            });
            let newp = new.as_mut() as *mut LRUNode<T>;

            // Set tail
            self.head.prev = Some(newp);
            // Set first node
            self.head.next = Some(new);

            LRUHandle(newp)
        }
    }

    fn remove_last(&mut self) -> Option<T> {
        if self.count() == 0 {
            return None;
        }
        let mut lasto = unsafe { (*((*self.head.prev.unwrap()).prev.unwrap())).next.take() };

        assert!(lasto.is_some());
        if let Some(ref mut last) = lasto {
            assert!(last.prev.is_some());
            assert!(self.head.prev.is_some());
            self.head.prev = last.prev;
            self.count -= 1;
            last.data.take()
        } else {
            None
        }
    }

    fn remove(&mut self, node_handle: LRUHandle<T>) -> T {
        unsafe {
            let d = (*node_handle.0).data.take().unwrap();
            // Take ownership of node to be removed.
            let mut current = (*(*node_handle.0).prev.unwrap()).next.take().unwrap();
            let prev = current.prev.unwrap();
            // Update previous node's successor.
            if current.next.is_some() {
                // Update next node's predecessor.
                current.next.as_mut().unwrap().prev = current.prev.take();
            } else {
                // Removing the tail: update head.prev to reflect the new tail.
                // When removing the only element (count == 1), set head.prev to None.
                self.head.prev = if self.count > 1 { Some(prev) } else { None };
            }
            (*prev).next = current.next.take();

            self.count -= 1;

            d
        }
    }

    /// Reinserts the referenced node at the front.
    fn reinsert_front(&mut self, node_handle: &LRUHandle<T>) {
        unsafe {
            let prevp = (*node_handle.0).prev.unwrap();

            // If not last node, update following node's prev
            if let Some(next) = (*node_handle.0).next.as_mut() {
                next.prev = Some(prevp);
            } else {
                // If last node, update head
                self.head.prev = Some(prevp);
            }

            // Swap this.next with prev.next. After that, this.next refers to this (!)
            swap(&mut (*prevp).next, &mut (*node_handle.0).next);
            // To reinsert at head, swap head's next with this.next
            swap(&mut (*node_handle.0).next, &mut self.head.next);
            // Update this' prev reference to point to head.

            // Update the second node's prev reference.
            if let Some(ref mut newnext) = (*node_handle.0).next {
                (*node_handle.0).prev = newnext.prev;
                newnext.prev = Some(node_handle.0);
            } else {
                // Only one node, being the last one; avoid head.prev pointing to head
                self.head.prev = Some(node_handle.0);
            }

            assert!(self.head.next.is_some());
            assert!(self.head.prev.is_some());
        }
    }

    fn count(&self) -> usize {
        self.count
    }

    fn _testing_head_ref(&self) -> Option<&T> {
        if let Some(ref first) = self.head.next {
            first.data.as_ref()
        } else {
            None
        }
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

// SAFETY: Cache's only !Send/!Sync fields are the raw `*mut LRUNode` pointers
// inside its LRUList. These pointers form a private intrusive linked list that is
// never shared across threads -- all access goes through `&mut Cache` (or through
// an enclosing Mutex/RwLock when used from DB). Moving the Cache between threads
// is safe because the pointers refer to heap-allocated Box nodes owned by the list
// itself; they remain valid regardless of which thread holds the Cache.
unsafe impl<T: Send> Send for Cache<T> {}
unsafe impl<T: Send + Sync> Sync for Cache<T> {}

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
