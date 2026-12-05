use super::LRUList;
use super::*;

type CacheKey = [u8; 16];

fn make_key(a: u8, b: u8, c: u8) -> CacheKey {
    [a, b, c, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
}

#[test]
fn test_blockcache_cache_add_rm() {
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
    let mut cache = Cache::new(100);

    let h_a = make_key(1, 0, 0);
    let h_b = make_key(2, 0, 0);
    let h_c = make_key(3, 0, 0);

    cache.insert(&h_a, 1, 40);
    cache.insert(&h_b, 2, 40);
    assert_eq!(cache.count(), 2);
    assert_eq!(cache.usage(), 80);

    cache.insert(&h_c, 3, 40);
    assert!(cache.usage() <= cache.cap());
    assert_eq!(cache.usage(), 80);
    assert_eq!(cache.count(), 2);
    assert_eq!(cache.get(&h_a), None);
    assert_eq!(cache.get(&h_b), Some(2));
    assert_eq!(cache.get(&h_c), Some(3));
}

#[test]
fn test_blockcache_cache_byte_budget_lru_order() {
    let mut cache = Cache::new(100);

    let h_a = make_key(1, 0, 0);
    let h_b = make_key(2, 0, 0);
    let h_c = make_key(3, 0, 0);

    cache.insert(&h_a, 1, 40);
    cache.insert(&h_b, 2, 40);
    assert_eq!(cache.get(&h_a), Some(1));

    cache.insert(&h_c, 3, 40);
    assert!(cache.usage() <= cache.cap());
    assert_eq!(cache.get(&h_b), None);
    assert_eq!(cache.get(&h_a), Some(1));
    assert_eq!(cache.get(&h_c), Some(3));
}

#[test]
fn test_blockcache_cache_oversized_entry() {
    let mut cache = Cache::new(50);

    let h_big = make_key(1, 0, 0);
    let h_small = make_key(2, 0, 0);

    cache.insert(&h_big, 1, 200);
    assert_eq!(cache.count(), 1);
    assert_eq!(cache.get(&h_big), Some(1));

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
    assert_eq!(Some(244), lru.remove(h_244));
    assert_eq!(lru.count(), 5);
    assert_eq!(Some(12), lru.remove(h_12));
    assert_eq!(lru.count(), 4);
    assert_eq!(Some(56), lru.remove(h_56));
    assert_eq!(lru.count(), 3);
}

#[test]
fn test_blockcache_lru_remove_last_evicts_oldest_first() {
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
fn test_blockcache_lru_reinsert_every_handle_in_turn() {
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

#[test]
fn test_cpp_port_cache_eviction_policy() {
    const CACHE_SIZE: i32 = 1000;
    let mut h = CacheHarness::new(CACHE_SIZE as usize);

    h.insert(100, 101);
    h.insert(200, 201);
    h.insert(300, 301);

    for i in 0..(CACHE_SIZE + 100) {
        h.insert(1000 + i, 2000 + i);
        assert_eq!(2000 + i, h.lookup(1000 + i));
        assert_eq!(101, h.lookup(100));
    }
    assert_eq!(101, h.lookup(100));
    assert_eq!(-1, h.lookup(200));
    assert_eq!(-1, h.lookup(300));
}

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
