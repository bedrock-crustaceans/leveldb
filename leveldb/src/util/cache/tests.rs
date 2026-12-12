use super::*;
use std::cell::RefCell;
use std::rc::Rc;

type CacheKey = [u8; 16];

fn key(a: u8, b: u8) -> CacheKey {
    let mut k = [0; 16];
    k[0] = a;
    k[1] = b;
    k
}

fn fill(cache: &mut Cache<CacheKey, u8>, n: u8, charge: usize) {
    for i in 0..n {
        cache.insert(&key(i, 0), i, charge);
    }
}

#[test]
fn plain_cache_holds_everything_under_budget() {
    let mut cache = Cache::new(128);
    fill(&mut cache, 5, 1);
    assert_eq!((cache.count(), cache.usage(), cache.cap()), (5, 5, 128));
    for i in 0..5 {
        assert_eq!(cache.get(&key(i, 0)), Some(i));
    }
    assert_eq!(cache.get(&key(9, 9)), None);
    assert_eq!(cache.remove(&key(2, 0)), Some(2));
    assert_eq!(cache.remove(&key(2, 0)), None);
    assert_eq!((cache.count(), cache.usage()), (4, 4));
}

#[test]
fn oldest_entries_go_first() {
    let mut cache = Cache::new(3);
    fill(&mut cache, 5, 1);
    assert_eq!(cache.count(), 3);
    assert_eq!(cache.get(&key(0, 0)), None);
    assert_eq!(cache.get(&key(1, 0)), None);
    for i in 2..5 {
        assert_eq!(cache.get(&key(i, 0)), Some(i));
    }
}

#[test]
fn a_hit_refreshes_recency() {
    let mut cache = Cache::new(100);
    cache.insert(&key(1, 0), 1, 40);
    cache.insert(&key(2, 0), 2, 40);
    assert_eq!(cache.get(&key(1, 0)), Some(1));
    cache.insert(&key(3, 0), 3, 40);
    assert_eq!(cache.usage(), 80);
    assert_eq!(cache.get(&key(2, 0)), None);
    assert_eq!(cache.get(&key(1, 0)), Some(1));
    assert_eq!(cache.get(&key(3, 0)), Some(3));
}

#[test]
fn charge_decides_how_many_fit() {
    let mut cache = Cache::new(10);
    cache.insert(&key(1, 0), 1, 4);
    cache.insert(&key(2, 0), 2, 4);
    cache.insert(&key(3, 0), 3, 9);
    assert_eq!((cache.count(), cache.usage()), (1, 9));
    assert_eq!(cache.peek(&key(3, 0)), Some(3));
}

#[test]
fn oversized_entry_lives_until_the_next_insert() {
    for mut cache in [Cache::new(50), Cache::segmented(50)] {
        cache.insert(&key(1, 0), 1, 200);
        assert_eq!(cache.count(), 1);
        assert_eq!(cache.get(&key(1, 0)), Some(1));
        cache.insert(&key(2, 0), 2, 10);
        assert_eq!(cache.get(&key(1, 0)), None);
        assert_eq!(cache.usage(), 10);
    }
}

#[test]
fn zero_capacity_retains_nothing() {
    for mut cache in [Cache::new(0), Cache::segmented(0)] {
        cache.insert(&key(1, 0), 1, 1);
        assert_eq!(cache.get(&key(1, 0)), None);
        assert_eq!((cache.count(), cache.usage()), (0, 0));
    }
}

#[test]
fn reinserting_a_key_replaces_it() {
    let mut cache = Cache::new(100);
    cache.insert(&key(1, 0), 1, 30);
    cache.insert(&key(1, 0), 2, 50);
    assert_eq!((cache.count(), cache.usage()), (1, 50));
    assert_eq!(cache.get(&key(1, 0)), Some(2));
}

#[test]
fn replace_keeps_order_and_charge() {
    let mut cache = Cache::new(2);
    cache.insert(&key(1, 0), 1, 1);
    cache.insert(&key(2, 0), 2, 1);
    assert!(cache.replace(&key(1, 0), 10));
    assert!(!cache.replace(&key(7, 0), 70));
    cache.insert(&key(3, 0), 3, 1);
    assert_eq!(cache.peek(&key(1, 0)), None);
    assert_eq!(cache.peek(&key(2, 0)), Some(2));
}

#[test]
fn eviction_reports_the_victims_in_order() {
    let mut cache: Cache<u64, ()> = Cache::new(2);
    let mut evicted = Vec::new();
    cache.insert_evicting(&1, (), 1, |k| evicted.push(k));
    cache.insert_evicting(&2, (), 1, |k| evicted.push(k));
    assert!(cache.get(&1).is_some());
    cache.insert_evicting(&3, (), 1, |k| evicted.push(k));
    cache.insert_evicting(&4, (), 2, |k| evicted.push(k));
    assert_eq!(evicted, vec![2, 1, 3]);
}

#[test]
fn values_are_dropped_exactly_once() {
    struct Tracked(u8, Rc<RefCell<Vec<u8>>>);
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.1.borrow_mut().push(self.0);
        }
    }
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut cache = Cache::new(2);
    for i in 0..4u8 {
        cache.insert(&key(i, 0), Rc::new(Tracked(i, log.clone())), 1);
    }
    assert_eq!(*log.borrow(), vec![0, 1]);
    cache.remove(&key(2, 0));
    assert_eq!(*log.borrow(), vec![0, 1, 2]);
    drop(cache);
    assert_eq!(*log.borrow(), vec![0, 1, 2, 3]);
}

#[test]
fn plain_lru_loses_a_hot_set_to_a_scan() {
    let mut cache = Cache::new(100);
    for k in 0..10 {
        cache.insert(&key(k, 0), k, 5);
        cache.get(&key(k, 0));
    }
    for i in 0..30 {
        cache.insert(&key(100, i), 0, 5);
    }
    assert_eq!(cache.get(&key(0, 0)), None);
}

#[test]
fn segmented_cache_keeps_a_hot_set_through_a_scan() {
    let mut cache = Cache::segmented(100);
    fill(&mut cache, 10, 5);
    for k in 0..10 {
        assert_eq!(cache.get(&key(k, 0)), Some(k));
    }
    for i in 0..1000u32 {
        let [lo, hi, ..] = i.to_le_bytes();
        cache.insert(&key(lo, hi.saturating_add(100)), 0, 5);
    }
    for k in 0..10 {
        assert_eq!(cache.get(&key(k, 0)), Some(k));
    }
    assert!(cache.usage() <= cache.cap());
}

#[test]
fn promotion_and_demotion_track_protected_usage() {
    let mut cache = Cache::segmented(100);
    cache.insert(&key(1, 0), 1, 50);
    cache.insert(&key(2, 0), 2, 50);
    assert_eq!(cache.protected_usage(), 0);
    assert_eq!(cache.get(&key(1, 0)), Some(1));
    assert_eq!(cache.protected_usage(), 50);
    assert_eq!(cache.get(&key(2, 0)), Some(2));
    assert_eq!(cache.protected_usage(), 50);
    assert_eq!((cache.count(), cache.usage()), (2, 100));
}

#[test]
fn demoted_entries_are_evicted_after_probation() {
    let mut cache = Cache::segmented(100);
    for k in 1..=3 {
        cache.insert(&key(k, 0), k, 30);
        cache.get(&key(k, 0));
    }
    assert_eq!((cache.protected_usage(), cache.usage()), (60, 90));
    cache.insert(&key(4, 0), 4, 30);
    assert_eq!(cache.peek(&key(1, 0)), None);
    for k in 2..=4 {
        assert_eq!(cache.peek(&key(k, 0)), Some(k));
    }
}

#[test]
fn peek_does_not_promote() {
    let mut cache = Cache::segmented(100);
    cache.insert(&key(1, 0), 1, 10);
    assert_eq!(cache.peek(&key(1, 0)), Some(1));
    assert_eq!(cache.protected_usage(), 0);
}

#[test]
fn removing_a_protected_entry_releases_its_charge() {
    let mut cache = Cache::segmented(100);
    cache.insert(&key(1, 0), 1, 10);
    cache.get(&key(1, 0));
    assert_eq!(cache.protected_usage(), 10);
    assert_eq!(cache.remove(&key(1, 0)), Some(1));
    assert_eq!((cache.protected_usage(), cache.usage()), (0, 0));
    cache.insert(&key(1, 0), 2, 10);
    cache.get(&key(1, 0));
    cache.insert(&key(1, 0), 3, 20);
    assert_eq!(
        (cache.protected_usage(), cache.usage(), cache.count()),
        (0, 20, 1)
    );
    assert_eq!(cache.get(&key(1, 0)), Some(3));
}

#[test]
fn accounting_stays_consistent_under_random_use() {
    let mut state = 0x9e37_79b9_u32;
    let mut roll = move |bound: u32| {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state % bound
    };
    let mut cache = Cache::segmented(500);
    for _ in 0..20_000 {
        let k = u8::try_from(roll(40)).unwrap();
        match roll(4) {
            0 => cache.insert(&key(k, 0), k, 1 + roll(60) as usize),
            1 => {
                cache.remove(&key(k, 0));
            }
            _ => {
                cache.get(&key(k, 0));
            }
        }
        assert!(cache.protected_usage() <= cache.usage());
        assert!(cache.usage() <= 500 || cache.count() == 1);
    }
}
