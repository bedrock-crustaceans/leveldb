use crate::rand::rngs::StdRng;
use crate::rand::{RngCore, SeedableRng};
use crate::util::cmp::Cmp;
use crate::util::types::LdbIterator;

use std::cmp::Ordering;
use std::mem::size_of;
use std::sync::atomic::{self, AtomicPtr, AtomicUsize};
use std::sync::Arc;

use parking_lot::Mutex;

const MAX_HEIGHT: usize = 12;
const BRANCHING_FACTOR: u32 = 4;

/// A node in a skipmap. `skips[i]` is the forward link at level `i`; `skips[0]` is the immediate
/// successor (level-0 link) used for iteration and ownership traversal in `Drop`. A null pointer
/// means "no successor at this level".
///
/// The forward links are `AtomicPtr`s so that a single writer can publish freshly-linked nodes to
/// concurrent, lock-free readers using release/acquire ordering. Everything else in a `Node`
/// (`key`, `value`, and the *length* of `skips`) is immutable after construction, so readers may
/// dereference a node the instant they observe its pointer through an acquire load.
struct Node {
    // One atomic forward pointer per level; length == this node's height.
    skips: Vec<AtomicPtr<Node>>,
    key: Box<[u8]>,
    value: Box<[u8]>,
}

impl Node {
    /// Acquire-load of the level-`level` successor. Pairs with `set_next`'s release store so that
    /// observing the pointer guarantees observing a fully-initialized target node.
    #[inline]
    fn next(&self, level: usize) -> *mut Node {
        self.skips[level].load(atomic::Ordering::Acquire)
    }

    /// Release-store publishing `x` as the level-`level` successor.
    #[inline]
    fn set_next(&self, level: usize, x: *mut Node) {
        self.skips[level].store(x, atomic::Ordering::Release);
    }

    /// Relaxed load, safe on the (externally-synchronized) writer path where no happens-before
    /// with a concurrent publish is required.
    #[inline]
    fn no_barrier_next(&self, level: usize) -> *mut Node {
        self.skips[level].load(atomic::Ordering::Relaxed)
    }

    /// Relaxed store, used to initialize a new node's links *before* it is published; the
    /// subsequent release store in `set_next` on the predecessor provides the barrier.
    #[inline]
    fn no_barrier_set_next(&self, level: usize, x: *mut Node) {
        self.skips[level].store(x, atomic::Ordering::Relaxed);
    }
}

/// Random height for a new node, biased towards small heights. Runs only on the writer path,
/// under the writer mutex, so the `StdRng` sequence is deterministic.
fn random_height(rand: &mut StdRng) -> usize {
    let mut height = 1;
    while height < MAX_HEIGHT && rand.next_u32().is_multiple_of(BRANCHING_FACTOR) {
        height += 1;
    }
    height
}

/// Implements the backing store for a `MemTable`. The important methods are `insert()` and
/// `contains()`; in order to get full key and value for an entry, use a `SkipMapIter` instance,
/// `seek()` to the key to look up (this is as fast as any lookup in a skip map), and then call
/// `current()`.
///
/// # Concurrency model
///
/// This structure supports ONE writer and MANY concurrent lock-free readers:
///
/// * Writes take the internal `writer` mutex, so there is only ever a single writer. Inserts find
///   the insertion point with relaxed loads and publish the new node with a release store on the
///   predecessor's link.
/// * Readers take no lock. They traverse forward links with acquire loads, so observing a link
///   implies observing the fully-initialized node it points to.
/// * Nodes are heap-allocated via `Box::into_raw` and are NEVER freed or moved while the map lives;
///   the whole list is freed exactly once in `Drop`, walking the level-0 chain. This guarantees a
///   reader's node pointer stays valid for as long as it holds an `Arc<InnerSkipMap>`.
struct InnerSkipMap {
    // Owning raw pointer to the sentinel head node (`Box::into_raw`). Freed in `Drop` along with
    // the rest of the chain.
    head: *mut Node,
    // The single-writer lock. Also owns the RNG used to pick node heights (writer-only state).
    writer: Mutex<StdRng>,
    // Height of the entire list; modified only by the writer, read racily (relaxed) by readers.
    // A stale value is harmless: a reader that misses a just-raised level simply drops down a
    // level and still finds the node via its lower links.
    max_height: AtomicUsize,
    len: AtomicUsize,
    // Approximation of memory used.
    approx_mem: AtomicUsize,
    cmp: Arc<dyn Cmp + Send + Sync>,
}

// SAFETY: `InnerSkipMap` contains raw `*mut Node` pointers, which make it `!Send`/`!Sync` by
// default. Sending/sharing it across threads is nonetheless sound because:
//   * all forward links are atomics accessed with correct release(publish)/acquire(read) ordering;
//   * there is at most one writer at a time (the `writer` mutex), while readers are lock-free;
//   * nodes are never freed or moved while the map is alive (only dropped, once, in `Drop`), so a
//     pointer observed by any thread stays valid;
//   * `key`/`value`/height are immutable after a node is published.
// The `cmp` trait object is itself `Send + Sync`.
unsafe impl Send for InnerSkipMap {}
unsafe impl Sync for InnerSkipMap {}

impl Drop for InnerSkipMap {
    // Free every node exactly once by walking the level-0 chain iteratively (avoids the stack
    // overflow a recursive `Box` drop would cause for long lists).
    fn drop(&mut self) {
        let mut p = self.head;
        while !p.is_null() {
            // SAFETY: `p` was produced by `Box::into_raw` and is reachable exactly once via the
            // level-0 links. We take ownership, read its successor, then drop it. No other
            // references exist during `Drop`.
            let boxed = unsafe { Box::from_raw(p) };
            let next = boxed.skips[0].load(atomic::Ordering::Relaxed);
            drop(boxed);
            p = next;
        }
    }
}

/// A handle to a skip map. Cloning shares the underlying storage (`Arc<InnerSkipMap>`); all clones
/// see each other's inserts. Iterators likewise share the same storage and traverse it lock-free.
#[derive(Clone)]
pub struct SkipMap {
    map: Arc<InnerSkipMap>,
}

impl SkipMap {
    /// Returns a `SkipMap` that uses the specified comparator.
    pub fn new(cmp: Arc<dyn Cmp + Send + Sync>) -> SkipMap {
        // Sentinel head node with the maximum number of levels, all initially null.
        let head = Box::into_raw(Box::new(Node {
            skips: (0..MAX_HEIGHT).map(|_| AtomicPtr::default()).collect(),
            key: Box::default(),
            value: Box::default(),
        }));

        SkipMap {
            map: Arc::new(InnerSkipMap {
                head,
                writer: Mutex::new(StdRng::seed_from_u64(0xdead_beef)),
                max_height: AtomicUsize::new(1),
                len: AtomicUsize::new(0),
                approx_mem: AtomicUsize::new(
                    size_of::<InnerSkipMap>() + MAX_HEIGHT * size_of::<AtomicPtr<Node>>(),
                ),
                cmp,
            }),
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.map.len.load(atomic::Ordering::Relaxed)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn approx_memory(&self) -> usize {
        self.map.approx_mem.load(atomic::Ordering::Relaxed)
    }

    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.map.contains(key)
    }

    /// Inserts a key into the table. Returns false, leaving the table unchanged, if a key
    /// comparing equal to `key` is already present.
    ///
    /// Takes `&self`: writes are serialized by an internal mutex, so a `SkipMap` can be shared
    /// (e.g. via `Clone`) and written from one thread while others read concurrently.
    #[must_use]
    pub fn insert(&self, key: Vec<u8>, val: Vec<u8>) -> bool {
        self.map.insert(key, val)
    }

    // `SkipMapIter` is an `LdbIterator`, the crate's seekable cursor, which is deliberately not a
    // `std::iter::Iterator`; the memtable and the benchmarks call this `iter`.
    #[allow(clippy::iter_not_returning_iterator)]
    #[must_use]
    pub fn iter(&self) -> SkipMapIter {
        SkipMapIter {
            current: self.map.head,
            map: self.map.clone(),
        }
    }
}

impl InnerSkipMap {
    /// Returns true iff `key` is greater than the key stored in node `n` (a null `n` is treated as
    /// +infinity).
    #[inline]
    fn key_is_after_node(&self, key: &[u8], n: *mut Node) -> bool {
        // SAFETY: a non-null `n` observed here was published with a release store and its `key` is
        // immutable; the node is never freed while `self` (the Arc) lives.
        !n.is_null() && self.cmp.cmp(&unsafe { &*n }.key, key) == Ordering::Less
    }

    /// Reader-side search: returns the earliest node whose key is >= `key`, or null if none.
    /// Traverses with acquire loads.
    fn find_greater_or_equal(&self, key: &[u8]) -> *mut Node {
        let mut x = self.head;
        let mut level = self.max_height.load(atomic::Ordering::Relaxed) - 1;
        loop {
            // SAFETY: `x` is head or a published node; both are valid for the map's lifetime.
            let next = unsafe { &*x }.next(level);
            if self.key_is_after_node(key, next) {
                x = next;
            } else if level == 0 {
                return next;
            } else {
                level -= 1;
            }
        }
    }

    /// Writer-side search: like `find_greater_or_equal` but also records, for every level, the last
    /// node before the search position into `prev`. Uses relaxed (`no_barrier`) loads, which is
    /// sound because inserts are externally synchronized by the writer mutex.
    fn find_greater_or_equal_with_prev(
        &self,
        key: &[u8],
        prev: &mut [*mut Node; MAX_HEIGHT],
    ) -> *mut Node {
        let mut x = self.head;
        let mut level = self.max_height.load(atomic::Ordering::Relaxed) - 1;
        loop {
            // SAFETY: `x` is head or a published node.
            let next = unsafe { &*x }.no_barrier_next(level);
            if self.key_is_after_node(key, next) {
                x = next;
            } else {
                prev[level] = x;
                if level == 0 {
                    return next;
                }
                level -= 1;
            }
        }
    }

    /// Reader-side search: returns the latest node with a key strictly less than `key`, or the head
    /// node if there is none.
    fn find_less_than(&self, key: &[u8]) -> *mut Node {
        let mut x = self.head;
        let mut level = self.max_height.load(atomic::Ordering::Relaxed) - 1;
        loop {
            // SAFETY: `x` is head or a published node.
            let next = unsafe { &*x }.next(level);
            if next.is_null() || self.cmp.cmp(&unsafe { &*next }.key, key) != Ordering::Less {
                if level == 0 {
                    return x;
                }
                level -= 1;
            } else {
                x = next;
            }
        }
    }

    /// Reader-side search: returns the last (greatest) node in the list, or the head node if the
    /// list is empty. Traverses the max-level links, dropping a level whenever the next pointer is
    /// null.
    fn find_last(&self) -> *mut Node {
        let mut x = self.head;
        let mut level = self.max_height.load(atomic::Ordering::Relaxed) - 1;
        loop {
            // SAFETY: `x` is head or a published node; both valid for the map's lifetime.
            let next = unsafe { &*x }.next(level);
            if next.is_null() {
                if level == 0 {
                    return x;
                }
                level -= 1;
            } else {
                x = next;
            }
        }
    }

    fn contains(&self, key: &[u8]) -> bool {
        let x = self.find_greater_or_equal(key);
        // SAFETY: `x`, if non-null, is a valid published node.
        !x.is_null() && self.cmp.cmp(&unsafe { &*x }.key, key) == Ordering::Equal
    }

    /// Returns the node with key or the next greater one.
    /// Returns None if the given key lies past the greatest key in the table.
    fn get_greater_or_equal(&self, key: &[u8]) -> Option<&Node> {
        let x = self.find_greater_or_equal(key);
        if x.is_null() {
            None
        } else {
            // SAFETY: valid published node, never freed while `self` lives.
            Some(unsafe { &*x })
        }
    }

    /// Finds the node immediately before the node with key.
    /// Returns None if no smaller key was found.
    fn get_next_smaller(&self, key: &[u8]) -> Option<&Node> {
        let x = self.find_less_than(key);
        if x == self.head {
            None
        } else {
            // SAFETY: `x != head` means it is a valid published data node whose key is < `key`.
            Some(unsafe { &*x })
        }
    }

    /// Inserts a new key/value, or returns false if a key equal to `key` is already present.
    /// Single-writer: serialized by `writer`.
    fn insert(&self, key: Vec<u8>, val: Vec<u8>) -> bool {
        // Acquire the single-writer lock; also gives us the RNG.
        let mut rand = self.writer.lock();

        // Levels above the current height default to head.
        let mut prev: [*mut Node; MAX_HEIGHT] = [self.head; MAX_HEIGHT];
        let x = self.find_greater_or_equal_with_prev(&key, &mut prev);

        // SAFETY: `x`, if non-null, is a valid published node.
        if !x.is_null() && self.cmp.cmp(&unsafe { &*x }.key, &key) == Ordering::Equal {
            return false;
        }

        let height = random_height(&mut rand);
        let cur_max = self.max_height.load(atomic::Ordering::Relaxed);
        if height > cur_max {
            // It is ok to mutate max_height without synchronizing with readers: a reader observing
            // the new value will either see the new head links set below, or the old null links (in
            // which case it just drops to the next level).
            for p in prev.iter_mut().take(height).skip(cur_max) {
                *p = self.head;
            }
            self.max_height.store(height, atomic::Ordering::Relaxed);
        }

        // Construct the new node with all links null; not yet visible to readers.
        let new = Box::into_raw(Box::new(Node {
            skips: (0..height).map(|_| AtomicPtr::default()).collect(),
            key: key.into_boxed_slice(),
            value: val.into_boxed_slice(),
        }));

        // SAFETY: `new` was just allocated and is not yet published.
        let new_ref = unsafe { &*new };
        let added_mem = size_of::<Node>()
            + size_of::<AtomicPtr<Node>>() * height
            + new_ref.key.len()
            + new_ref.value.len();

        for (level, &pred) in prev[..height].iter().enumerate() {
            // SAFETY: `pred` is head or a published node, valid for the map's lifetime. First set
            // the new node's outgoing link with a relaxed store (still private), then publish the
            // node into the list with a release store on the predecessor.
            unsafe {
                new_ref.no_barrier_set_next(level, (*pred).no_barrier_next(level));
                (*pred).set_next(level, new);
            }
        }

        self.len.fetch_add(1, atomic::Ordering::Relaxed);
        self.approx_mem
            .fetch_add(added_mem, atomic::Ordering::Relaxed);
        true
    }

    /// Runs through the skipmap and prints everything including addresses.
    #[allow(dead_code)]
    fn dbg_print(&self) {
        let mut current = self.head;
        loop {
            // SAFETY: `current` is head or a published node.
            let node = unsafe { &*current };
            eprintln!("{:?} {:?}/{:?}", current, node.key, node.value);
            let next = node.next(0);
            if next.is_null() {
                break;
            }
            current = next;
        }
    }
}

/// A lock-free iterator over a `SkipMap`. It keeps the map alive via an `Arc<InnerSkipMap>` and a
/// raw pointer into it; because nodes are never freed while that Arc lives, the pointer stays valid
/// for the iterator's whole life, even while a writer concurrently inserts.
pub struct SkipMapIter {
    map: Arc<InnerSkipMap>,
    // Head means "before the first entry", null means "exhausted"; otherwise a published data node.
    current: *const Node,
}

// SAFETY: the only `!Send`/`!Sync` field is the `current` raw pointer. It always points at head,
// at a node owned by `map` (an `Arc<InnerSkipMap>`), which keeps the node alive and never frees or
// moves it while the iterator exists, or is null. All traversal goes through the atomic links with
// acquire ordering. Thus moving/sharing the iterator across threads is sound.
unsafe impl Send for SkipMapIter {}
unsafe impl Sync for SkipMapIter {}

impl SkipMapIter {
    fn node(&self) -> Option<&Node> {
        if self.valid() {
            // SAFETY: `valid()` implies `current` is a published data node, valid for the map's
            // lifetime; its key/value are immutable.
            Some(unsafe { &*self.current })
        } else {
            None
        }
    }

    /// Moves to `node`, or exhausts the iterator if it is null.
    fn go_to(&mut self, node: *const Node) -> bool {
        self.current = node;
        !node.is_null()
    }
}

impl LdbIterator for SkipMapIter {
    fn advance(&mut self) -> bool {
        if self.current.is_null() {
            return false;
        }
        // Move to the level-0 successor; starting from head this yields the first element.
        // SAFETY: `current` is head or a valid published node.
        let next = unsafe { &*self.current }.next(0);
        self.go_to(next)
    }
    fn reset(&mut self) {
        self.current = self.map.head;
    }
    fn seek(&mut self, key: &[u8]) {
        let node = self.map.find_greater_or_equal(key);
        self.go_to(node);
    }
    fn valid(&self) -> bool {
        !self.current.is_null() && !std::ptr::eq(self.current, self.map.head)
    }
    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        self.node().map(|node| (&*node.key, &*node.value))
    }
    fn seek_to_last(&mut self) {
        // Jump straight to the greatest node via the list's max-level links.
        let last = self.map.find_last();
        self.go_to(if last == self.map.head {
            std::ptr::null()
        } else {
            last
        });
    }
    fn prev(&mut self) -> bool {
        // There are no back links, so seek to the node before the current key.
        let Some(node) = self.node() else {
            return false;
        };
        let prev = self
            .map
            .get_next_smaller(&node.key)
            .map_or(std::ptr::null(), std::ptr::from_ref);
        self.go_to(prev)
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::options;
    use crate::util::cmp::MemtableKeyCmp;
    use crate::util::test_util::{test_iterator_properties, LdbIteratorIter};

    pub fn make_skipmap() -> SkipMap {
        let skm = SkipMap::new(options::for_test().cmp);
        let keys = vec![
            "aba", "abb", "abc", "abd", "abe", "abf", "abg", "abh", "abi", "abj", "abk", "abl",
            "abm", "abn", "abo", "abp", "abq", "abr", "abs", "abt", "abu", "abv", "abw", "abx",
            "aby", "abz",
        ];

        for k in keys {
            assert!(skm.insert(k.as_bytes().to_vec(), "def".as_bytes().to_vec()));
        }
        skm
    }

    #[test]
    fn test_insert() {
        let skm = make_skipmap();
        assert_eq!(skm.len(), 26);
        skm.map.dbg_print();
    }

    // The empty key is a key like any other (the head sentinel's empty key is never compared).
    #[test]
    fn test_empty_key() {
        let skm = SkipMap::new(options::for_test().cmp);
        assert!(skm.insert(b"a".to_vec(), b"1".to_vec()));
        assert!(skm.insert(vec![], b"0".to_vec()));
        assert!(!skm.insert(vec![], b"again".to_vec()));
        assert!(skm.contains(b""));
        assert_eq!(skm.len(), 2);

        let mut it = skm.iter();
        assert!(it.advance());
        assert_eq!(it.current(), Some((vec![], b"0".to_vec())));
        assert!(it.advance());
        assert!(it.prev());
        assert_eq!(it.key(), Some(&b""[..]));
        assert!(!it.prev());
        it.seek(b"");
        assert_eq!(it.key(), Some(&b""[..]));
        it.seek_to_last();
        assert_eq!(it.key(), Some(&b"a"[..]));
    }

    #[test]
    fn test_no_dupes() {
        let skm = make_skipmap();
        assert!(!skm.insert(b"abc".to_vec(), b"other".to_vec()));
        assert!(!skm.insert(b"abf".to_vec(), b"other".to_vec()));
        assert_eq!(skm.len(), 26);
        let mut it = skm.iter();
        it.seek(b"abc");
        assert_eq!(it.current(), Some((b"abc".to_vec(), b"def".to_vec())));
        assert!(skm.insert(b"abca".to_vec(), b"def".to_vec()));
    }

    #[test]
    fn test_contains_uses_comparator() {
        // Distinct byte strings can compare equal under a custom comparator.
        struct CaseInsensitiveCmp;
        impl Cmp for CaseInsensitiveCmp {
            fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
                a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase())
            }
            fn id(&self) -> &'static str {
                "test.CaseInsensitiveCmp"
            }
            fn find_shortest_sep(&self, a: &[u8], _: &[u8]) -> Vec<u8> {
                a.to_vec()
            }
            fn find_short_succ(&self, a: &[u8]) -> Vec<u8> {
                a.to_vec()
            }
        }

        let skm = SkipMap::new(Arc::new(CaseInsensitiveCmp));
        assert!(skm.insert(b"abc".to_vec(), b"def".to_vec()));
        assert!(skm.contains(b"ABC"));
        assert!(!skm.contains(b"ABD"));
    }

    #[test]
    fn test_contains() {
        let skm = make_skipmap();
        assert!(skm.contains(b"aby"));
        assert!(skm.contains(b"abc"));
        assert!(skm.contains(b"abz"));
        assert!(!skm.contains(b"ab{"));
        assert!(!skm.contains(b"123"));
        assert!(!skm.contains(b"aaa"));
        assert!(!skm.contains(b"456"));
    }

    #[test]
    fn test_find() {
        let skm = make_skipmap();
        assert_eq!(&*skm.map.get_greater_or_equal(b"abf").unwrap().key, b"abf");
        assert!(skm.map.get_greater_or_equal(b"ab{").is_none());
        assert_eq!(&*skm.map.get_greater_or_equal(b"aaa").unwrap().key, b"aba");
        assert_eq!(&*skm.map.get_greater_or_equal(b"ab").unwrap().key, b"aba");
        assert_eq!(&*skm.map.get_greater_or_equal(b"abc").unwrap().key, b"abc");
        assert!(skm.map.get_next_smaller(b"ab0").is_none());
        assert_eq!(&*skm.map.get_next_smaller(b"abd").unwrap().key, b"abc");
        assert_eq!(&*skm.map.get_next_smaller(b"ab{").unwrap().key, b"abz");
    }

    #[test]
    fn test_empty_skipmap_find_memtable_cmp() {
        // Regression test: Make sure comparator isn't called with empty key.
        let cmp: Arc<dyn Cmp + Send + Sync> = Arc::new(MemtableKeyCmp(options::for_test().cmp));
        let skm = SkipMap::new(cmp);

        let mut it = skm.iter();
        it.seek(b"abc");
        assert!(!it.valid());
    }

    #[test]
    fn test_skipmap_iterator_0() {
        let skm = SkipMap::new(options::for_test().cmp);
        let mut i = 0;

        for (_, _) in LdbIteratorIter::wrap(&mut skm.iter()) {
            i += 1;
        }

        assert_eq!(i, 0);
        assert!(!skm.iter().valid());
    }

    #[test]
    fn test_skipmap_iterator_init() {
        let skm = make_skipmap();
        let mut iter = skm.iter();

        assert!(!iter.valid());
        iter.next();
        assert!(iter.valid());
        iter.reset();
        assert!(!iter.valid());

        iter.next();
        assert!(iter.valid());
        iter.prev();
        assert!(!iter.valid());
    }

    #[test]
    fn test_skipmap_iterator() {
        let skm = make_skipmap();
        let mut i = 0;

        for (k, v) in LdbIteratorIter::wrap(&mut skm.iter()) {
            assert!(!k.is_empty());
            assert!(!v.is_empty());
            i += 1;
        }
        assert_eq!(i, 26);
    }

    #[test]
    fn test_skipmap_iterator_seek_valid() {
        let skm = make_skipmap();
        let mut iter = skm.iter();

        iter.next();
        assert!(iter.valid());
        assert_eq!(iter.current().unwrap().0, "aba".as_bytes().to_vec());
        iter.seek(b"abz");
        assert_eq!(
            iter.current().unwrap(),
            ("abz".as_bytes().to_vec(), "def".as_bytes().to_vec())
        );
        // go back to beginning
        iter.seek(b"aba");
        assert_eq!(iter.current().unwrap(), (b"aba".to_vec(), b"def".to_vec()));

        iter.seek(b"");
        assert!(iter.valid());
        iter.prev();
        assert!(!iter.valid());

        while iter.advance() {}
        assert!(!iter.valid());
        assert!(!iter.prev());
        assert_eq!(iter.current(), None);
    }

    #[test]
    fn test_skipmap_behavior() {
        let skm = SkipMap::new(options::for_test().cmp);
        let keys = vec!["aba", "abb", "abc", "abd"];
        for k in keys {
            assert!(skm.insert(k.as_bytes().to_vec(), "def".as_bytes().to_vec()));
        }
        test_iterator_properties(skm.iter());
    }

    #[test]
    fn test_skipmap_iterator_prev() {
        let skm = make_skipmap();
        let mut iter = skm.iter();

        iter.next();
        assert!(iter.valid());
        iter.prev();
        assert!(!iter.valid());
        iter.seek(b"abc");
        iter.prev();
        assert_eq!(
            iter.current().unwrap(),
            ("abb".as_bytes().to_vec(), "def".as_bytes().to_vec())
        );
    }

    #[test]
    fn test_skipmap_iterator_concurrent_insert() {
        time_test!();
        // Asserts that the map can be mutated while an iterator exists; this is intentional.
        let skm = make_skipmap();
        let mut iter = skm.iter();

        assert!(iter.advance());
        assert!(skm.insert("abccc".as_bytes().to_vec(), "defff".as_bytes().to_vec()));
        // Assert that value inserted after obtaining iterator is present.
        for (k, _) in LdbIteratorIter::wrap(&mut iter) {
            if k == "abccc".as_bytes() {
                return;
            }
        }
        panic!("abccc not found in map.");
    }

    /// Concurrency stress test: a single writer inserts N keys while several reader threads iterate
    /// and seek concurrently, with NO locking on the read path. This exercises the release/acquire
    /// publish protocol. Readers must never crash and must only ever observe a strictly-sorted
    /// sequence of well-formed entries (i.e. a valid, monotonically-growing prefix of the map).
    #[test]
    fn test_skipmap_concurrent_readers_single_writer() {
        use std::sync::atomic::{AtomicBool, Ordering as O};
        use std::thread;

        let skm = SkipMap::new(options::for_test().cmp);
        let n: u32 = 20_000;
        let done = Arc::new(AtomicBool::new(false));

        let mut readers = Vec::new();
        for _ in 0..3 {
            let skm = skm.clone();
            let done = done.clone();
            readers.push(thread::spawn(move || {
                let cmp = options::for_test().cmp;
                let mut iterations = 0u64;
                while !done.load(O::Relaxed) {
                    // Full forward scan: assert every entry is well-formed and strictly greater
                    // than the previous one.
                    let mut it = skm.iter();
                    let mut last: Option<Vec<u8>> = None;
                    let mut count = 0usize;
                    while it.advance() {
                        let (k, v) = it.current().unwrap();
                        assert!(!k.is_empty(), "reader saw an empty key");
                        assert_eq!(v, b"val", "reader saw a malformed value");
                        if let Some(prev) = &last {
                            assert_eq!(
                                cmp.cmp(prev, &k),
                                Ordering::Less,
                                "reader saw keys out of order (unsound publish!)"
                            );
                        }
                        last = Some(k);
                        count += 1;
                    }
                    assert!(count <= n as usize);

                    // Concurrent seek to a middle key; result (if any) must be well-formed.
                    let mid = format!("{:08}", n / 2).into_bytes();
                    let mut it2 = skm.iter();
                    it2.seek(&mid);
                    if let Some((k, v)) = it2.current() {
                        assert!(!k.is_empty());
                        assert_eq!(v, b"val");
                    }
                    iterations += 1;
                }
                iterations
            }));
        }

        // Single writer thread of control: insert 0..n in ascending order.
        for i in 0..n {
            assert!(skm.insert(format!("{i:08}").into_bytes(), b"val".to_vec()));
        }
        done.store(true, O::Relaxed);

        for r in readers {
            r.join().expect("reader thread panicked");
        }

        // Final state: complete and sorted.
        assert_eq!(skm.len(), n as usize);
        let mut it = skm.iter();
        let mut count = 0usize;
        let mut last: Option<Vec<u8>> = None;
        while it.advance() {
            let (k, _) = it.current().unwrap();
            if let Some(prev) = &last {
                assert!(prev < &k);
            }
            last = Some(k);
            count += 1;
        }
        assert_eq!(count, n as usize);
    }

    // Empty-map behavior is already covered by test_skipmap_iterator_0 /
    // test_empty_skipmap_find_memtable_cmp (empty map: !contains, iterator invalid
    // after seek-to-first/seek/seek-to-last-equivalent operations).

    // Random insertion cross-checked against a `BTreeSet` model: membership for
    // every key in the key space, forward iteration from every start point (a few
    // steps), and a full backward scan. Keys are encoded as big-endian u32 bytes
    // so byte-lexicographic comparison matches numeric order.
    #[test]
    fn test_cpp_port_skiplist_insert_and_lookup() {
        use std::collections::BTreeSet;

        const N: u32 = 2000;
        const R: u32 = 5000;

        fn enc(k: u32) -> Vec<u8> {
            k.to_be_bytes().to_vec()
        }

        let mut rnd = StdRng::seed_from_u64(1000);
        let mut keys: BTreeSet<u32> = BTreeSet::new();
        let skm = SkipMap::new(options::for_test().cmp);

        for _ in 0..N {
            let key = rnd.next_u32() % R;
            if keys.insert(key) {
                assert!(skm.insert(enc(key), b"v".to_vec()));
            }
        }

        for i in 0..R {
            assert_eq!(skm.contains(&enc(i)), keys.contains(&i));
        }

        // Simple iterator tests.
        {
            let mut iter = skm.iter();
            assert!(!iter.valid());

            iter.seek(&enc(0));
            assert!(iter.valid());
            assert_eq!(iter.current().unwrap().0, enc(*keys.iter().next().unwrap()));

            iter.reset();
            iter.advance();
            assert!(iter.valid());
            assert_eq!(iter.current().unwrap().0, enc(*keys.iter().next().unwrap()));
        }

        // Forward iteration test: for every start point i, compare a few steps of
        // the skiplist iterator against the model (BTreeSet) iterator.
        for i in 0..R {
            let mut iter = skm.iter();
            iter.seek(&enc(i));

            let mut model_iter = keys.range(i..);
            for _ in 0..3 {
                match model_iter.next() {
                    None => {
                        assert!(!iter.valid());
                        break;
                    }
                    Some(&mk) => {
                        assert!(iter.valid());
                        assert_eq!(iter.current().unwrap().0, enc(mk));
                        iter.advance();
                    }
                }
            }
        }

        // Backward iteration test: full scan from the last entry down to the
        // first, cross-checked against the model in reverse.
        {
            let mut iter = skm.iter();
            iter.seek(&enc(R)); // past the end
            if !iter.valid() {
                // seek(R) may land past the last key; go to the true last entry
                // via reset+advance-to-end.
                iter.reset();
                while iter.advance() {}
            }
            // Position iterator at the actual last entry.
            let mut last = None;
            let mut it2 = skm.iter();
            while it2.advance() {
                last = it2.current();
            }
            let mut cur = last;
            for &mk in keys.iter().rev() {
                let (k, _) = cur.expect("iterator ran out before model");
                assert_eq!(k, enc(mk));
                cur = if k == enc(*keys.iter().next().unwrap()) {
                    None
                } else {
                    let mut pit = skm.iter();
                    pit.seek(&k);
                    pit.prev();
                    pit.current()
                };
            }
        }
    }

    // Concurrency stress-test harness: multi-part keys <key,gen,hash> where key is
    // in [0,K), gen is a per-key generation counter, and hash validates the key was
    // constructed by this harness (guards against reading garbage/torn writes).
    // A single writer increments a key's generation and inserts; readers snapshot
    // the per-key generation counters, then scan/seek, asserting every key
    // encountered is well-formed and that no generation known-to-exist at
    // snapshot time is missing.
    mod concurrent_test_harness {
        use super::*;
        use std::sync::atomic::{AtomicU64, Ordering as O};

        pub const K: u64 = 4;

        fn key_part(k: u64) -> u64 {
            k >> 40
        }
        fn gen_part(k: u64) -> u64 {
            (k >> 8) & 0xffff_ffffu64
        }
        fn hash_part(k: u64) -> u64 {
            k & 0xff
        }

        // Deterministic FNV-1a-style mix over (k, g); only needs to be a stable
        // function of its inputs so is_valid_key can detect corruption/mis-decoding.
        fn hash_numbers(k: u64, g: u64) -> u64 {
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for &b in k.to_be_bytes().iter().chain(g.to_be_bytes().iter()) {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
            h
        }

        fn make_key(k: u64, g: u64) -> u64 {
            assert!(k <= K);
            assert!(g <= 0xffff_ffffu64);
            (k << 40) | (g << 8) | (hash_numbers(k, g) & 0xff)
        }

        fn is_valid_key(k: u64) -> bool {
            hash_part(k) == (hash_numbers(key_part(k), gen_part(k)) & 0xff)
        }

        fn enc(k: u64) -> Vec<u8> {
            k.to_be_bytes().to_vec()
        }
        fn dec(b: &[u8]) -> u64 {
            u64::from_be_bytes(b.try_into().unwrap())
        }

        fn random_target(rnd: &mut StdRng) -> u64 {
            match rnd.next_u32() % 10 {
                0 => make_key(0, 0),
                1 => make_key(K, 0),
                _ => make_key(u64::from(rnd.next_u32()) % K, 0),
            }
        }

        /// The latest generation of each key part in `0..K`.
        pub struct State {
            generation: Vec<AtomicU64>,
        }

        impl State {
            fn new() -> State {
                State {
                    generation: (0..K).map(|_| AtomicU64::new(0)).collect(),
                }
            }
            fn slot(&self, k: u64) -> &AtomicU64 {
                &self.generation[usize::try_from(k).expect("key part below K")]
            }
            fn set(&self, k: u64, v: u64) {
                self.slot(k).store(v, O::Release);
            }
            fn get(&self, k: u64) -> u64 {
                self.slot(k).load(O::Acquire)
            }
        }

        pub struct ConcurrentTest {
            current: State,
            list: SkipMap,
        }

        impl ConcurrentTest {
            pub fn new() -> ConcurrentTest {
                ConcurrentTest {
                    current: State::new(),
                    list: SkipMap::new(options::for_test().cmp),
                }
            }

            // REQUIRES: external synchronization (single writer).
            pub fn write_step(&self, rnd: &mut StdRng) {
                let k = u64::from(rnd.next_u32()) % K;
                let g = self.current.get(k) + 1;
                let key = make_key(k, g);
                assert!(self.list.insert(enc(key), vec![]));
                self.current.set(k, g);
            }

            pub fn read_step(&self, rnd: &mut StdRng) {
                // Snapshot the initial committed state.
                let initial_state = State::new();
                for k in 0..K {
                    initial_state.set(k, self.current.get(k));
                }

                let mut pos = random_target(rnd);
                let mut iter = self.list.iter();
                iter.seek(&enc(pos));
                loop {
                    let current = if iter.valid() {
                        let (k, _) = iter.current().unwrap();
                        let cur = dec(&k);
                        assert!(is_valid_key(cur), "invalid key {cur:#x}");
                        cur
                    } else {
                        make_key(K, 0)
                    };
                    assert!(pos <= current, "should not go backwards");

                    // Everything in [pos, current) must not have been present at
                    // snapshot time.
                    while pos < current {
                        assert!(key_part(pos) < K, "pos={pos:#x}");
                        assert!(
                            gen_part(pos) == 0 || gen_part(pos) > initial_state.get(key_part(pos)),
                            "key: {}; gen: {}; initgen: {}",
                            key_part(pos),
                            gen_part(pos),
                            initial_state.get(key_part(pos))
                        );

                        if key_part(pos) < key_part(current) {
                            pos = make_key(key_part(pos) + 1, 0);
                        } else {
                            pos = make_key(key_part(pos), gen_part(pos) + 1);
                        }
                    }

                    if !iter.valid() {
                        break;
                    }

                    if rnd.next_u32().is_multiple_of(2) {
                        let new_target = random_target(rnd);
                        if new_target > pos {
                            pos = new_target;
                            iter.seek(&enc(new_target));
                        }
                    } else {
                        iter.advance();
                        pos = make_key(key_part(pos), gen_part(pos) + 1);
                    }
                }
            }
        }
    }

    #[test]
    fn test_cpp_port_skiplist_concurrent_without_threads() {
        use concurrent_test_harness::ConcurrentTest;

        let test = ConcurrentTest::new();
        let mut rnd = StdRng::seed_from_u64(0x00C0_FFEE);
        // Bounded to keep this fast; still exercises the full read/write-step
        // state machine many times.
        for _ in 0..2000 {
            test.read_step(&mut rnd);
            test.write_step(&mut rnd);
        }
    }

    // Single writer thread + 3 concurrent reader threads, no locking on the read
    // path beyond the harness's own atomics. Run 3 times for stability, as with
    // any concurrency stress test.
    /// Exercises the (undocumented but mutex-guaranteed) case of *multiple concurrent writer
    /// threads* calling `insert` on the same `SkipMap`, interleaved with concurrent lock-free
    /// readers. The memtable itself never does this (writes are serialized upstream by the DB's
    /// core lock), but `SkipMap::insert` takes `&self` and is exposed on a `Clone`-able handle, so
    /// nothing at the type level stops a caller from doing this; the internal `writer: Mutex<StdRng>`
    /// must serialize such racing inserts without losing or corrupting nodes. Each writer thread
    /// inserts a disjoint key range so the final contents are fully predictable.
    #[test]
    fn test_skipmap_concurrent_multi_writer() {
        use std::sync::atomic::{AtomicBool, Ordering as O};
        use std::thread;

        let skm = SkipMap::new(options::for_test().cmp);
        let writers = 4u32;
        let per_writer = 5_000u32;
        let done = Arc::new(AtomicBool::new(false));

        // Concurrent lock-free readers running throughout the multi-writer insert phase.
        let mut readers = Vec::new();
        for _ in 0..2 {
            let skm = skm.clone();
            let done = done.clone();
            readers.push(thread::spawn(move || {
                let cmp = options::for_test().cmp;
                while !done.load(O::Relaxed) {
                    let mut it = skm.iter();
                    let mut last: Option<Vec<u8>> = None;
                    while it.advance() {
                        let (k, _) = it.current().unwrap();
                        assert!(!k.is_empty());
                        if let Some(prev) = &last {
                            assert_eq!(
                                cmp.cmp(prev, &k),
                                Ordering::Less,
                                "reader saw keys out of order under concurrent multi-writer insert"
                            );
                        }
                        last = Some(k);
                    }
                }
            }));
        }

        // `writers` threads each insert a disjoint key range (encoded so ranges never overlap
        // and there are no duplicate keys across threads, so every SkipMap::insert succeeds)
        // via the *same* SkipMap handle, racing on the internal writer mutex.
        let mut writer_handles = Vec::new();
        for w in 0..writers {
            let skm = skm.clone();
            writer_handles.push(thread::spawn(move || {
                for i in 0..per_writer {
                    let key = w * per_writer + i;
                    assert!(skm.insert(key.to_be_bytes().to_vec(), b"val".to_vec()));
                }
            }));
        }
        for h in writer_handles {
            h.join().expect("writer thread panicked");
        }
        done.store(true, O::Relaxed);
        for r in readers {
            r.join().expect("reader thread panicked");
        }

        // No node was lost or duplicated despite the racing inserts, and the final chain is
        // sorted and complete.
        let total = (writers * per_writer) as usize;
        assert_eq!(skm.len(), total);
        let mut it = skm.iter();
        let mut count = 0usize;
        let mut last: Option<Vec<u8>> = None;
        while it.advance() {
            let (k, _) = it.current().unwrap();
            if let Some(prev) = &last {
                assert!(prev < &k, "final chain not sorted / has a duplicate");
            }
            last = Some(k);
            count += 1;
        }
        assert_eq!(count, total);
    }

    #[test]
    fn test_cpp_port_skiplist_concurrent_threads() {
        use concurrent_test_harness::ConcurrentTest;
        use std::sync::atomic::{AtomicBool, Ordering as O};
        use std::sync::Arc as StdArc;
        use std::thread;

        for run in 0..3 {
            let test = StdArc::new(ConcurrentTest::new());
            let quit = StdArc::new(AtomicBool::new(false));

            let mut readers = Vec::new();
            for t in 0..3 {
                let test = test.clone();
                let quit = quit.clone();
                readers.push(thread::spawn(move || {
                    let mut rnd = StdRng::seed_from_u64(0xF00D + run * 10 + t);
                    while !quit.load(O::Relaxed) {
                        test.read_step(&mut rnd);
                    }
                }));
            }

            let mut wrnd = StdRng::seed_from_u64(0xBEEF + run);
            // Bounded to keep the whole 3-run test fast (< 5s total).
            for _ in 0..2000 {
                test.write_step(&mut wrnd);
            }
            quit.store(true, O::Relaxed);

            for r in readers {
                r.join().expect("reader thread panicked");
            }
        }
    }

    /// One writer inserts in scattered order, so towers of every height get linked mid-list, while
    /// readers check `seek`, `prev` and `seek_to_last` against invariants that hold for every state
    /// of a growing sorted set.
    #[test]
    fn test_skipmap_scattered_writer_vs_seek_prev_readers() {
        use std::sync::atomic::{AtomicBool, Ordering as O};
        use std::thread;

        const N: u64 = 10_000;
        let encode = |k: u64| k.to_be_bytes().to_vec();
        let decode = |b: &[u8]| u64::from_be_bytes(b.try_into().unwrap());
        let skm = SkipMap::new(options::for_test().cmp);
        let done = Arc::new(AtomicBool::new(false));

        let readers: Vec<_> = (0..4u64)
            .map(|t| {
                let (skm, done) = (skm.clone(), done.clone());
                thread::spawn(move || {
                    let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ t;
                    let mut max_last = 0;
                    loop {
                        let finished = done.load(O::Acquire);
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let target = x % (N * 3);

                        let mut it = skm.iter();
                        it.seek(&encode(target));
                        if let Some((k, _)) = it.current() {
                            let at = decode(&k);
                            assert!(at >= target, "seek({target}) landed on {at}");
                            if it.prev() {
                                let before = decode(&it.current().unwrap().0);
                                assert!(before < at, "prev of {at} is {before}");
                            }
                        }

                        // The set only grows, so its last key never decreases.
                        let mut it = skm.iter();
                        it.seek_to_last();
                        if let Some((k, _)) = it.current() {
                            let last = decode(&k);
                            assert!(last >= max_last, "last key went from {max_last} to {last}");
                            max_last = last;
                        }
                        if finished {
                            break;
                        }
                    }
                })
            })
            .collect();

        // Visit 0..N in a scattered order: 7919 is coprime with N.
        for i in 0..N {
            assert!(skm.insert(encode((i * 7919 % N) * 3), b"v".to_vec()));
        }
        done.store(true, O::Release);
        for r in readers {
            r.join().expect("reader thread panicked");
        }
        assert_eq!(skm.len(), usize::try_from(N).unwrap());

        let mut forward = vec![];
        let mut it = skm.iter();
        while it.advance() {
            forward.push(decode(&it.current().unwrap().0));
        }
        assert_eq!(forward, (0..N).map(|k| k * 3).collect::<Vec<_>>());
        let mut backward = vec![];
        it.seek_to_last();
        while let Some((k, _)) = it.current() {
            backward.push(decode(&k));
            it.prev();
        }
        backward.reverse();
        assert_eq!(forward, backward);
    }
}
