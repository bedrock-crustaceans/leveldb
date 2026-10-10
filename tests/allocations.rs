//! Reading a database iterator's entries by reference must not allocate per entry.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use rusty_leveldb::{in_memory, Options, DB};

/// Counts each thread's allocations in its `ALLOCATIONS`, so that tests running in parallel do not
/// see each other's.
struct CountingAlloc;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

fn count() {
    // A thread's local storage may already be gone while it exits.
    let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
}

// SAFETY: every method forwards to `System` with its arguments unchanged; counting allocates
// nothing (a const-initialised thread-local `Cell`) and so cannot re-enter the allocator.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count();
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract, which we pass on verbatim.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `alloc`/`realloc` above, i.e. from `System`, with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count();
        // SAFETY: as for `dealloc`; the caller upholds `realloc`'s contract for `new_size`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

/// The number of allocations `f` makes on this thread.
fn allocations(f: impl FnOnce()) -> usize {
    let before = ALLOCATIONS.with(Cell::get);
    f();
    ALLOCATIONS.with(Cell::get) - before
}

const ENTRIES: usize = 2000;

fn db(flush: bool) -> DB {
    let db = DB::open(
        "allocations",
        Options {
            compaction_mode: rusty_leveldb::CompactionMode::Manual,
            ..in_memory()
        },
    )
    .unwrap();
    for i in 0..ENTRIES {
        db.put(format!("key{i:06}").as_bytes(), &[b'v'; 32])
            .unwrap();
    }
    if flush {
        db.flush().unwrap();
    }
    db
}

/// Scans `db` forward and backward through borrowed entries; returns the allocations of each scan.
fn scan(db: &DB) -> (usize, usize) {
    let mut iter = db.new_iter().unwrap();
    let mut bytes = 0;
    let forward = allocations(|| {
        while iter.next() {
            bytes += iter.key().unwrap().len() + iter.value().unwrap().len();
        }
    });
    let backward = allocations(|| {
        iter.seek_to_last();
        while let (Some(key), Some(value)) = (iter.key(), iter.value()) {
            bytes += key.len() + value.len();
            iter.prev();
        }
    });
    assert_eq!(bytes, 2 * ENTRIES * (9 + 32));
    (forward, backward)
}

// One allocation per entry would make thousands; what remains is setup, buffers that grow, and the
// occasional read sample.

#[test]
fn memtable_scan_does_not_allocate_per_entry() {
    let (forward, backward) = scan(&db(false));
    assert!(
        forward < ENTRIES / 20,
        "{forward} allocations for {ENTRIES} entries"
    );
    assert!(
        backward < ENTRIES / 20,
        "{backward} allocations for {ENTRIES} entries"
    );
}

#[test]
fn table_scan_allocates_per_block_only() {
    let (forward, backward) = scan(&db(true));
    // Each data block of about 4 KiB holds some 70 entries; loading one allocates a few times.
    assert!(
        forward < ENTRIES / 8,
        "{forward} allocations for {ENTRIES} entries"
    );
    assert!(
        backward < ENTRIES / 8,
        "{backward} allocations for {ENTRIES} entries"
    );
}
