use crate::db::db_impl::DBInner;
use crate::db::snapshot::Snapshot;
use crate::db::version::Version;
use crate::util::cmp::Cmp;
use crate::util::error::{Result, Status};
use crate::util::key_types::{InternalKey, LookupKey, UserKeyBuf, ValueType};
use crate::util::merging_iter::MergingIter;
use crate::util::types::{LdbIterator, Shared};

use std::cmp::Ordering;
use std::fmt;
use std::iter::FusedIterator;
use std::mem;
use std::sync::{Arc, Weak};

// An `i32` because `rand` (0.9+) does not sample the platform-dependent `isize`.
const READ_BYTES_PERIOD: i32 = 1 << 20;

/// Where a `DBIterator` is.
enum State {
    BeforeFirst,
    /// On the visible entry the merged iterator is at.
    Forward,
    /// Moving backward: on the newest visible version of `key`, whose value is `val`. The merged
    /// iterator is before all of `key`'s entries.
    Reverse {
        key: UserKeyBuf,
        val: Vec<u8>,
    },
    Exhausted,
    /// Stopped at a read error or at an entry that could not be parsed; see `DBIterator`.
    Stopped(Status),
}

/// A cursor over the contents of a database, as of the snapshot it was created at.
///
/// A new iterator is before the first entry: [`next`](DBIterator::next) moves it to the first
/// entry, and each further call to the next one. [`seek`](DBIterator::seek),
/// [`seek_to_first`](DBIterator::seek_to_first) and [`seek_to_last`](DBIterator::seek_to_last)
/// position it directly, and [`prev`](DBIterator::prev) moves it backward. While it is
/// [`valid`](DBIterator::valid), [`key`](DBIterator::key) and [`value`](DBIterator::value) borrow
/// the entry it is on. Once it moves past either end, it stays invalid until it is positioned
/// again by a seek.
///
/// ```
/// # let db = rusty_leveldb::DB::open("cursor", rusty_leveldb::in_memory()).unwrap();
/// # db.put(b"a", b"1").unwrap();
/// # db.put(b"b", b"2").unwrap();
/// let mut iter = db.new_iter().unwrap();
/// while iter.next() {
///     println!("{:?} => {:?}", iter.key().unwrap(), iter.value().unwrap());
/// }
/// iter.status().unwrap();
///
/// iter.seek_to_last();
/// assert_eq!(iter.key(), Some(&b"b"[..]));
/// assert!(iter.prev());
/// assert_eq!(iter.key(), Some(&b"a"[..]));
/// ```
///
/// [`try_next`](DBIterator::try_next) and [`entries`](DBIterator::entries) iterate with owned
/// entries instead.
///
/// # Read errors
///
/// If part of the database cannot be read (e.g. a table block fails its checksum), the iterator
/// stops there: it becomes invalid as if it had reached the end, and [`DBIterator::status`]
/// returns the error. `status()` is `Err` exactly when the iterator stopped at an error, so check
/// it once iteration ends, or use [`DBIterator::try_next`], which returns the error itself.
/// [`DBIterator::next`] returning `false` does not by itself mean the data was exhausted.
///
/// Everything the iterator yielded before stopping is correct: the entries form a prefix of the
/// complete scan (a suffix when iterating backwards). The cut-off can come earlier than the damaged
/// block's first key: the scan stops as soon as any table reaches the damaged block, so entries of
/// other tables that sort before that block may not have been yielded yet.
///
/// The error is sticky: seeking or restarting the iterator does not clear it, so open a new
/// iterator to read around the damage (e.g. by seeking past it).
///
/// This differs from LevelDB, whose iterators record the error but carry on past the damaged
/// block. Carrying on can present an older version of a key as current, because the newer version
/// was in the block that could not be read; stopping rules that out.
pub struct DBIterator {
    // A user comparator.
    cmp: Arc<dyn Cmp + Send + Sync>,
    // Read samples are charged through the DB, which may already be dropped.
    db: Weak<DBInner>,
    iter: MergingIter,
    // By holding onto a snapshot, we make sure that the iterator iterates over the state at the
    // point of its creation.
    ss: Snapshot,
    // By holding a strong reference to the version this iterator was built from, we keep that
    // version registered as "live" in the VersionSet (see VersionSet::live_files), which prevents
    // delete_obsolete_files from deleting the sstables this iterator still reads. Without it, a
    // compaction that supersedes and drops the version would let its files be deleted
    // mid-iteration.
    _version: Shared<Version>,
    byte_count: isize,

    state: State,
    // While scanning forward: a user key whose entries are hidden by a newer one.
    skip: UserKeyBuf,
}

impl DBIterator {
    pub(crate) fn new(
        cmp: Arc<dyn Cmp + Send + Sync>,
        db: Weak<DBInner>,
        iter: MergingIter,
        ss: Snapshot,
        version: Shared<Version>,
    ) -> DBIterator {
        DBIterator {
            cmp,
            db,
            iter,
            ss,
            _version: version,
            byte_count: random_period(),

            state: State::BeforeFirst,
            skip: UserKeyBuf::default(),
        }
    }

    /// Returns whether the iterator is on an entry.
    #[must_use]
    pub fn valid(&self) -> bool {
        LdbIterator::valid(self)
    }

    /// Moves to the next entry, or to the first one if the iterator is new. Returns whether the
    /// iterator is on an entry afterwards: `false` once it has moved past the last entry, where it
    /// stays until a seek, or when it stopped at a read error (see [`DBIterator::status`]).
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> bool {
        self.advance()
    }

    /// Moves to the previous entry. Returns whether the iterator is on an entry afterwards:
    /// `false` once it has moved before the first entry, where it stays until a seek, or when it
    /// is not on an entry.
    pub fn prev(&mut self) -> bool {
        LdbIterator::prev(self)
    }

    /// Moves to the first entry whose key is at or after `key`; the iterator is invalid if there
    /// is none.
    pub fn seek(&mut self, key: &[u8]) {
        LdbIterator::seek(self, key);
    }

    /// Moves to the first entry; the iterator is invalid if the database is empty.
    pub fn seek_to_first(&mut self) {
        LdbIterator::seek_to_first(self);
    }

    /// Moves to the last entry; the iterator is invalid if the database is empty.
    pub fn seek_to_last(&mut self) {
        LdbIterator::seek_to_last(self);
    }

    /// Returns the key of the entry the iterator is on.
    #[must_use]
    pub fn key(&self) -> Option<&[u8]> {
        LdbIterator::key(self)
    }

    /// Returns the value of the entry the iterator is on.
    #[must_use]
    pub fn value(&self) -> Option<&[u8]> {
        LdbIterator::value(self)
    }

    /// Returns a copy of the entry the iterator is on.
    #[must_use]
    pub fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        LdbIterator::current(self)
    }

    /// Returns the error that stopped the iteration, if any; see [`DBIterator`].
    ///
    /// # Errors
    ///
    /// Returns the read error, or the error parsing a stored key, that stopped the iterator. The
    /// error is sticky: every later call returns it too.
    pub fn status(&self) -> Result<()> {
        LdbIterator::status(self)
    }

    /// Moves to the next entry (see [`next`](DBIterator::next)) and returns a copy of it, but
    /// reports a read error instead of ending the iteration: `Ok(None)` means every entry has been
    /// returned.
    ///
    /// # Errors
    ///
    /// Returns the error that stopped the iterator (see [`DBIterator`]); once it has stopped,
    /// every call returns that error.
    pub fn try_next(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        match LdbIterator::next(self) {
            Some(kv) => Ok(Some(kv)),
            None => self.status().map(|()| None),
        }
    }

    /// Turns the iterator into a standard [`Iterator`] over `(key, value)` entries in key order.
    ///
    /// If the iterator is positioned on an entry (e.g. after a [`seek`](DBIterator::seek)), that
    /// entry is yielded first, followed by the ones after it. Otherwise (a fresh iterator, or one
    /// that ran past either end) iteration starts from the first entry. A read error ends the
    /// iteration: it is yielded once as the last item, and `None` follows.
    ///
    /// ```
    /// # let db = rusty_leveldb::DB::open("entries", rusty_leveldb::in_memory()).unwrap();
    /// # db.put(b"k", b"v").unwrap();
    /// for entry in db.new_iter().unwrap().entries() {
    ///     let (key, value) = entry.unwrap();
    ///     assert_eq!((&key[..], &value[..]), (&b"k"[..], &b"v"[..]));
    /// }
    /// ```
    #[must_use = "iterators are lazy and do nothing unless consumed"]
    pub fn entries(mut self) -> impl FusedIterator<Item = Result<(Vec<u8>, Vec<u8>)>> {
        if !self.valid() {
            self.seek_to_first();
        }
        // `try_next` advances before reading, so it would skip the entry the iterator is on.
        let mut current = self.current();
        let mut done = false;
        std::iter::from_fn(move || {
            if done {
                return None;
            }
            if let Some(kv) = current.take() {
                return Some(Ok(kv));
            }
            let next = self.try_next().transpose();
            done = !matches!(next, Some(Ok(_)));
            next
        })
        .fuse()
    }

    /// Counts `len` bytes read at `key` against `byte_count`, recording a read sample once per
    /// `READ_BYTES_PERIOD` bytes on average, which may schedule a seek compaction (see
    /// `DBInner::record_read_sample`). Takes the fields it needs, so that `key` can be borrowed
    /// from the merged iterator.
    fn record_read_sample(
        byte_count: &mut isize,
        db: &Weak<DBInner>,
        key: &InternalKey,
        len: usize,
    ) {
        // `len` is the size of one entry, far below `isize::MAX`; saturate rather than wrap.
        *byte_count = byte_count.saturating_sub(isize::try_from(len).unwrap_or(isize::MAX));
        if *byte_count < 0 {
            if let Some(db) = db.upgrade() {
                db.record_read_sample(key);
            }
            while *byte_count < 0 {
                *byte_count += random_period();
            }
        }
    }

    /// The state once the merged iterator has run out of entries: exhausted, or stopped if a read
    /// error ended it.
    fn ran_out(&self) -> State {
        match self.iter.status() {
            Ok(()) => State::Exhausted,
            Err(e) => State::Stopped(e),
        }
    }

    /// Moves to the first visible entry at or after the one the merged iterator is at. With
    /// `skipping`, the entries of user keys up to `self.skip` are hidden.
    fn find_next_user_entry(&mut self, mut skipping: bool) -> bool {
        while let Some((key, val)) = self.iter.current_entry() {
            let key = InternalKey::from_bytes(key);
            Self::record_read_sample(&mut self.byte_count, &self.db, key, key.len() + val.len());
            let entry = match key.parse() {
                Ok(entry) => entry,
                Err(e) => {
                    self.state = State::Stopped(e);
                    return false;
                }
            };

            // Skip keys with a sequence number after our snapshot.
            if entry.seq <= self.ss.sequence() {
                match entry.value_type {
                    ValueType::TypeDeletion => {
                        // Mark current (deleted) key to be skipped.
                        self.skip.assign(entry.user_key);
                        skipping = true;
                    }
                    ValueType::TypeValue => {
                        let hidden = skipping
                            && self
                                .cmp
                                .cmp(entry.user_key.as_bytes(), self.skip.as_bytes())
                                <= Ordering::Equal;
                        if !hidden {
                            self.state = State::Forward;
                            return true;
                        }
                    }
                }
            }
            self.iter.advance();
        }
        self.state = self.ran_out();
        false
    }

    /// Moves backward from the entry the merged iterator is at to the newest visible version of
    /// the first user key that has one. `key` and `val` are buffers for that entry.
    fn find_prev_user_entry(&mut self, mut key: UserKeyBuf, mut val: Vec<u8>) -> bool {
        let mut value_type = ValueType::TypeDeletion;

        // Going backward, a user key's entries come oldest first. Each visible one replaces the
        // previous in key/val (a deletion clears them), until an entry of a smaller user key shows
        // that the last one seen was the newest.
        while let Some((ikey, ival)) = self.iter.current_entry() {
            let ikey = InternalKey::from_bytes(ikey);
            Self::record_read_sample(
                &mut self.byte_count,
                &self.db,
                ikey,
                ikey.len() + ival.len(),
            );
            let entry = match ikey.parse() {
                Ok(entry) => entry,
                Err(e) => {
                    self.state = State::Stopped(e);
                    return false;
                }
            };

            if entry.seq <= self.ss.sequence() {
                if value_type != ValueType::TypeDeletion
                    && self.cmp.cmp(entry.user_key.as_bytes(), key.as_bytes()) == Ordering::Less
                {
                    // We found a non-deleted entry for a previous key (in the previous iteration)
                    break;
                }
                value_type = entry.value_type;
                if value_type == ValueType::TypeDeletion {
                    key.clear();
                    val.clear();
                } else {
                    key.assign(entry.user_key);
                    val.clear();
                    val.extend_from_slice(ival);
                }
            }
            self.iter.prev();
        }

        self.state = if !self.iter.valid() && self.iter.status().is_err() {
            // The error may have come before a newer version of `key`.
            self.ran_out()
        } else if value_type == ValueType::TypeDeletion {
            State::Exhausted
        } else {
            State::Reverse { key, val }
        };
        self.valid()
    }
}

impl LdbIterator for DBIterator {
    fn advance(&mut self) -> bool {
        match mem::replace(&mut self.state, State::Exhausted) {
            State::BeforeFirst => {
                self.seek_to_first();
                self.valid()
            }
            State::Forward => {
                // Skip the other entries of the current user key.
                let key = self
                    .iter
                    .key()
                    .expect("the merged iterator is on the entry");
                self.skip.assign(InternalKey::from_bytes(key).user_key());
                self.iter.advance();
                self.find_next_user_entry(true)
            }
            State::Reverse { key, .. } => {
                // The merged iterator is before `key`'s entries: move to the first of them, and
                // skip them.
                self.skip = key;
                if self.iter.valid() {
                    self.iter.advance();
                } else {
                    self.iter.seek_to_first();
                }
                self.find_next_user_entry(true)
            }
            state @ (State::Exhausted | State::Stopped(_)) => {
                self.state = state;
                false
            }
        }
    }
    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        match &self.state {
            State::Forward => {
                let (key, val) = self.iter.current_entry()?;
                Some((InternalKey::from_bytes(key).user_key().as_bytes(), val))
            }
            State::Reverse { key, val } => Some((key.as_bytes(), val)),
            _ => None,
        }
    }
    fn prev(&mut self) -> bool {
        match mem::replace(&mut self.state, State::Exhausted) {
            State::Forward => {
                // Move the merged iterator before the current user key's entries.
                let mut key = mem::take(&mut self.skip);
                let current = self
                    .iter
                    .key()
                    .expect("the merged iterator is on the entry");
                key.assign(InternalKey::from_bytes(current).user_key());
                loop {
                    self.iter.prev();
                    let Some(prev_key) = self.iter.key() else {
                        self.state = self.ran_out();
                        return false;
                    };
                    let prev_key = InternalKey::from_bytes(prev_key).user_key();
                    if self.cmp.cmp(prev_key.as_bytes(), key.as_bytes()) == Ordering::Less {
                        break;
                    }
                }
                self.find_prev_user_entry(key, Vec::new())
            }
            State::Reverse { key, val } => self.find_prev_user_entry(key, val),
            state => {
                self.state = state;
                false
            }
        }
    }
    fn valid(&self) -> bool {
        matches!(self.state, State::Forward | State::Reverse { .. })
    }
    fn seek(&mut self, to: &[u8]) {
        if let State::Stopped(_) = self.state {
            return;
        }
        self.iter.seek(
            LookupKey::new(to, self.ss.sequence())
                .internal_key()
                .as_bytes(),
        );
        self.find_next_user_entry(false);
    }
    fn seek_to_first(&mut self) {
        if let State::Stopped(_) = self.state {
            return;
        }
        self.iter.seek_to_first();
        self.find_next_user_entry(false);
    }
    fn seek_to_last(&mut self) {
        if let State::Stopped(_) = self.state {
            return;
        }
        self.iter.seek_to_last();
        let key = mem::take(&mut self.skip);
        self.find_prev_user_entry(key, Vec::new());
    }
    /// Moves the iterator before the first entry, unless it is stopped (see `DBIterator`).
    fn reset(&mut self) {
        if let State::Stopped(_) = self.state {
            return;
        }
        self.iter.reset();
        self.state = State::BeforeFirst;
    }

    fn status(&self) -> Result<()> {
        match &self.state {
            State::Stopped(e) => Err(e.clone()),
            _ => Ok(()),
        }
    }
}

impl fmt::Debug for DBIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DBIterator")
            .field("snapshot", &self.ss)
            .field("valid", &self.valid())
            .finish_non_exhaustive()
    }
}

fn random_period() -> isize {
    isize::try_from(rand::random_range(0..2 * READ_BYTES_PERIOD))
        .expect("isize is at least 32 bits wide on every supported target")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::db_impl::testutil::*;
    use crate::db::db_impl::DB;
    use crate::options;
    use crate::util::error::StatusCode;
    use crate::util::test_util::LdbIteratorIter;
    use crate::util::types::SequenceNumber;

    #[derive(PartialEq)]
    enum Direction {
        Forward,
        Reverse,
    }

    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::iter::FromIterator;

    #[test]
    fn db_iter_basic_test() {
        let db = build_db().0;
        let mut iter = db.new_iter().unwrap();

        // keys and values come from make_version(); they are each the latest entry.
        let keys: &[&[u8]] = &[
            b"aaa", b"aab", b"aax", b"aba", b"bab", b"bba", b"cab", b"cba",
        ];
        let vals: &[&[u8]] = &[
            b"val1", b"val2", b"val2", b"val3", b"val4", b"val5", b"val2", b"val3",
        ];

        let mut found = vec![];
        for (k, v) in keys.iter().zip(vals.iter()) {
            assert!(iter.advance());
            assert_eq!((k.to_vec(), v.to_vec()), iter.current().unwrap());
            let entry = db.get(k).expect("key returned by iterator is in database");
            assert_eq!(v.to_vec(), entry);
            found.push((k.to_vec(), v.to_vec()));
        }

        assert_eq!(found.len(), keys.len());
    }

    #[test]
    fn db_iter_reset() {
        let db = build_db().0;
        let mut iter = db.new_iter().unwrap();

        assert!(iter.advance());
        assert!(iter.valid());
        iter.reset();
        assert!(!iter.valid());
        assert!(iter.advance());
        assert!(iter.valid());
    }

    #[test]
    fn db_iter_test_fwd_backwd() {
        let db = build_db().0;
        let mut iter = db.new_iter().unwrap();

        // keys and values come from make_version(); they are each the latest entry.
        let keys: &[&[u8]] = &[
            b"aaa", b"aab", b"aax", b"aba", b"bab", b"bba", b"cab", b"cba",
        ];
        let vals: &[&[u8]] = &[
            b"val1", b"val2", b"val2", b"val3", b"val4", b"val5", b"val2", b"val3",
        ];

        // This specifies the direction that the iterator should move to. Based on this, an index
        // into keys/vals is incremented/decremented so that we get a nice test checking iterator
        // move correctness.
        let dirs: &[Direction] = &[
            Direction::Forward,
            Direction::Forward,
            Direction::Forward,
            Direction::Reverse,
            Direction::Reverse,
            Direction::Reverse,
            Direction::Forward,
            Direction::Forward,
            Direction::Reverse,
            Direction::Forward,
            Direction::Forward,
            Direction::Forward,
            Direction::Forward,
        ];
        let mut i = 0;
        iter.advance();
        for d in dirs {
            assert_eq!(
                (keys[i].to_vec(), vals[i].to_vec()),
                iter.current().unwrap()
            );
            match *d {
                Direction::Forward => {
                    assert!(iter.advance());
                    i += 1;
                }
                Direction::Reverse => {
                    assert!(iter.prev());
                    i -= 1;
                }
            }
        }
    }

    #[test]
    fn db_iter_test_seek() {
        let db = build_db().0;
        let mut iter = db.new_iter().unwrap();

        // gca is the deleted entry.
        let keys: &[&[u8]] = &[b"aab", b"aaa", b"cab", b"eaa", b"aaa", b"iba", b"fba"];
        let vals: &[&[u8]] = &[
            b"val2", b"val1", b"val2", b"val1", b"val1", b"val2", b"val3",
        ];

        for (k, v) in keys.iter().zip(vals.iter()) {
            eprintln!("{:?}", String::from_utf8(k.to_vec()).unwrap());
            iter.seek(k);
            assert_eq!((k.to_vec(), v.to_vec()), iter.current().unwrap());
        }

        // seek past last.
        iter.seek(b"xxx");
        assert!(!iter.valid());
        iter.seek(b"aab");
        assert!(iter.valid());

        // Seek skips over deleted entry.
        iter.seek(b"gca");
        assert!(iter.valid());
        assert_eq!((b"gda".to_vec(), b"val5".to_vec()), iter.current().unwrap());
    }

    #[test]
    fn db_iter_deleted_entry_not_returned() {
        let db = build_db().0;
        let mut iter = db.new_iter().unwrap();
        let must_not_appear = b"gca";

        for (k, _) in LdbIteratorIter::wrap(&mut iter) {
            assert_ne!(k.as_slice(), must_not_appear);
        }
    }

    #[test]
    fn db_iter_deleted_entry_not_returned_memtable() {
        let db = build_db().0;

        db.put(b"xyz", b"123").unwrap();
        db.delete(b"xyz").unwrap();

        let mut iter = db.new_iter().unwrap();
        let must_not_appear = b"xyz";

        for (k, _) in LdbIteratorIter::wrap(&mut iter) {
            assert_ne!(k.as_slice(), must_not_appear);
        }
    }

    #[test]
    fn db_iter_repeated_open_close() {
        let opt;
        {
            let (db, opt_) = build_db();
            opt = opt_;

            db.put(b"xx1", b"111").unwrap();
            db.put(b"xx2", b"112").unwrap();
            db.put(b"xx3", b"113").unwrap();
            db.put(b"xx4", b"114").unwrap();
            db.delete(b"xx2").unwrap();
        }

        {
            let db = DB::open("db", opt.clone()).unwrap();
            db.put(b"xx4", b"222").unwrap();
        }

        {
            let db = DB::open("db", opt).unwrap();

            let ss = db.get_snapshot();
            // xx5 should not be visible.
            db.put(b"xx5", b"223").unwrap();

            let expected: HashMap<Vec<u8>, Vec<u8>> = HashMap::from_iter(vec![
                (b"xx1".to_vec(), b"111".to_vec()),
                (b"xx4".to_vec(), b"222".to_vec()),
                (b"aaa".to_vec(), b"val1".to_vec()),
                (b"cab".to_vec(), b"val2".to_vec()),
            ]);
            let non_existing: HashSet<Vec<u8>> =
                HashSet::from_iter(vec![b"gca".to_vec(), b"xx2".to_vec(), b"xx5".to_vec()]);

            let mut iter = db.new_iter_at(&ss).unwrap();
            for (k, v) in LdbIteratorIter::wrap(&mut iter) {
                if let Some(ev) = expected.get(&k) {
                    assert_eq!(ev, &v);
                }
                assert!(!non_existing.contains(&k));
            }
        }
    }

    fn entries_db() -> DB {
        let db = DB::open("entries", options::for_test()).unwrap();
        for k in [b"a", b"b", b"c"] {
            db.put(k, k).unwrap();
        }
        db
    }

    fn keys(iter: DBIterator) -> Vec<Vec<u8>> {
        iter.entries().map(|e| e.unwrap().0).collect()
    }

    #[test]
    fn db_iter_entries_from_fresh_iterator() {
        let db = entries_db();
        assert_eq!(keys(db.new_iter().unwrap()), [b"a", b"b", b"c"]);
    }

    #[test]
    fn db_iter_entries_start_at_the_seeked_entry() {
        let db = entries_db();
        let mut iter = db.new_iter().unwrap();
        iter.seek(b"b");
        assert_eq!(keys(iter), [b"b", b"c"]);

        let mut iter = db.new_iter().unwrap();
        iter.seek_to_last();
        iter.prev();
        assert_eq!(keys(iter), [b"b", b"c"]);
    }

    #[test]
    fn db_iter_entries_restart_when_not_positioned() {
        let db = entries_db();
        let mut iter = db.new_iter().unwrap();
        while iter.advance() {}
        assert!(!iter.valid());
        assert_eq!(keys(iter), [b"a", b"b", b"c"]);

        let mut iter = db.new_iter().unwrap();
        iter.seek(b"z");
        assert!(!iter.valid());
        assert_eq!(keys(iter), [b"a", b"b", b"c"]);
    }

    #[test]
    fn db_iter_entries_is_fused() {
        let db = entries_db();
        let mut entries = db.new_iter().unwrap().entries();
        assert_eq!(entries.by_ref().count(), 3);
        assert!(entries.next().is_none());
        assert!(entries.next().is_none());
    }

    /// A `DBIterator` over `entries` (internal keys, in order) at sequence number 10.
    fn iter_over(entries: Vec<(Vec<u8>, Vec<u8>)>) -> DBIterator {
        use crate::db::snapshot::SnapshotList;
        use crate::db::version::testutil::make_version;
        use crate::util::cmp::{DefaultCmp, InternalKeyCmp};
        use crate::util::test_util::TestLdbIter;
        use crate::util::types::share;

        let entries: Vec<(&'static [u8], &'static [u8])> = entries
            .into_iter()
            .map(|(k, v)| (&*k.leak(), &*v.leak()))
            .collect();
        let iter = MergingIter::new(
            Arc::new(InternalKeyCmp(Arc::new(DefaultCmp))),
            vec![Box::new(TestLdbIter::new(entries))],
        );
        DBIterator::new(
            Arc::new(DefaultCmp),
            Weak::new(),
            iter,
            SnapshotList::new().new_snapshot(SequenceNumber::of(10)),
            share(make_version().0),
        )
    }

    /// An entry whose key does not parse stops the iteration with `Corruption`. It used to read
    /// as a deletion, which hid the older versions of its key.
    #[test]
    fn db_iter_stops_at_unparseable_key() {
        use integer_encoding::FixedInt;

        let ikey = |k: &[u8], seq| {
            LookupKey::new(k, SequenceNumber::of(seq))
                .internal_key()
                .as_bytes()
                .to_vec()
        };
        let mut corrupt = b"b".to_vec();
        corrupt.extend_from_slice(&((2u64 << 8) | 0x42).encode_fixed_vec());
        let entries = vec![
            (ikey(b"a", 3), b"a".to_vec()),
            (corrupt, b"bad".to_vec()),
            (ikey(b"b", 1), b"b".to_vec()),
            (ikey(b"c", 1), b"c".to_vec()),
        ];

        let mut iter = iter_over(entries.clone());
        assert!(iter.next());
        assert_eq!(iter.current(), Some((b"a".to_vec(), b"a".to_vec())));
        assert!(!iter.next());
        assert_eq!(iter.status().unwrap_err().code, StatusCode::Corruption);
        // The error is sticky, across reset() too.
        iter.reset();
        assert!(!iter.advance());
        iter.seek_to_first();
        assert!(!iter.valid());
        iter.seek(b"c");
        assert!(!iter.valid());
        assert_eq!(iter.status().unwrap_err().code, StatusCode::Corruption);

        let mut iter = iter_over(entries);
        iter.seek(b"b");
        assert!(!iter.valid());
        assert_eq!(iter.status().unwrap_err().code, StatusCode::Corruption);
    }

    /// LevelDB never writes sequence number 0, but an entry with it is visible in both
    /// directions; scanning backward used to skip it.
    #[test]
    fn db_iter_sequence_zero_is_visible_both_ways() {
        let ikey = |k: &[u8]| {
            LookupKey::new(k, SequenceNumber::ZERO)
                .internal_key()
                .as_bytes()
                .to_vec()
        };
        let a = (b"a".to_vec(), b"1".to_vec());
        let b = (b"b".to_vec(), b"2".to_vec());
        let entries = vec![(ikey(b"a"), a.1.clone()), (ikey(b"b"), b.1.clone())];

        let mut iter = iter_over(entries.clone());
        let forward: Vec<_> = LdbIteratorIter::wrap(&mut iter).collect();
        assert_eq!(forward, vec![a.clone(), b.clone()]);

        let mut iter = iter_over(entries);
        iter.seek_to_last();
        assert_eq!(iter.current(), Some(b));
        iter.prev();
        assert_eq!(iter.current(), Some(a));
        iter.prev();
        assert!(!iter.valid());
        assert!(iter.status().is_ok());
    }

    #[test]
    fn db_iter_is_fused() {
        let db = entries_db();
        let mut iter = db.new_iter().unwrap();
        while iter.advance() {}
        assert!(!iter.advance());
        assert!(!iter.prev());
        assert!(!iter.valid());

        iter.seek_to_first();
        assert!(!iter.prev());
        assert!(!iter.valid());
        assert!(!iter.advance());

        iter.seek(b"z");
        assert!(!iter.advance());
        iter.reset();
        assert!(iter.next());
        assert_eq!(iter.current(), Some((b"a".to_vec(), b"a".to_vec())));
    }

    // Stepping back onto a deleted key that is the first one used to return true while leaving the
    // iterator invalid.
    #[test]
    fn db_iter_prev_onto_tombstone_returns_valid() {
        let db = entries_db();
        db.delete(b"a").unwrap();
        let mut iter = db.new_iter().unwrap();
        iter.seek(b"b");
        assert!(!iter.prev());
        assert!(!iter.valid());
        assert!(iter.status().is_ok());

        iter.seek_to_last();
        assert!(iter.prev());
        assert_eq!(iter.current(), Some((b"b".to_vec(), b"b".to_vec())));
        assert!(!iter.prev());
        assert!(!iter.valid());
    }

    #[test]
    fn db_iter_allow_empty_key() {
        let opt = options::for_test();
        let db = DB::open("db", opt).unwrap();
        assert!(!db.new_iter().unwrap().next());
        db.put(&[], &[]).unwrap();
        assert!(db.new_iter().unwrap().next());
    }
}
