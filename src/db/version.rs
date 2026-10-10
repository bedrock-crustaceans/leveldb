use crate::db::table_cache::TableCache;
use crate::options::Options;
use crate::table::table_reader::TableIterator;
use crate::util::cmp::{Cmp, InternalKeyCmp};
use crate::util::error::{Result, Status};
use crate::util::key_types::{
    debug_internal_key, InternalKey, LookupKey, UserKey, UserKeyBuf, ValueType,
};
use crate::util::types::{FileMetaData, FileNum, LdbIterator, Level, PerLevel, SequenceNumber};

use std::cmp::Ordering;
use std::default::Default;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::sync::Arc;

/// FileMetaHandle is a reference-counted FileMetaData, shared by every Version that holds the file.
/// Only its seek budget changes after creation, and that is atomic.
pub type FileMetaHandle = Arc<FileMetaData>;

/// Contains statistics about seeks occurred in a file.
pub struct GetStats {
    /// The file to charge a seek to, and its level.
    file: Option<(FileMetaHandle, Level)>,
}

pub struct Version {
    table_cache: Arc<TableCache>,
    user_cmp: Arc<dyn Cmp + Send + Sync>,
    max_file_size: usize,
    pub files: PerLevel<Vec<FileMetaHandle>>,

    /// A file that has exhausted its seeks, and its level.
    pub file_to_compact: Option<(FileMetaHandle, Level)>,
    /// The level most in need of a size compaction, and its score: it needs one if the score is
    /// at least 1.
    pub size_compaction: Option<(Level, f64)>,
}

/// A user-key range whose `None` bounds are unbounded.
type UserRange = (Option<UserKeyBuf>, Option<UserKeyBuf>);

/// An overlapping_inputs search result: either a widened range to search again, or the
/// overlapping files.
struct DoSearchResult(Option<UserRange>, Vec<FileMetaHandle>);

impl Version {
    pub fn new(cache: Arc<TableCache>, opt: &Options) -> Version {
        Version {
            table_cache: cache,
            user_cmp: opt.cmp.clone(),
            max_file_size: opt.max_file_size,
            files: Default::default(),
            file_to_compact: None,
            size_compaction: None,
        }
    }

    pub fn num_level_bytes(&self, l: Level) -> usize {
        total_size(self.files[l].iter())
    }

    pub fn num_level_files(&self, l: Level) -> usize {
        self.files[l].len()
    }

    /// get returns the value for the specified key using the persistent tables contained in this
    /// Version; see `TableLookup::get`.
    #[cfg(test)]
    pub fn get(&self, key: &InternalKey) -> Result<(Option<Vec<u8>>, GetStats)> {
        self.lookup(key).get(key)
    }

    /// lookup captures the tables that may hold `key`, so that they can be searched without
    /// borrowing (or locking) this Version. The caller must keep the Version alive until the
    /// search is done, or its files may be deleted as obsolete.
    pub fn lookup(&self, key: &InternalKey) -> TableLookup {
        TableLookup {
            levels: self.get_overlapping(key),
            table_cache: self.table_cache.clone(),
            user_cmp: self.user_cmp.clone(),
        }
    }

    /// get_overlapping returns the files overlapping key in each level.
    fn get_overlapping(&self, key: &InternalKey) -> PerLevel<Vec<FileMetaHandle>> {
        let mut levels: PerLevel<Vec<FileMetaHandle>> = Default::default();
        let ikey = key;
        let ukey = key.user_key();
        let icmp = InternalKeyCmp(self.user_cmp.clone());

        let files = &self.files[Level::ZERO];
        levels[Level::ZERO].reserve(files.len());
        for f in files {
            let (fsmallest, flargest) = (f.smallest.user_key(), f.largest.user_key());
            if icmp.user_compare(ukey, fsmallest) >= Ordering::Equal
                && icmp.user_compare(ukey, flargest) <= Ordering::Equal
            {
                levels[Level::ZERO].push(f.clone());
            }
        }
        // Sort by newest first.
        levels[Level::ZERO].sort_by_key(|f| std::cmp::Reverse(f.num));

        Level::all().skip(1).for_each(|level| {
            let files = &self.files[level];
            if let Some(ix) = find_file(&icmp, files, ikey) {
                let fsmallest = files[ix].smallest.user_key();
                if icmp.user_compare(ukey, fsmallest) >= Ordering::Equal {
                    levels[level].push(files[ix].clone());
                }
            }
        });

        levels
    }

    /// level_summary returns a summary of the distribution of tables and bytes in this version.
    pub fn level_summary(&self) -> String {
        let mut acc = String::with_capacity(256);
        for (level, fs) in self.files.iter_levels() {
            if fs.is_empty() {
                continue;
            }
            let filedesc: Vec<(FileNum, usize)> = fs.iter().map(|f| (f.num, f.size)).collect();
            let desc = format!(
                "level {}: {} files, {} bytes ({:?}); ",
                level,
                fs.len(),
                total_size(fs.iter()),
                filedesc
            );
            acc.push_str(&desc);
        }
        acc
    }

    /// debug_string lists every level and its files, one per line, as
    /// ` <number>:<size>[<smallest> .. <largest>]` (LevelDB's `Version::DebugString`).
    pub fn debug_string(&self) -> String {
        let mut acc = String::new();
        for (level, files) in self.files.iter_levels() {
            acc.push_str(&format!("--- level {level} ---\n"));
            for f in files {
                acc.push_str(&format!(
                    " {}:{}[{} .. {}]\n",
                    f.num,
                    f.size,
                    debug_internal_key(&f.smallest),
                    debug_internal_key(&f.largest)
                ));
            }
        }
        acc
    }

    pub fn pick_memtable_output_level(
        &self,
        min: &(impl AsRef<UserKey> + ?Sized),
        max: &(impl AsRef<UserKey> + ?Sized),
    ) -> Level {
        let (min, max) = (min.as_ref(), max.as_ref());
        let mut level = Level::ZERO;
        if !self.overlap_in_level(level, Some(min), Some(max)) {
            // Go to next level as long as there is no overlap in that level and a limited overlap
            // in the next-higher level.
            let start = LookupKey::new(min, SequenceNumber::MAX);
            let limit = LookupKey::new_full(max, SequenceNumber::ZERO, ValueType::TypeDeletion);

            const MAX_MEM_COMPACT_LEVEL: Level = Level::new(2).unwrap();
            while level < MAX_MEM_COMPACT_LEVEL {
                let Some(next) = level.next() else {
                    break;
                };
                if self.overlap_in_level(next, Some(min), Some(max)) {
                    break;
                }
                if let Some(grandparent) = next.next() {
                    let overlaps = self.overlapping_inputs(
                        grandparent,
                        Some(start.internal_key()),
                        Some(limit.internal_key()),
                    );
                    let size = total_size(overlaps.iter());
                    if size > max_grandparent_overlap_bytes(self.max_file_size) {
                        break;
                    }
                }
                level = next;
            }
        }
        level
    }

    /// record_read_sample returns true if there is a new file to be compacted. It is the `&mut self`
    /// convenience form of `sample_read` + `note_seek_compaction`.
    #[cfg(test)]
    pub fn record_read_sample(&mut self, key: &InternalKey) -> bool {
        match self.sample_read(key) {
            Some((file, level)) => self.note_seek_compaction(file, level),
            None => false,
        }
    }

    /// sample_read charges a seek to the first file overlapping `key` if more than one file
    /// overlaps it, and returns that file and its level once its seek budget is exhausted. The
    /// charge is atomic, so this needs only a read lock on the Version.
    pub fn sample_read(&self, key: &InternalKey) -> Option<(FileMetaHandle, Level)> {
        let mut contained_in = 0;
        let mut first_file = None;
        for (level, files) in self.get_overlapping(key).iter_levels() {
            if first_file.is_none() {
                first_file = files.first().map(|f| (f.clone(), level));
            }
            contained_in += files.len();
        }

        if contained_in > 1 {
            charge_seek(GetStats { file: first_file })
        } else {
            None
        }
    }

    /// update_stats updates the number of seeks, and remembers files with too many seeks as
    /// compaction candidates. It returns true if a compaction makes sense.
    ///
    /// This is the `&mut self` convenience path (used by tests). The concurrent-read path in
    /// DBInner::do_get instead calls the free `charge_seek`, which takes no Version lock, and only
    /// escalates to `note_seek_compaction` under a write lock when a candidate actually appears.
    #[cfg(test)]
    pub fn update_stats(&mut self, stats: GetStats) -> bool {
        if let Some((file, level)) = charge_seek(stats) {
            return self.note_seek_compaction(file, level);
        }
        false
    }

    /// note_seek_compaction records `file` (at `level`) as the next seek-compaction candidate,
    /// unless one is already pending. Requires a write lock on the Version. Returns true if the
    /// file was newly marked (i.e. a compaction is now warranted). Separated out so the lock-free
    /// read path can take the Version write lock only in the rare case a file's seek budget hits
    /// zero.
    pub fn note_seek_compaction(&mut self, file: FileMetaHandle, level: Level) -> bool {
        if self.file_to_compact.is_none() {
            self.file_to_compact = Some((file, level));
            return true;
        }
        false
    }

    /// max_next_level_overlapping_bytes returns how many bytes of tables are overlapped in l+1 by
    /// tables in l, for the maximum case.
    #[cfg(test)]
    fn max_next_level_overlapping_bytes(&self) -> usize {
        let mut max = 0;
        for lvl in Level::all().skip(1) {
            let Some(next) = lvl.next() else {
                break;
            };
            for f in &self.files[lvl] {
                let ols = self.overlapping_inputs(next, Some(&f.smallest), Some(&f.largest));
                let sum = total_size(ols.iter());
                if sum > max {
                    max = sum;
                }
            }
        }
        max
    }

    /// overlap_in_level returns true if the specified level's files overlap the range [smallest;
    /// largest]. A `None` bound leaves that end of the range unbounded.
    pub fn overlap_in_level<'a>(
        &self,
        level: Level,
        smallest: Option<&'a UserKey>,
        largest: Option<&'a UserKey>,
    ) -> bool {
        // Level-0 files may overlap each other and are not sorted by key, so EVERY file must be
        // checked; the binary-search variant is only valid for the disjoint, sorted levels > 0.
        // NOTE: swapping these two would let a fresh memtable flush be placed below an L0 file
        // holding an older version of the same key, making the stale version win reads after
        // compaction.
        if level == Level::ZERO {
            some_file_overlaps_range(
                &InternalKeyCmp(self.user_cmp.clone()),
                &self.files[level],
                smallest,
                largest,
            )
        } else {
            some_file_overlaps_range_disjoint(
                &InternalKeyCmp(self.user_cmp.clone()),
                &self.files[level],
                smallest,
                largest,
            )
        }
    }

    /// overlapping_inputs returns all files that may contain keys between begin and end. A `None`
    /// bound leaves that end of the range unbounded.
    pub fn overlapping_inputs(
        &self,
        level: Level,
        begin: Option<&InternalKey>,
        end: Option<&InternalKey>,
    ) -> Vec<FileMetaHandle> {
        let (mut ubegin, mut uend) = (
            begin.map(|k| k.user_key().to_owned()),
            end.map(|k| k.user_key().to_owned()),
        );

        loop {
            match do_search(self, level, ubegin, uend) {
                DoSearchResult(Some((newubegin, newuend)), _) => {
                    ubegin = newubegin;
                    uend = newuend;
                }
                DoSearchResult(None, result) => return result,
            }
        }

        // the actual search happens in this inner function. This is done to enhance the control
        // flow. It takes the smallest and largest user keys and returns a new pair of user keys if
        // the search range should be expanded, or a list of overlapping files.
        fn do_search(
            myself: &Version,
            level: Level,
            ubegin: Option<UserKeyBuf>,
            uend: Option<UserKeyBuf>,
        ) -> DoSearchResult {
            let mut inputs = vec![];
            for f in myself.files[level].iter() {
                let (fsmallest, flargest) = (f.smallest.user_key(), f.largest.user_key());
                // Skip files that are not overlapping.
                let block_before_current = ubegin.as_ref().is_some_and(|b| {
                    myself.user_cmp.cmp(flargest.as_bytes(), b.as_bytes()) == Ordering::Less
                });
                let block_after_current = uend.as_ref().is_some_and(|e| {
                    myself.user_cmp.cmp(fsmallest.as_bytes(), e.as_bytes()) == Ordering::Greater
                });
                let is_overlapping = !(block_before_current || block_after_current);
                if is_overlapping {
                    inputs.push(f.clone());
                    // In level 0, files may overlap each other. Check if the new file begins
                    // before ubegin or ends after uend, and expand the range, if so. Then, restart
                    // the search.
                    if level == Level::ZERO {
                        if ubegin.as_ref().is_some_and(|b| {
                            myself.user_cmp.cmp(fsmallest.as_bytes(), b.as_bytes())
                                == Ordering::Less
                        }) {
                            return DoSearchResult(
                                Some((Some(fsmallest.to_owned()), uend)),
                                inputs,
                            );
                        } else if uend.as_ref().is_some_and(|e| {
                            myself.user_cmp.cmp(flargest.as_bytes(), e.as_bytes())
                                == Ordering::Greater
                        }) {
                            return DoSearchResult(
                                Some((ubegin, Some(flargest.to_owned()))),
                                inputs,
                            );
                        }
                    }
                } else {
                    continue;
                }
            }
            DoSearchResult(None, inputs)
        }
    }

    /// new_concat_iter returns an iterator that iterates over the files in a level. Note that this
    /// only really makes sense for levels > 0.
    #[cfg(test)]
    fn new_concat_iter(&self, level: Level) -> VersionIter {
        new_version_iter(
            self.files[level].clone(),
            self.table_cache.clone(),
            self.user_cmp.clone(),
        )
    }

    /// new_iters returns a set of iterators that can be merged to yield all entries in this
    /// version.
    #[cfg(test)]
    pub fn new_iters(&self) -> Result<Vec<Box<dyn LdbIterator + Send>>> {
        self.tables().new_iters()
    }

    /// tables captures this Version's tables, so that iterators over them can be built without
    /// borrowing (or locking) this Version. The caller must keep the Version alive until the
    /// iterators are dropped, or their files may be deleted as obsolete.
    pub fn tables(&self) -> VersionTables {
        VersionTables {
            files: self.files.clone(),
            table_cache: self.table_cache.clone(),
            user_cmp: self.user_cmp.clone(),
        }
    }
}

/// All tables of a Version, captured by `Version::tables`.
pub struct VersionTables {
    files: PerLevel<Vec<FileMetaHandle>>,
    table_cache: Arc<TableCache>,
    user_cmp: Arc<dyn Cmp + Send + Sync>,
}

impl VersionTables {
    /// approximate_offset returns the approximate byte offset of `key` in the captured tables, as
    /// if they were laid end to end, level by level. Tables that `key` falls inside are opened to
    /// look up its offset.
    pub fn approximate_offset(&self, key: &InternalKey) -> usize {
        let cmp = InternalKeyCmp(self.user_cmp.clone());
        let mut offset = 0;
        for (level, files) in self.files.iter_levels() {
            for f in files {
                // f.largest/smallest and `key` are INTERNAL keys; they must be compared with the
                // internal-key comparator. Comparing them with the raw user comparator would treat
                // the 8-byte tag as ordinary key bytes: for a range limit at the file's largest
                // user key the MAX_SEQUENCE lookup tag compares *greater* bytewise, so the whole
                // file size would be added instead of the in-table offset of that key's block.
                if cmp.compare(&f.largest, key) <= Ordering::Equal {
                    offset += f.size;
                } else if cmp.compare(&f.smallest, key) == Ordering::Greater {
                    if level > Level::ZERO {
                        break;
                    }
                } else {
                    if let Ok(tbl) = self.table_cache.get_table(f.num) {
                        offset += tbl.approx_offset_of(key.as_bytes());
                    }
                }
            }
        }
        offset
    }

    /// new_iters returns a set of iterators that can be merged to yield all entries in the
    /// captured tables. Level-0 tables are opened here; the other levels open theirs as they are
    /// iterated.
    pub fn new_iters(self) -> Result<Vec<Box<dyn LdbIterator + Send>>> {
        let [level0, rest @ ..] = self.files.into_array();
        let mut iters: Vec<Box<dyn LdbIterator + Send>> = vec![];
        for f in &level0 {
            let f_num = f.num;
            iters.push(Box::new(self.table_cache.get_table(f_num)?.iter()));
        }

        for files in rest {
            if !files.is_empty() {
                iters.push(Box::new(new_version_iter(
                    files,
                    self.table_cache.clone(),
                    self.user_cmp.clone(),
                )));
            }
        }

        Ok(iters)
    }
}

/// The tables a point lookup must consult, captured from a Version by `Version::lookup`.
pub struct TableLookup {
    levels: PerLevel<Vec<FileMetaHandle>>,
    table_cache: Arc<TableCache>,
    user_cmp: Arc<dyn Cmp + Send + Sync>,
}

impl TableLookup {
    /// get searches the captured tables for `key`.
    ///
    /// The returned GetStats records the first file that was read if at least two files were
    /// consulted, whether the key was found, deleted or missing. DBImpl::do_get charges that file
    /// a seek, which is what drives seek-compaction.
    pub fn get(&self, key: &InternalKey) -> Result<(Option<Vec<u8>>, GetStats)> {
        let ikey = key;
        let ukey = ikey.user_key();

        let mut stats = GetStats { file: None };
        let mut first_file: Option<(FileMetaHandle, Level)> = None;

        for (level, files) in self.levels.iter_levels() {
            for f in files {
                // The first file read is charged once a second file has to be consulted.
                if stats.file.is_none() {
                    if let Some(first) = first_file.take() {
                        stats.file = Some(first);
                    } else {
                        first_file = Some((f.clone(), level));
                    }
                }

                // The table hands over the next-bigger entry. Since lookups use InternalKey, the
                // found entry's user key must be checked against the target.
                // A read error (corrupt block, checksum mismatch, failed decompression) must
                // propagate; only a genuine miss (`Ok(None)`) continues the search, otherwise
                // undecodable data would masquerade as an absent key.
                let table = self.table_cache.get_table(f.num)?;
                // No need to check the sequence number; get_with() will not return an entry with a
                // higher sequence number than the one in the supplied key.
                let found = table.get_with(ikey.as_bytes(), |k, v| {
                    let parsed = match InternalKey::from_bytes(k).parse() {
                        Ok(parsed) => parsed,
                        // As in LevelDB, an unparseable entry is corruption, not a miss.
                        Err(e) => return Some(Err(e)),
                    };
                    if self
                        .user_cmp
                        .cmp(parsed.user_key.as_bytes(), ukey.as_bytes())
                        != Ordering::Equal
                    {
                        return None;
                    }
                    Some(Ok(match parsed.value_type {
                        ValueType::TypeValue => Some(v.to_vec()),
                        // The key itself has been deleted; stop looking.
                        ValueType::TypeDeletion => None,
                    }))
                })?;
                if let Some(value) = found {
                    return Ok((value?, stats));
                }
            }
        }
        Ok((None, stats))
    }
}

/// charge_seek atomically charges the seek recorded in `stats` against the file it points at: it
/// decrements the file's seek budget first, then tests whether the budget has hit zero. The
/// decrement is done through the shared FileMetaHandle (the `AtomicUsize`), so it needs no lock on
/// the Version.
///
/// NOTE: the decrement is guarded to fire only while the budget is `> 0`, since `allowed_seeks` is
/// unsigned and must not underflow. `fetch_update` returns Err when the closure yields None
/// (budget already 0); that is expected and ignored.
///
/// Returns `Some((file, level))` when the file just exhausted its allowed seeks and should be
/// marked as a compaction candidate by the caller (via `Version::note_seek_compaction` under a
/// write lock); `None` otherwise.
pub(crate) fn charge_seek(stats: GetStats) -> Option<(FileMetaHandle, Level)> {
    let (file, level) = stats.file?;
    // Relaxed: allowed_seeks is a self-contained budget counter; no other memory is
    // published through it, and the candidate is re-validated under the write lock.
    let _ =
        file.allowed_seeks
            .fetch_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed, |s| {
                if s > 0 {
                    Some(s - 1)
                } else {
                    None
                }
            });
    if file.allowed_seeks.load(AtomicOrdering::Relaxed) != 0 {
        return None;
    }
    Some((file, level))
}

/// new_version_iter returns an iterator over the entries in the specified ordered list of table
/// files.
pub fn new_version_iter(
    files: Vec<FileMetaHandle>,
    cache: Arc<TableCache>,
    ucmp: Arc<dyn Cmp + Send + Sync>,
) -> VersionIter {
    VersionIter {
        files,
        cache,
        cmp: InternalKeyCmp(ucmp),
        pos: VersionIterPos::BeforeFirst,
        verify_checksums: false,
    }
}

/// Where a `VersionIter` is.
enum VersionIterPos {
    BeforeFirst,
    /// On an entry of the table of file `.0`, which `.1` iterates over (and is valid).
    At(usize, Box<TableIterator>),
    Exhausted,
    /// Stopped by a table that could not be opened or read.
    Failed(Status),
}

/// VersionIter iterates over the entries in an ordered list of table files (specifically, for
/// example, the tables in a level).
///
/// Note that VersionIter returns entries of type Deletion.
pub struct VersionIter {
    // NOTE: could change this to Rc to support modification of the file set after creation of the
    // iterator, but Versions should be immutable.
    files: Vec<FileMetaHandle>,
    cache: Arc<TableCache>,
    cmp: InternalKeyCmp,

    pos: VersionIterPos,
    /// Whether to verify block checksums whatever the tables' options say.
    verify_checksums: bool,
}

/// How `VersionIter::settle` positions a table iterator it moves on to.
#[derive(Clone, Copy)]
enum Toward {
    /// At the first entry of following tables.
    Next,
    /// At the last entry of preceding tables.
    Prev,
}

impl VersionIter {
    /// Makes the iterator verify block checksums whatever the tables' options say (see
    /// `Table::verifying_iter`).
    pub fn verifying_checksums(mut self) -> VersionIter {
        self.verify_checksums = true;
        self
    }

    fn failed(&self) -> bool {
        matches!(self.pos, VersionIterPos::Failed(_))
    }

    /// Returns an iterator over the table of file `ix`, or the error opening it.
    fn open_table(&self, ix: usize) -> Result<TableIterator> {
        let tbl = self.cache.get_table(self.files[ix].num)?;
        Ok(if self.verify_checksums {
            tbl.verifying_iter()
        } else {
            tbl.iter()
        })
    }

    /// Positions the iterator on `iter`, the table of file `ix`, if it is valid. Otherwise moves
    /// on through the tables in direction `toward` (LevelDB's `SkipEmptyDataBlocks*`), stopping at
    /// a table that cannot be opened or read, or exhausting the iterator past the last table.
    /// Returns whether the iterator is on an entry.
    fn settle(&mut self, mut ix: usize, mut iter: Box<TableIterator>, toward: Toward) -> bool {
        loop {
            if iter.valid() {
                self.pos = VersionIterPos::At(ix, iter);
                return true;
            }
            if let Err(e) = iter.status() {
                self.pos = VersionIterPos::Failed(e);
                return false;
            }
            let next = match toward {
                Toward::Next => Some(ix + 1).filter(|&next| next < self.files.len()),
                Toward::Prev => ix.checked_sub(1),
            };
            let Some(next) = next else {
                self.pos = VersionIterPos::Exhausted;
                return false;
            };
            ix = next;
            *iter = match self.open_table(ix) {
                Ok(iter) => iter,
                Err(e) => {
                    self.pos = VersionIterPos::Failed(e);
                    return false;
                }
            };
            match toward {
                Toward::Next => iter.advance(),
                Toward::Prev => {
                    iter.seek_to_last();
                    iter.valid()
                }
            };
        }
    }

    /// Opens the table of file `ix`, positions it with `position`, and settles on it.
    fn start_at(
        &mut self,
        ix: usize,
        position: impl FnOnce(&mut TableIterator),
        toward: Toward,
    ) -> bool {
        match self.open_table(ix) {
            Ok(mut iter) => {
                position(&mut iter);
                self.settle(ix, Box::new(iter), toward)
            }
            Err(e) => {
                self.pos = VersionIterPos::Failed(e);
                false
            }
        }
    }
}

impl LdbIterator for VersionIter {
    fn advance(&mut self) -> bool {
        match std::mem::replace(&mut self.pos, VersionIterPos::Exhausted) {
            VersionIterPos::BeforeFirst if self.files.is_empty() => false,
            VersionIterPos::BeforeFirst => self.start_at(
                0,
                |iter| {
                    iter.advance();
                },
                Toward::Next,
            ),
            VersionIterPos::At(ix, mut iter) => {
                iter.advance();
                self.settle(ix, iter, Toward::Next)
            }
            pos @ (VersionIterPos::Exhausted | VersionIterPos::Failed(_)) => {
                self.pos = pos;
                false
            }
        }
    }
    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        match &self.pos {
            VersionIterPos::At(_, iter) => iter.current_entry(),
            _ => None,
        }
    }
    fn seek(&mut self, key: &[u8]) {
        if self.failed() {
            return;
        }
        match find_file(&self.cmp, &self.files, InternalKey::from_bytes(key)) {
            Some(ix) => {
                self.start_at(ix, |iter| iter.seek(key), Toward::Next);
            }
            None => self.pos = VersionIterPos::Exhausted,
        }
    }
    fn reset(&mut self) {
        if !self.failed() {
            self.pos = VersionIterPos::BeforeFirst;
        }
    }
    fn valid(&self) -> bool {
        matches!(self.pos, VersionIterPos::At(..))
    }
    fn seek_to_last(&mut self) {
        if self.failed() {
            return;
        }
        match self.files.len().checked_sub(1) {
            Some(last) => {
                self.start_at(last, TableIterator::seek_to_last, Toward::Prev);
            }
            None => self.pos = VersionIterPos::Exhausted,
        }
    }
    fn prev(&mut self) -> bool {
        match std::mem::replace(&mut self.pos, VersionIterPos::Exhausted) {
            VersionIterPos::At(ix, mut iter) => {
                iter.prev();
                self.settle(ix, iter, Toward::Prev)
            }
            pos => {
                self.pos = pos;
                false
            }
        }
    }

    fn status(&self) -> Result<()> {
        match &self.pos {
            VersionIterPos::Failed(e) => Err(e.clone()),
            VersionIterPos::At(_, iter) => iter.status(),
            _ => Ok(()),
        }
    }
}

/// max_grandparent_overlap_bytes returns how many bytes of level+2 files a single level+1 output
/// file may overlap.
pub fn max_grandparent_overlap_bytes(max_file_size: usize) -> usize {
    10 * max_file_size
}

/// total_size returns the sum of sizes of the given files.
pub fn total_size<'a, I: Iterator<Item = &'a FileMetaHandle>>(files: I) -> usize {
    files.fold(0, |a, f| a + f.size)
}

/// key_is_after_file returns true if the given user key is larger than the largest key in f. An
/// unbounded (`None`) key is never after a file.
fn key_is_after_file(cmp: &InternalKeyCmp, key: Option<&UserKey>, f: &FileMetaHandle) -> bool {
    key.is_some_and(|k| cmp.user_compare(k, f.largest.user_key()) == Ordering::Greater)
}

/// key_is_before_file returns true if the given user key is smaller than the smallest key in f. An
/// unbounded (`None`) key is never before a file.
fn key_is_before_file(cmp: &InternalKeyCmp, key: Option<&UserKey>, f: &FileMetaHandle) -> bool {
    key.is_some_and(|k| cmp.user_compare(k, f.smallest.user_key()) == Ordering::Less)
}

/// find_file returns the index of the file in files that potentially contains the internal key
/// key. files must not overlap and be ordered ascendingly. If no file can contain the key, None is
/// returned.
fn find_file(cmp: &InternalKeyCmp, files: &[FileMetaHandle], key: &InternalKey) -> Option<usize> {
    let (mut left, mut right) = (0, files.len());
    while left < right {
        let mid = (left + right) / 2;
        if cmp.compare(&files[mid].largest, key) == Ordering::Less {
            left = mid + 1;
        } else {
            right = mid;
        }
    }
    if right < files.len() {
        Some(right)
    } else {
        None
    }
}

/// some_file_overlaps_range_disjoint returns true if any of the given disjoint files (i.e. level >
/// 1) contain keys in the range defined by the user keys [smallest; largest].
fn some_file_overlaps_range_disjoint(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    smallest: Option<&UserKey>,
    largest: Option<&UserKey>,
) -> bool {
    let ix = match smallest {
        Some(smallest) => {
            let ikey = LookupKey::new(smallest, SequenceNumber::MAX);
            find_file(cmp, files, ikey.internal_key())
        }
        None => (!files.is_empty()).then_some(0),
    };
    ix.is_some_and(|ix| !key_is_before_file(cmp, largest, &files[ix]))
}

/// some_file_overlaps_range returns true if any of the given possibly overlapping files contains
/// keys in the range [smallest; largest].
fn some_file_overlaps_range(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    smallest: Option<&UserKey>,
    largest: Option<&UserKey>,
) -> bool {
    for f in files {
        if !(key_is_after_file(cmp, smallest, f) || key_is_before_file(cmp, largest, f)) {
            return true;
        }
    }
    false
}

#[cfg(test)]
pub mod testutil {
    use super::*;
    use crate::db::table_cache::table_file_name;
    use crate::env::Env;
    use crate::options::{self, Options};
    use crate::table::table_builder::TableBuilder;
    use crate::util::cache::Cache;
    use crate::util::key_types::ValueType;
    use crate::util::types::{FileMetaData, FileNum};

    use std::path::Path;
    use std::sync::atomic::AtomicUsize;

    pub fn new_file(
        num: u64,
        smallest: &[u8],
        smallestix: u64,
        largest: &[u8],
        largestix: u64,
    ) -> FileMetaHandle {
        Arc::new(file_meta(num, smallest, smallestix, largest, largestix))
    }

    pub fn file_meta(
        num: u64,
        smallest: &[u8],
        smallestix: u64,
        largest: &[u8],
        largestix: u64,
    ) -> FileMetaData {
        FileMetaData {
            allowed_seeks: AtomicUsize::new(10),
            size: 163840,
            num: FileNum::of(num),
            smallest: LookupKey::new(smallest, SequenceNumber::of(smallestix))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(largest, SequenceNumber::of(largestix))
                .internal_key()
                .to_owned(),
        }
    }

    /// write_table creates a table with the given number and contents (must be sorted!) in the
    /// memenv. The sequence numbers given to keys start with startseq.
    pub fn write_table(
        me: &dyn Env,
        contents: &[(&[u8], &[u8], ValueType)],
        startseq: u64,
        num: u64,
    ) -> FileMetaHandle {
        let dst = me
            .open_writable_file(Path::new(&table_file_name("db", FileNum::of(num))))
            .unwrap();
        let mut seq = startseq;
        let keys: Vec<Vec<u8>> = contents
            .iter()
            .map(|&(k, _, typ)| {
                seq += 1;
                LookupKey::new_full(k, SequenceNumber::of(seq - 1), typ)
                    .internal_key()
                    .as_bytes()
                    .to_vec()
            })
            .collect();

        let mut tbl = TableBuilder::new(options::for_test(), dst);
        for i in 0..contents.len() {
            tbl.add(&keys[i], contents[i].1).unwrap();
            seq += 1;
        }

        Arc::new(FileMetaData {
            size: tbl.finish().unwrap(),
            ..file_meta(
                num,
                contents[0].0,
                startseq,
                contents[contents.len() - 1].0,
                startseq + (contents.len() - 1) as u64,
            )
        })
    }

    pub fn make_version() -> (Version, Options) {
        let opts = options::for_test();
        let env = opts.env.clone();

        // The different levels overlap in a sophisticated manner to be able to test compactions
        // and so on.
        // The sequence numbers are in "natural order", i.e. highest levels have lowest sequence
        // numbers.

        // Level 0 (overlapping)
        let f2: &[(&[u8], &[u8], ValueType)] = &[
            (b"aac", b"val1", ValueType::TypeDeletion),
            (b"aax", b"val2", ValueType::TypeValue),
            (b"aba", b"val3", ValueType::TypeValue),
            (b"bab", b"val4", ValueType::TypeValue),
            (b"bba", b"val5", ValueType::TypeValue),
        ];
        let t2 = write_table(env.as_ref(), f2, 26, 2);
        let f1: &[(&[u8], &[u8], ValueType)] = &[
            (b"aaa", b"val1", ValueType::TypeValue),
            (b"aab", b"val2", ValueType::TypeValue),
            (b"aac", b"val3", ValueType::TypeValue),
            (b"aba", b"val4", ValueType::TypeValue),
        ];
        let t1 = write_table(env.as_ref(), f1, 22, 1);
        // Level 1
        let f3: &[(&[u8], &[u8], ValueType)] = &[
            (b"aaa", b"val0", ValueType::TypeValue),
            (b"cab", b"val2", ValueType::TypeValue),
            (b"cba", b"val3", ValueType::TypeValue),
        ];
        let t3 = write_table(env.as_ref(), f3, 19, 3);
        let f4: &[(&[u8], &[u8], ValueType)] = &[
            (b"daa", b"val1", ValueType::TypeValue),
            (b"dab", b"val2", ValueType::TypeValue),
            (b"dba", b"val3", ValueType::TypeValue),
        ];
        let t4 = write_table(env.as_ref(), f4, 16, 4);
        let f5: &[(&[u8], &[u8], ValueType)] = &[
            (b"eaa", b"val1", ValueType::TypeValue),
            (b"eab", b"val2", ValueType::TypeValue),
            (b"fab", b"val3", ValueType::TypeValue),
        ];
        let t5 = write_table(env.as_ref(), f5, 13, 5);
        // Level 2
        let f6: &[(&[u8], &[u8], ValueType)] = &[
            (b"cab", b"val1", ValueType::TypeValue),
            (b"fab", b"val2", ValueType::TypeValue),
            (b"fba", b"val3", ValueType::TypeValue),
        ];
        let t6 = write_table(env.as_ref(), f6, 10, 6);
        let f7: &[(&[u8], &[u8], ValueType)] = &[
            (b"gaa", b"val1", ValueType::TypeValue),
            (b"gab", b"val2", ValueType::TypeValue),
            (b"gba", b"val3", ValueType::TypeValue),
            (b"gca", b"val4", ValueType::TypeDeletion),
            (b"gda", b"val5", ValueType::TypeValue),
        ];
        let t7 = write_table(env.as_ref(), f7, 5, 7);
        // Level 3 (2 * 2 entries, for iterator behavior).
        let f8: &[(&[u8], &[u8], ValueType)] = &[
            (b"haa", b"val1", ValueType::TypeValue),
            (b"hba", b"val2", ValueType::TypeValue),
        ];
        let t8 = write_table(env.as_ref(), f8, 3, 8);
        let f9: &[(&[u8], &[u8], ValueType)] = &[
            (b"iaa", b"val1", ValueType::TypeValue),
            (b"iba", b"val2", ValueType::TypeValue),
        ];
        let t9 = write_table(env.as_ref(), f9, 1, 9);

        let cache = TableCache::new(
            "db",
            options::sanitized(&opts),
            Arc::new(Cache::new(128)),
            100,
        );
        let mut v = Version::new(Arc::new(cache), &opts);
        v.files[Level::ZERO] = vec![t1, t2];
        v.files[Level::of(1)] = vec![t3, t4, t5];
        v.files[Level::of(2)] = vec![t6, t7];
        v.files[Level::of(3)] = vec![t8, t9];
        (v, opts)
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::*;
    use super::*;

    use crate::db::table_cache::table_file_name;
    use crate::options;
    use crate::util::cmp::DefaultCmp;
    use crate::util::error::{Result, StatusCode};
    use crate::util::key_types::InternalKeyBuf;
    use crate::util::merging_iter::MergingIter;
    use crate::util::test_util::{test_iterator_properties, LdbIteratorIter};

    #[test]
    fn test_version_concat_iter() {
        let v = make_version().0;

        let expected_entries = [0, 9, 8, 4];
        (1..4).for_each(|l| {
            let mut iter = v.new_concat_iter(Level::of(l));
            let iter = LdbIteratorIter::wrap(&mut iter);
            assert_eq!(iter.count(), expected_entries[l]);
        });
    }

    fn user_keys(iter: &mut VersionIter) -> Vec<Vec<u8>> {
        LdbIteratorIter::wrap(iter)
            .map(|(k, _)| InternalKeyBuf::from_vec(k).into_user_key().into_vec())
            .collect()
    }

    // A level iterator stops with an error at a table it cannot open, instead of ending the level
    // there as if it held no more entries.
    #[test]
    fn test_version_concat_iter_stops_at_missing_table() {
        let (v, opt) = make_version();
        // The middle one of L1's tables 3, 4 and 5.
        opt.env
            .delete(std::path::Path::new(&table_file_name("db", FileNum::of(4))))
            .unwrap();

        let mut iter = v.new_concat_iter(Level::of(1));
        assert_eq!(user_keys(&mut iter), vec![b"aaa", b"cab", b"cba"]);
        assert!(iter.status().is_err());
        iter.seek_to_first();
        assert!(!iter.valid());
        assert!(iter.status().is_err());

        let mut iter = v.new_concat_iter(Level::of(1));
        iter.seek(
            LookupKey::new(b"dab", SequenceNumber::MAX)
                .internal_key()
                .as_bytes(),
        );
        assert!(!iter.valid());
        assert!(iter.status().is_err());

        let mut iter = v.new_concat_iter(Level::of(1));
        iter.seek_to_last();
        let mut keys = 0;
        while iter.valid() {
            keys += 1;
            iter.prev();
        }
        assert_eq!(keys, 3);
        assert!(iter.status().is_err());
    }

    #[test]
    fn test_version_concat_iter_stops_at_corrupt_block() {
        use std::io::{Read, Write};

        let (v, opt) = make_version();
        let path = table_file_name("db", FileNum::of(4));
        let mut contents = vec![];
        opt.env
            .open_sequential_file(&path)
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        // The table's only data block starts at offset 0.
        contents[0] ^= 0x80;
        let mut f = opt.env.open_writable_file(&path).unwrap();
        f.write_all(&contents).unwrap();
        f.flush().unwrap();
        drop(f);

        let mut iter = v.new_concat_iter(Level::of(1));
        assert_eq!(user_keys(&mut iter), vec![b"aaa", b"cab", b"cba"]);
        let e = iter.status().unwrap_err();
        assert_eq!(e.code, StatusCode::Corruption, "{e}");
    }

    #[test]
    fn test_version_concat_iter_properties() {
        let v = make_version().0;
        let iter = v.new_concat_iter(Level::of(3));
        test_iterator_properties(iter);
    }

    // Level 1 holds three tables: running off either end must not restart in one of them.
    #[test]
    fn test_version_concat_iter_is_fused() {
        let v = make_version().0;
        let mut iter = v.new_concat_iter(Level::of(1));
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 9);
        assert!(!iter.valid());
        assert!(!iter.prev());
        assert!(!iter.advance());
        assert!(!iter.valid());

        iter.seek_to_first();
        assert!(iter.valid());
        assert!(!iter.prev());
        assert!(!iter.advance());
        assert!(!iter.valid());
        iter.reset();
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 9);
    }

    #[test]
    fn test_version_concat_iter_without_files() {
        let v = make_version().0;
        let mut iter = new_version_iter(vec![], v.table_cache.clone(), v.user_cmp.clone());
        assert!(!iter.advance());
        iter.seek_to_last();
        assert!(!iter.valid());
        iter.seek(
            LookupKey::new(b"a", SequenceNumber::MAX)
                .internal_key()
                .as_bytes(),
        );
        assert!(!iter.valid());
        assert!(iter.status().is_ok());
    }

    #[test]
    fn test_version_max_next_level_overlapping() {
        let v = make_version().0;
        assert_eq!(218, v.max_next_level_overlapping_bytes());
    }

    #[test]
    fn test_version_all_iters() {
        let v = make_version().0;
        let iters = v.new_iters().unwrap();
        let mut opt = options::for_test();
        opt.cmp = Arc::new(InternalKeyCmp(Arc::new(DefaultCmp)));

        let mut miter = MergingIter::new(opt.cmp.clone(), iters);
        assert_eq!(LdbIteratorIter::wrap(&mut miter).count(), 30);

        // Check that all elements are in order.
        let init = LookupKey::new(b"000", SequenceNumber::MAX);
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));
        LdbIteratorIter::wrap(&mut miter).fold(
            init.internal_key().as_bytes().to_vec(),
            |b, (k, _)| {
                assert!(cmp.cmp(&b, &k) == Ordering::Less);
                k
            },
        );
    }

    #[test]
    fn test_version_summary() {
        let v = make_version().0;
        let expected = "level 0: 2 files, 483 bytes ([(1, 232), (2, 251)]); level 1: 3 files, 651 \
                        bytes ([(3, 218), (4, 216), (5, 217)]); level 2: 2 files, 468 bytes ([(6, \
                        218), (7, 250)]); level 3: 2 files, 400 bytes ([(8, 200), (9, 200)]); ";
        assert_eq!(expected, &v.level_summary());
    }

    #[test]
    fn test_version_debug_string() {
        let v = make_version().0;
        let expected = "\
--- level 0 ---
 1:232['aaa' @ 22 : 1 .. 'aba' @ 25 : 1]
 2:251['aac' @ 26 : 1 .. 'bba' @ 30 : 1]
--- level 1 ---
 3:218['aaa' @ 19 : 1 .. 'cba' @ 21 : 1]
 4:216['daa' @ 16 : 1 .. 'dba' @ 18 : 1]
 5:217['eaa' @ 13 : 1 .. 'fab' @ 15 : 1]
--- level 2 ---
 6:218['cab' @ 10 : 1 .. 'fba' @ 12 : 1]
 7:250['gaa' @ 5 : 1 .. 'gda' @ 9 : 1]
--- level 3 ---
 8:200['haa' @ 3 : 1 .. 'hba' @ 4 : 1]
 9:200['iaa' @ 1 : 1 .. 'iba' @ 2 : 1]
--- level 4 ---
--- level 5 ---
--- level 6 ---
";
        assert_eq!(expected, v.debug_string());
    }

    #[test]
    fn test_version_get_simple() {
        let v = make_version().0;
        let cases: &[(&[u8], u64, Result<Option<Vec<u8>>>)] = &[
            (b"aaa", 1, Ok(None)),
            (b"aaa", 100, Ok(Some("val1".as_bytes().to_vec()))),
            (b"aaa", 21, Ok(Some("val0".as_bytes().to_vec()))),
            (b"aab", 0, Ok(None)),
            (b"aab", 100, Ok(Some("val2".as_bytes().to_vec()))),
            (b"aac", 100, Ok(None)),
            (b"aac", 25, Ok(Some("val3".as_bytes().to_vec()))),
            (b"aba", 100, Ok(Some("val3".as_bytes().to_vec()))),
            (b"aba", 25, Ok(Some("val4".as_bytes().to_vec()))),
            (b"daa", 100, Ok(Some("val1".as_bytes().to_vec()))),
            (b"dab", 1, Ok(None)),
            (b"dac", 100, Ok(None)),
            (b"gba", 100, Ok(Some("val3".as_bytes().to_vec()))),
            // deleted key
            (b"gca", 100, Ok(None)),
            (b"gbb", 100, Ok(None)),
        ];

        cases.iter().for_each(|c| {
            match v.get(LookupKey::new(c.0, SequenceNumber::of(c.1)).internal_key()) {
                Ok((Some(val), _)) => assert_eq!(c.2.as_ref().unwrap().as_ref().unwrap(), &val),
                Ok((None, _)) => assert!(c.2.as_ref().unwrap().as_ref().is_none()),
                Err(_) => assert!(c.2.is_err()),
            }
        });
    }

    /// A table entry whose key does not parse is corruption, as in LevelDB: it used to read as a
    /// deletion, which hid the older versions of its key.
    #[test]
    fn test_version_get_unparseable_key_is_corruption() {
        use crate::table::table_builder::TableBuilder;
        use crate::util::cache::Cache;
        use integer_encoding::FixedInt;

        let opt = options::for_test();
        let dst = opt
            .env
            .open_writable_file(std::path::Path::new(&table_file_name("db", FileNum::of(1))))
            .unwrap();
        // "k" at sequence number 5 with the unknown type byte 0x42, above a valid "k" at 3.
        let mut corrupt = b"k".to_vec();
        corrupt.extend_from_slice(&((5u64 << 8) | 0x42).encode_fixed_vec());
        let older = LookupKey::new(b"k", SequenceNumber::of(3));
        let mut tbl = TableBuilder::new(opt.clone(), dst);
        tbl.add(&corrupt, b"bad").unwrap();
        tbl.add(older.internal_key().as_bytes(), b"old").unwrap();
        let size = tbl.finish().unwrap();

        let cache = TableCache::new(
            "db",
            options::sanitized(&opt),
            Arc::new(Cache::new(128)),
            100,
        );
        let mut v = Version::new(Arc::new(cache), &opt);
        v.files[Level::of(1)] = vec![Arc::new(FileMetaData {
            size,
            smallest: InternalKeyBuf::from_vec(corrupt),
            largest: older.internal_key().to_owned(),
            ..file_meta(1, b"k", 5, b"k", 3)
        })];

        let lookup = LookupKey::new(b"k", SequenceNumber::of(10));
        let e = v.get(lookup.internal_key()).err().unwrap();
        assert_eq!(e.code, StatusCode::Corruption);
        // Below the corrupt entry, the older version is found as before.
        let lookup = LookupKey::new(b"k", SequenceNumber::of(4));
        assert_eq!(
            v.get(lookup.internal_key()).unwrap().0,
            Some(b"old".to_vec())
        );
    }

    #[test]
    fn test_version_get_charges_seek_on_miss_and_tombstone() {
        let (mut v, opt) = make_version();
        // "aay" lies within L0 files 2 and 1 and L1 file 3, but none of them holds it.
        let key = LookupKey::new(b"aay", SequenceNumber::of(100));
        let assert_charges_file_2 = |v: &Version| {
            let (value, stats) = v.get(key.internal_key()).unwrap();
            assert!(value.is_none());
            let (file, level) = stats.file.expect("seek must be charged");
            assert_eq!(2, file.num.get());
            assert_eq!(0, level.as_usize());
        };
        assert_charges_file_2(&v);

        // A tombstone for "aay" in L2 ends the same lookup on a deletion instead, hiding the
        // older value in L3.
        let tombstone = write_table(
            opt.env.as_ref(),
            &[(b"aay", b"", ValueType::TypeDeletion)],
            1,
            10,
        );
        v.files[Level::of(2)].insert(0, tombstone);
        let shadowed = write_table(
            opt.env.as_ref(),
            &[(b"aay", b"stale", ValueType::TypeValue)],
            0,
            11,
        );
        v.files[Level::of(3)].insert(0, shadowed);
        assert_charges_file_2(&v);
    }

    #[test]
    fn test_version_get_overlapping_basic() {
        let v = make_version().0;

        // Overlapped by tables 1 and 2.
        let ol = v.get_overlapping(LookupKey::new(b"aay", SequenceNumber::of(50)).internal_key());
        // Check that sorting order is newest-first in L0.
        assert_eq!(2, ol[Level::ZERO][0].num.get());
        // Check that table from L1 matches.
        assert_eq!(3, ol[Level::of(1)][0].num.get());

        let ol = v.get_overlapping(LookupKey::new(b"cb", SequenceNumber::of(50)).internal_key());
        assert_eq!(3, ol[Level::of(1)][0].num.get());
        assert_eq!(6, ol[Level::of(2)][0].num.get());

        let ol = v.get_overlapping(LookupKey::new(b"x", SequenceNumber::of(50)).internal_key());
        Level::all().for_each(|i| {
            assert!(ol[i].is_empty());
        });
    }

    #[test]
    fn test_version_overlap_in_level() {
        let v = make_version().0;

        for &(level, (k1, k2), want) in &[
            (0, ("000".as_bytes(), "003".as_bytes()), false),
            (0, ("aa0".as_bytes(), "abx".as_bytes()), true),
            (1, ("012".as_bytes(), "013".as_bytes()), false),
            (1, ("abc".as_bytes(), "def".as_bytes()), true),
            (2, ("xxx".as_bytes(), "xyz".as_bytes()), false),
            (2, ("gac".as_bytes(), "gaz".as_bytes()), true),
        ] {
            if want {
                assert!(v.overlap_in_level(Level::of(level), Some(k1.as_ref()), Some(k2.as_ref())));
            } else {
                assert!(!v.overlap_in_level(
                    Level::of(level),
                    Some(k1.as_ref()),
                    Some(k2.as_ref())
                ));
            }
        }
    }

    #[test]
    fn test_version_pick_memtable_output_level() {
        let v = make_version().0;

        for c in [
            ("000".as_bytes(), "abc".as_bytes(), 0),
            ("gab".as_bytes(), "hhh".as_bytes(), 1),
            ("000".as_bytes(), "111".as_bytes(), 2),
        ]
        .iter()
        {
            assert_eq!(c.2, v.pick_memtable_output_level(c.0, c.1).as_usize());
        }
    }

    #[test]
    fn test_version_pick_memtable_output_level_honours_max_file_size() {
        let (v, mut opt) = make_version();
        // A 3 MiB L2 file overlapping the memtable's range; L0 and L1 are empty.
        let grandparent = Arc::new(FileMetaData {
            size: 3 << 20,
            ..file_meta(10, b"b", 1, b"y", 1)
        });
        let mut pick = |max_file_size| {
            opt.max_file_size = max_file_size;
            let mut v = Version::new(v.table_cache.clone(), &opt);
            v.files[Level::of(2)] = vec![grandparent.clone()];
            v.pick_memtable_output_level(b"c", b"d").as_usize()
        };

        // Grandparent overlap is limited to 10 * max_file_size.
        assert_eq!(1, pick(1 << 20));
        assert_eq!(0, pick(100 << 10));
    }

    #[test]
    fn test_version_empty_user_key_is_not_unbounded() {
        let (mut v, _) = make_version();
        v.files = Default::default();
        v.files[Level::ZERO] = vec![new_file(10, b"m", 1, b"z", 1)];
        v.files[Level::of(1)] = vec![new_file(11, b"m", 1, b"z", 1)];
        let begin = LookupKey::new(b"", SequenceNumber::MAX);
        let end = LookupKey::new(b"", SequenceNumber::of(0));

        // "" is an ordinary user key that sorts before "m".
        for level in [Level::ZERO, Level::of(1)] {
            assert!(!v.overlap_in_level(level, Some(b"".as_ref()), Some(b"".as_ref())));
            let inputs =
                v.overlapping_inputs(level, Some(begin.internal_key()), Some(end.internal_key()));
            assert!(inputs.is_empty());
        }
        assert_eq!(2, v.pick_memtable_output_level(b"", b"").as_usize());
    }

    #[test]
    fn test_version_overlapping_inputs() {
        let v = make_version().0;

        time_test!("overlapping-inputs");
        {
            // Range is expanded in overlapping level-0 files.
            let from = LookupKey::new("aab".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("aae".as_bytes(), SequenceNumber::of(0));
            let r = v.overlapping_inputs(
                Level::ZERO,
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 2);
            assert_eq!(r[0].num.get(), 1);
            assert_eq!(r[1].num.get(), 2);
        }
        {
            let from = LookupKey::new("cab".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("cbx".as_bytes(), SequenceNumber::of(0));
            // expect one file.
            let r = v.overlapping_inputs(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 1);
            assert_eq!(r[0].num.get(), 3);
        }
        {
            let from = LookupKey::new("cab".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("ebx".as_bytes(), SequenceNumber::of(0));
            let r = v.overlapping_inputs(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            // Assert that correct number of files and correct files were returned.
            assert_eq!(r.len(), 3);
            assert_eq!(r[0].num.get(), 3);
            assert_eq!(r[1].num.get(), 4);
            assert_eq!(r[2].num.get(), 5);
        }
        {
            let from = LookupKey::new("hhh".as_bytes(), SequenceNumber::MAX);
            let to = LookupKey::new("ijk".as_bytes(), SequenceNumber::of(0));
            let r = v.overlapping_inputs(
                Level::of(2),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 0);
            let r = v.overlapping_inputs(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            );
            assert_eq!(r.len(), 0);
        }
    }

    #[test]
    fn test_version_record_read_sample() {
        let mut v = make_version().0;
        let k = LookupKey::new("aab".as_bytes(), SequenceNumber::MAX);
        let only_in_one = LookupKey::new("cax".as_bytes(), SequenceNumber::MAX);

        assert!(!v.record_read_sample(k.internal_key()));
        assert!(!v.record_read_sample(only_in_one.internal_key()));

        for fs in v.files.iter() {
            for f in fs {
                f.allowed_seeks.store(0, AtomicOrdering::SeqCst);
            }
        }
        assert!(v.record_read_sample(k.internal_key()));
    }

    #[test]
    fn test_version_update_stats_boundary() {
        // update_stats must decrement allowed_seeks first and only mark a compaction candidate
        // when allowed_seeks reaches exactly 0 -- never one seek early.
        let mut v = make_version().0;
        let f = new_file(99, b"aaa", 1, b"zzz", 1);
        f.allowed_seeks.store(3, AtomicOrdering::SeqCst);

        // First charge: 3 -> 2, no candidate yet.
        assert!(!v.update_stats(GetStats {
            file: Some((f.clone(), Level::of(1)))
        }));
        assert_eq!(f.allowed_seeks.load(AtomicOrdering::SeqCst), 2);
        assert!(v.file_to_compact.is_none());

        // Second charge: 2 -> 1, still no candidate.
        assert!(!v.update_stats(GetStats {
            file: Some((f.clone(), Level::of(1)))
        }));
        assert_eq!(f.allowed_seeks.load(AtomicOrdering::SeqCst), 1);
        assert!(v.file_to_compact.is_none());

        // Third charge: 1 -> 0, now the file becomes a compaction candidate.
        assert!(v.update_stats(GetStats {
            file: Some((f.clone(), Level::of(1)))
        }));
        assert_eq!(f.allowed_seeks.load(AtomicOrdering::SeqCst), 0);
        assert!(v.file_to_compact.is_some());
        assert_eq!(v.file_to_compact.as_ref().unwrap().0.num.get(), 99);
        assert_eq!(v.file_to_compact.as_ref().unwrap().1, Level::of(1));
    }

    #[test]
    fn test_version_get_first_file_hit_no_charge() {
        // When the value is found in the very first file searched (only one file actually read
        // for the result), no seek is charged -- stats.file is None.
        let v = make_version().0;
        // "daa"@100 is found immediately in the first (newest) overlapping file, L1 file 4.
        let key = LookupKey::new(b"daa", SequenceNumber::of(100));
        let (value, stats) = v.get(key.internal_key()).expect("get should not error");
        assert!(value.is_some(), "daa should be found");
        assert!(
            stats.file.is_none(),
            "no seek charge when the value is found in the first file read"
        );
    }

    #[test]
    fn test_version_record_read_sample_marks_candidate() {
        // A read sample over a key spanning more than one file charges the first file read and,
        // once allowed_seeks are exhausted, marks it as a compaction candidate.
        let mut v = make_version().0;
        // "aab" overlaps L0 file 1 and L1 file 3 -> contained_in > 1, so the first file (L0,
        // newest) is charged.
        let key = LookupKey::new(b"aab", SequenceNumber::MAX);

        let ol = v.get_overlapping(key.internal_key());
        let charged = ol.iter().find(|l| !l.is_empty()).map(|l| l[0].num).unwrap();
        let seeks = {
            // find allowed_seeks of the charged file
            let mut s = 0;
            for fs in v.files.iter() {
                for f in fs {
                    if f.num == charged {
                        s = f.allowed_seeks.load(AtomicOrdering::SeqCst);
                    }
                }
            }
            s
        };

        let mut warranted = false;
        for _ in 0..seeks {
            if v.record_read_sample(key.internal_key()) {
                warranted = true;
            }
        }
        assert!(
            warranted,
            "repeated read samples should eventually warrant a compaction"
        );
        assert!(v.file_to_compact.is_some());
        assert_eq!(v.file_to_compact.as_ref().unwrap().0.num, charged);
    }

    #[test]
    fn test_version_key_ordering() {
        time_test!();
        let fmh = new_file(1, &[1, 0, 0], 0, &[2, 0, 0], 1);
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));

        // Keys before file.
        for k in &[&[0][..], &[1], &[1, 0], &[0, 9, 9, 9]] {
            assert!(key_is_before_file(&cmp, Some(k.as_ref()), &fmh));
            assert!(!key_is_after_file(&cmp, Some(k.as_ref()), &fmh));
        }
        // Keys in file.
        for k in &[
            &[1, 0, 0][..],
            &[1, 0, 1],
            &[1, 2, 3, 4],
            &[1, 9, 9],
            &[2, 0, 0],
        ] {
            assert!(!key_is_before_file(&cmp, Some(k.as_ref()), &fmh));
            assert!(!key_is_after_file(&cmp, Some(k.as_ref()), &fmh));
        }
        // Keys after file.
        for k in &[&[2, 0, 1][..], &[9, 9, 9], &[9, 9, 9, 9]] {
            assert!(!key_is_before_file(&cmp, Some(k.as_ref()), &fmh));
            assert!(key_is_after_file(&cmp, Some(k.as_ref()), &fmh));
        }
    }

    #[test]
    fn test_version_file_overlaps() {
        time_test!();

        let files_disjoint = [
            new_file(1, &[2, 0, 0], 0, &[3, 0, 0], 1),
            new_file(2, &[3, 0, 1], 0, &[4, 0, 0], 1),
            new_file(3, &[4, 0, 1], 0, &[5, 0, 0], 1),
        ];
        let files_joint = [
            new_file(1, &[2, 0, 0], 0, &[3, 0, 0], 1),
            new_file(2, &[2, 5, 0], 0, &[4, 0, 0], 1),
            new_file(3, &[3, 5, 1], 0, &[5, 0, 0], 1),
        ];
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));

        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[2, 5, 0])),
            Some(UserKey::from_bytes(&[3, 1, 0]))
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[2, 5, 0])),
            Some(UserKey::from_bytes(&[7, 0, 0]))
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[0, 0])),
            Some(UserKey::from_bytes(&[2, 0, 0]))
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[0, 0])),
            Some(UserKey::from_bytes(&[7, 0, 0]))
        ));
        assert!(!some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[0, 0])),
            Some(UserKey::from_bytes(&[0, 5]))
        ));
        assert!(!some_file_overlaps_range(
            &cmp,
            &files_joint,
            Some(UserKey::from_bytes(&[6, 0])),
            Some(UserKey::from_bytes(&[7, 5]))
        ));

        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[2, 0, 1])),
            Some(UserKey::from_bytes(&[2, 5, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[3, 0, 1])),
            Some(UserKey::from_bytes(&[4, 9, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[2, 0, 1])),
            Some(UserKey::from_bytes(&[6, 5, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[0, 0, 1])),
            Some(UserKey::from_bytes(&[2, 5, 0]))
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[0, 0, 1])),
            Some(UserKey::from_bytes(&[6, 5, 0]))
        ));
        assert!(!some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[0, 0, 1])),
            Some(UserKey::from_bytes(&[0, 1]))
        ));
        assert!(!some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            Some(UserKey::from_bytes(&[6, 0, 1])),
            Some(UserKey::from_bytes(&[7, 0, 1]))
        ));
    }

    // -----------------------------------------------------------------------
    // Ports of the reference FindFile tests below.
    //
    // `Add(smallest, largest, smallest_seq=100, largest_seq=100)` maps to
    // `new_file`. `Find(key)` builds an InternalKey at seq 100 and looks it up,
    // returning files.len() when not found (`find_file` returns None in that
    // case). The reference passes nullptr for an unbounded boundary; the
    // `ff_overlaps*` helpers take `b""` in its place and map it to `None`.
    // The `disjoint` variant selects between `some_file_overlaps_range_disjoint`
    // (default, sorted non-overlapping files) and `some_file_overlaps_range`.
    // -----------------------------------------------------------------------

    fn ff_cmp() -> InternalKeyCmp {
        InternalKeyCmp(Arc::new(DefaultCmp))
    }

    fn ff_find(files: &[FileMetaHandle], key: &[u8]) -> usize {
        let cmp = ff_cmp();
        let target = LookupKey::new(key, SequenceNumber::of(100));
        find_file(&cmp, files, target.internal_key()).unwrap_or(files.len())
    }

    fn ff_bound(key: &[u8]) -> Option<&UserKey> {
        (!key.is_empty()).then_some(UserKey::from_bytes(key))
    }

    /// Overlaps with `disjoint_sorted_files_ = true` (the FindFileTest default).
    fn ff_overlaps(files: &[FileMetaHandle], smallest: &[u8], largest: &[u8]) -> bool {
        some_file_overlaps_range_disjoint(&ff_cmp(), files, ff_bound(smallest), ff_bound(largest))
    }

    /// Overlaps with `disjoint_sorted_files_ = false` (OverlappingFiles case).
    fn ff_overlaps_nondisjoint(files: &[FileMetaHandle], smallest: &[u8], largest: &[u8]) -> bool {
        some_file_overlaps_range(&ff_cmp(), files, ff_bound(smallest), ff_bound(largest))
    }

    #[test]
    fn test_find_file_empty() {
        let files: Vec<FileMetaHandle> = vec![];
        assert_eq!(0, ff_find(&files, b"foo"));
        assert!(!ff_overlaps(&files, b"a", b"z"));
        assert!(!ff_overlaps(&files, b"", b"z"));
        assert!(!ff_overlaps(&files, b"a", b""));
        assert!(!ff_overlaps(&files, b"", b""));
    }

    #[test]
    fn test_find_file_single() {
        let files = vec![new_file(1, b"p", 100, b"q", 100)];
        assert_eq!(0, ff_find(&files, b"a"));
        assert_eq!(0, ff_find(&files, b"p"));
        assert_eq!(0, ff_find(&files, b"p1"));
        assert_eq!(0, ff_find(&files, b"q"));
        assert_eq!(1, ff_find(&files, b"q1"));
        assert_eq!(1, ff_find(&files, b"z"));

        assert!(!ff_overlaps(&files, b"a", b"b"));
        assert!(!ff_overlaps(&files, b"z1", b"z2"));
        assert!(ff_overlaps(&files, b"a", b"p"));
        assert!(ff_overlaps(&files, b"a", b"q"));
        assert!(ff_overlaps(&files, b"a", b"z"));
        assert!(ff_overlaps(&files, b"p", b"p1"));
        assert!(ff_overlaps(&files, b"p", b"q"));
        assert!(ff_overlaps(&files, b"p", b"z"));
        assert!(ff_overlaps(&files, b"p1", b"p2"));
        assert!(ff_overlaps(&files, b"p1", b"z"));
        assert!(ff_overlaps(&files, b"q", b"q"));
        assert!(ff_overlaps(&files, b"q", b"q1"));

        assert!(!ff_overlaps(&files, b"", b"j"));
        assert!(!ff_overlaps(&files, b"r", b""));
        assert!(ff_overlaps(&files, b"", b"p"));
        assert!(ff_overlaps(&files, b"", b"p1"));
        assert!(ff_overlaps(&files, b"q", b""));
        assert!(ff_overlaps(&files, b"", b""));
    }

    #[test]
    fn test_find_file_multiple() {
        let files = vec![
            new_file(1, b"150", 100, b"200", 100),
            new_file(2, b"200", 100, b"250", 100),
            new_file(3, b"300", 100, b"350", 100),
            new_file(4, b"400", 100, b"450", 100),
        ];
        assert_eq!(0, ff_find(&files, b"100"));
        assert_eq!(0, ff_find(&files, b"150"));
        assert_eq!(0, ff_find(&files, b"151"));
        assert_eq!(0, ff_find(&files, b"199"));
        assert_eq!(0, ff_find(&files, b"200"));
        assert_eq!(1, ff_find(&files, b"201"));
        assert_eq!(1, ff_find(&files, b"249"));
        assert_eq!(1, ff_find(&files, b"250"));
        assert_eq!(2, ff_find(&files, b"251"));
        assert_eq!(2, ff_find(&files, b"299"));
        assert_eq!(2, ff_find(&files, b"300"));
        assert_eq!(2, ff_find(&files, b"349"));
        assert_eq!(2, ff_find(&files, b"350"));
        assert_eq!(3, ff_find(&files, b"351"));
        assert_eq!(3, ff_find(&files, b"400"));
        assert_eq!(3, ff_find(&files, b"450"));
        assert_eq!(4, ff_find(&files, b"451"));

        assert!(!ff_overlaps(&files, b"100", b"149"));
        assert!(!ff_overlaps(&files, b"251", b"299"));
        assert!(!ff_overlaps(&files, b"451", b"500"));
        assert!(!ff_overlaps(&files, b"351", b"399"));

        assert!(ff_overlaps(&files, b"100", b"150"));
        assert!(ff_overlaps(&files, b"100", b"200"));
        assert!(ff_overlaps(&files, b"100", b"300"));
        assert!(ff_overlaps(&files, b"100", b"400"));
        assert!(ff_overlaps(&files, b"100", b"500"));
        assert!(ff_overlaps(&files, b"375", b"400"));
        assert!(ff_overlaps(&files, b"450", b"450"));
        assert!(ff_overlaps(&files, b"450", b"500"));
    }

    #[test]
    fn test_find_file_multiple_null_boundaries() {
        let files = vec![
            new_file(1, b"150", 100, b"200", 100),
            new_file(2, b"200", 100, b"250", 100),
            new_file(3, b"300", 100, b"350", 100),
            new_file(4, b"400", 100, b"450", 100),
        ];
        assert!(!ff_overlaps(&files, b"", b"149"));
        assert!(!ff_overlaps(&files, b"451", b""));
        assert!(ff_overlaps(&files, b"", b""));
        assert!(ff_overlaps(&files, b"", b"150"));
        assert!(ff_overlaps(&files, b"", b"199"));
        assert!(ff_overlaps(&files, b"", b"200"));
        assert!(ff_overlaps(&files, b"", b"201"));
        assert!(ff_overlaps(&files, b"", b"400"));
        assert!(ff_overlaps(&files, b"", b"800"));
        assert!(ff_overlaps(&files, b"100", b""));
        assert!(ff_overlaps(&files, b"200", b""));
        assert!(ff_overlaps(&files, b"449", b""));
        assert!(ff_overlaps(&files, b"450", b""));
    }

    #[test]
    fn test_find_file_overlap_sequence_checks() {
        // Single file with smallest_seq=5000, largest_seq=3000.
        let files = vec![new_file(1, b"200", 5000, b"200", 3000)];
        assert!(!ff_overlaps(&files, b"199", b"199"));
        assert!(!ff_overlaps(&files, b"201", b"300"));
        assert!(ff_overlaps(&files, b"200", b"200"));
        assert!(ff_overlaps(&files, b"190", b"200"));
        assert!(ff_overlaps(&files, b"200", b"210"));
    }

    #[test]
    fn test_find_file_overlapping_files() {
        // disjoint_sorted_files_ = false
        let files = vec![
            new_file(1, b"150", 100, b"600", 100),
            new_file(2, b"400", 100, b"500", 100),
        ];
        assert!(!ff_overlaps_nondisjoint(&files, b"100", b"149"));
        assert!(!ff_overlaps_nondisjoint(&files, b"601", b"700"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"150"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"200"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"300"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"400"));
        assert!(ff_overlaps_nondisjoint(&files, b"100", b"500"));
        assert!(ff_overlaps_nondisjoint(&files, b"375", b"400"));
        assert!(ff_overlaps_nondisjoint(&files, b"450", b"450"));
        assert!(ff_overlaps_nondisjoint(&files, b"450", b"500"));
        assert!(ff_overlaps_nondisjoint(&files, b"450", b"700"));
        assert!(ff_overlaps_nondisjoint(&files, b"600", b"700"));
    }
}
