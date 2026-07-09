use crate::util::cmp::{Cmp, InternalKeyCmp};
use crate::util::error::Result;
use crate::util::key_types::{parse_internal_key, InternalKey, LookupKey, UserKey, ValueType};
use crate::db::table_cache::TableCache;
use crate::table::table_reader::TableIterator;
use crate::util::types::{FileMetaData, FileNum, LdbIterator, Shared, MAX_SEQUENCE_NUMBER, NUM_LEVELS};

use std::cmp::Ordering;
use std::default::Default;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::sync::Arc;

/// FileMetaHandle is a reference-counted FileMetaData object with interior mutability. This is
/// necessary to provide a shared metadata container that can be modified while referenced by e.g.
/// multiple versions.
pub type FileMetaHandle = Shared<FileMetaData>;

/// Contains statistics about seeks occurred in a file.
pub struct GetStats {
    file: Option<FileMetaHandle>,
    level: usize,
}

pub struct Version {
    table_cache: Shared<TableCache>,
    user_cmp: Arc<dyn Cmp + Send + Sync>,
    pub files: [Vec<FileMetaHandle>; NUM_LEVELS],

    pub file_to_compact: Option<FileMetaHandle>,
    pub file_to_compact_lvl: usize,
    pub compaction_score: Option<f64>,
    pub compaction_level: Option<usize>,
}

struct DoSearchResult(Option<(Vec<u8>, Vec<u8>)>, Vec<FileMetaHandle>);

impl Version {
    pub fn new(cache: Shared<TableCache>, ucmp: Arc<dyn Cmp + Send + Sync>) -> Version {
        Version {
            table_cache: cache,
            user_cmp: ucmp,
            files: Default::default(),
            file_to_compact: None,
            file_to_compact_lvl: 0,
            compaction_score: None,
            compaction_level: None,
        }
    }

    pub fn num_level_bytes(&self, l: usize) -> usize {
        assert!(l < NUM_LEVELS);
        total_size(self.files[l].iter())
    }

    pub fn num_level_files(&self, l: usize) -> usize {
        assert!(l < NUM_LEVELS);
        self.files[l].len()
    }

    /// get returns the value for the specified key using the persistent tables contained in this
    /// Version.
    ///
    /// The returned GetStats records the first file that was read while at least two files were
    /// consulted, mirroring C++ Version::Get (db/version_set.cc:420): the first matching file is
    /// remembered, and it is only charged for a seek (via update_stats) once a second file has to
    /// be searched. DBImpl::get_internal feeds this stat back into update_stats, which is what
    /// drives seek-compaction.
    pub fn get(&self, key: InternalKey<'_>) -> Result<Option<(Vec<u8>, GetStats)>> {
        let levels = self.get_overlapping(key);
        let ikey = key;
        let ukey = parse_internal_key(ikey).2;

        // first_file/first_file_level remember the first file we ever read for this key, and
        // matches counts how many files were searched. The seek charge is only applied to the
        // first file once at least two files were read (see the C++ "matches >= 2" check).
        let mut first_file: Option<FileMetaHandle> = None;
        let mut first_file_level: usize = 0;
        let mut matches: usize = 0;

        for (level, files) in levels.iter().enumerate() {
            for f in files {
                matches += 1;
                if first_file.is_none() {
                    first_file = Some(f.clone());
                    first_file_level = level;
                }

                // The stat charges the first file read, but only if more than one file had to be
                // consulted overall.
                let stats = if matches >= 2 {
                    GetStats {
                        file: first_file.clone(),
                        level: first_file_level,
                    }
                } else {
                    GetStats {
                        file: None,
                        level: 0,
                    }
                };

                // We receive both key and value from the table. Because we're using InternalKey
                // keys, we now need to check whether the found entry's user key is equal to the
                // one we're looking for (get() just returns the next-bigger key).
                let f_num = f.read().unwrap().num;
                if let Ok(Some((k, v))) = self.table_cache.write().unwrap().get(f_num, ikey) {
                    // We don't need to check the sequence number; get() will not return an entry
                    // with a higher sequence number than the one in the supplied key.
                    let (typ, _, foundkey) = parse_internal_key(&k);
                    if typ == ValueType::TypeValue
                        && self.user_cmp.cmp(foundkey, ukey) == Ordering::Equal
                    {
                        return Ok(Some((v, stats)));
                    } else if typ == ValueType::TypeDeletion
                        && self.user_cmp.cmp(foundkey, ukey) == Ordering::Equal
                    {
                        // The key itself has been deleted; stop looking.
                        return Ok(None);
                    }
                }
            }
        }
        Ok(None)
    }

    /// get_overlapping returns the files overlapping key in each level.
    fn get_overlapping(&self, key: InternalKey<'_>) -> [Vec<FileMetaHandle>; NUM_LEVELS] {
        let mut levels: [Vec<FileMetaHandle>; NUM_LEVELS] = Default::default();
        let ikey = key;
        let ukey = parse_internal_key(key).2;

        let files = &self.files[0];
        levels[0].reserve(files.len());
        for f_ in files {
            let f = f_.read().unwrap();
            let (fsmallest, flargest) = (
                parse_internal_key(&f.smallest).2,
                parse_internal_key(&f.largest).2,
            );
            if self.user_cmp.cmp(ukey, fsmallest) >= Ordering::Equal
                && self.user_cmp.cmp(ukey, flargest) <= Ordering::Equal
            {
                levels[0].push(f_.clone());
            }
        }
        // Sort by newest first. Extract file numbers to avoid holding two locks during comparison.
        levels[0].sort_by_cached_key(|f| std::cmp::Reverse(f.read().unwrap().num));

        let icmp = InternalKeyCmp(self.user_cmp.clone());
        (1..NUM_LEVELS).for_each(|level| {
            let files = &self.files[level];
            if let Some(ix) = find_file(&icmp, files, ikey) {
                let f = files[ix].read().unwrap();
                let fsmallest = parse_internal_key(&f.smallest).2;
                if self.user_cmp.cmp(ukey, fsmallest) >= Ordering::Equal {
                    levels[level].push(files[ix].clone());
                }
            }
        });

        levels
    }

    /// level_summary returns a summary of the distribution of tables and bytes in this version.
    pub fn level_summary(&self) -> String {
        let mut acc = String::with_capacity(256);
        for level in 0..NUM_LEVELS {
            let fs = &self.files[level];
            if fs.is_empty() {
                continue;
            }
            let filedesc: Vec<(FileNum, usize)> = fs
                .iter()
                .map(|f| {
                    let g = f.read().unwrap();
                    (g.num, g.size)
                })
                .collect();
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

    pub fn pick_memtable_output_level(&self, min: UserKey<'_>, max: UserKey<'_>) -> usize {
        let mut level = 0;
        if !self.overlap_in_level(0, min, max) {
            // Go to next level as long as there is no overlap in that level and a limited overlap
            // in the next-higher level.
            let start = LookupKey::new(min, MAX_SEQUENCE_NUMBER);
            let limit = LookupKey::new_full(max, 0, ValueType::TypeDeletion);

            const MAX_MEM_COMPACT_LEVEL: usize = 2;
            while level < MAX_MEM_COMPACT_LEVEL {
                if self.overlap_in_level(level + 1, min, max) {
                    break;
                }
                if level + 2 < NUM_LEVELS {
                    let overlaps = self.overlapping_inputs(
                        level + 2,
                        start.internal_key(),
                        limit.internal_key(),
                    );
                    let size = total_size(overlaps.iter());
                    if size > 10 * (2 << 20) {
                        break;
                    }
                }
                level += 1;
            }
        }
        level
    }

    /// record_read_sample returns true if there is a new file to be compacted. It counts the
    /// number of files overlapping a key, and which level contains the first overlap.
    pub fn record_read_sample(&mut self, key: InternalKey<'_>) -> bool {
        let mut contained_in = 0;
        let mut first_file = None;
        let mut first_file_level = None;
        for (level_num, level) in self.get_overlapping(key).iter().enumerate() {
            if !level.is_empty() && first_file.is_none() {
                first_file = Some(level[0].clone());
                first_file_level = Some(level_num);
            }
            contained_in += level.len();
        }

        if contained_in > 1 {
            self.update_stats(GetStats {
                file: first_file,
                level: first_file_level.unwrap_or(0),
            })
        } else {
            false
        }
    }

    /// update_stats updates the number of seeks, and remembers files with too many seeks as
    /// compaction candidates. It returns true if a compaction makes sense.
    ///
    /// This is the `&mut self` convenience path (used by record_read_sample and tests). The
    /// concurrent-read path in DBImpl::get_internal instead calls the free `charge_seek` under a
    /// Version *read* lock (the atomic decrement needs no write lock) and only escalates to
    /// `note_seek_compaction` under a write lock when a candidate actually appears.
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
    /// zero, mirroring C++ DBImpl::Get which relocks the mutex only to run UpdateStats.
    pub fn note_seek_compaction(&mut self, file: FileMetaHandle, level: usize) -> bool {
        if self.file_to_compact.is_none() {
            self.file_to_compact = Some(file);
            self.file_to_compact_lvl = level;
            return true;
        }
        false
    }

    /// max_next_level_overlapping_bytes returns how many bytes of tables are overlapped in l+1 by
    /// tables in l, for the maximum case.
    fn max_next_level_overlapping_bytes(&self) -> usize {
        let mut max = 0;
        for lvl in 1..NUM_LEVELS - 1 {
            for f in &self.files[lvl] {
                let f = f.read().unwrap();
                let ols = self.overlapping_inputs(lvl + 1, &f.smallest, &f.largest);
                let sum = total_size(ols.iter());
                if sum > max {
                    max = sum;
                }
            }
        }
        max
    }

    /// overlap_in_level returns true if the specified level's files overlap the range [smallest;
    /// largest].
    pub fn overlap_in_level<'a>(
        &self,
        level: usize,
        smallest: UserKey<'a>,
        largest: UserKey<'a>,
    ) -> bool {
        assert!(level < NUM_LEVELS);
        // Mirrors C++ `SomeFileOverlapsRange(icmp_, level > 0, ...)` (db/version_set.cc): level-0
        // files may overlap each other and are not sorted by key, so EVERY file must be checked;
        // the binary-search variant is only valid for the disjoint, sorted levels > 0. (These two
        // used to be swapped, which let a fresh memtable flush be placed BELOW an L0 file holding
        // an older version of the same key, making the stale version win reads after compaction.)
        if level == 0 {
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

    /// overlapping_inputs returns all files that may contain keys between begin and end.
    pub fn overlapping_inputs(
        &self,
        level: usize,
        begin: InternalKey<'_>,
        end: InternalKey<'_>,
    ) -> Vec<FileMetaHandle> {
        assert!(level < NUM_LEVELS);
        let (mut ubegin, mut uend) = (
            parse_internal_key(begin).2.to_vec(),
            parse_internal_key(end).2.to_vec(),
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
            level: usize,
            ubegin: Vec<u8>,
            uend: Vec<u8>,
        ) -> DoSearchResult {
            let mut inputs = vec![];
            for f_ in myself.files[level].iter() {
                let f = f_.read().unwrap();
                let (fsmallest, flargest) = (
                    parse_internal_key(&f.smallest).2,
                    parse_internal_key(&f.largest).2,
                );
                // Skip files that are not overlapping.
                let ubegin_nonempty = !ubegin.is_empty();
                let uend_nonempty = !uend.is_empty();
                let block_before_current =
                    ubegin_nonempty && myself.user_cmp.cmp(flargest, &ubegin) == Ordering::Less;
                let block_after_current =
                    uend_nonempty && myself.user_cmp.cmp(fsmallest, &uend) == Ordering::Greater;
                let is_overlapping = !(block_before_current || block_after_current);
                if is_overlapping {
                    inputs.push(f_.clone());
                    // In level 0, files may overlap each other. Check if the new file begins
                    // before ubegin or ends after uend, and expand the range, if so. Then, restart
                    // the search.
                    if level == 0 {
                        if !ubegin.is_empty()
                            && myself.user_cmp.cmp(fsmallest, &ubegin) == Ordering::Less
                        {
                            return DoSearchResult(Some((fsmallest.to_vec(), uend)), inputs);
                        } else if !uend.is_empty()
                            && myself.user_cmp.cmp(flargest, &uend) == Ordering::Greater
                        {
                            return DoSearchResult(Some((ubegin, flargest.to_vec())), inputs);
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
    fn new_concat_iter(&self, level: usize) -> VersionIter {
        new_version_iter(
            self.files[level].clone(),
            self.table_cache.clone(),
            self.user_cmp.clone(),
        )
    }

    /// new_iters returns a set of iterators that can be merged to yield all entries in this
    /// version.
    pub fn new_iters(&self) -> Result<Vec<Box<dyn LdbIterator + Send>>> {
        let mut iters: Vec<Box<dyn LdbIterator + Send>> = vec![];
        for f in &self.files[0] {
            let f_num = f.read().unwrap().num;
            iters.push(Box::new(
                self.table_cache.write().unwrap().get_table(f_num)?.iter(),
            ));
        }

        for l in 1..NUM_LEVELS {
            if !self.files[l].is_empty() {
                iters.push(Box::new(self.new_concat_iter(l)));
            }
        }

        Ok(iters)
    }
}

/// charge_seek atomically charges the seek recorded in `stats` against the file it points at,
/// mirroring C++ Version::UpdateStats (db/version_set.cc:402): it decrements the file's seek budget
/// first, then tests whether the budget has hit zero. The decrement is done through a shared
/// reference (the FileMetaHandle read lock + the `AtomicUsize`), so it can run while a concurrent
/// reader holds only the Version's *read* lock during table-cache/disk I/O -- no Version write lock
/// is taken here.
///
/// The decrement is guarded to fire only while the budget is `> 0`, preserving the previous
/// no-underflow guarantee (`allowed_seeks` is unsigned; C++ uses a signed int and lets it go
/// negative, but the `== 0` boundary test is identical). `fetch_update` returns Err when the
/// closure yields None (budget already 0); that is expected and ignored.
///
/// Returns `Some((file, level))` when the file just exhausted its allowed seeks and should be
/// marked as a compaction candidate by the caller (via `Version::note_seek_compaction` under a
/// write lock); `None` otherwise.
pub(crate) fn charge_seek(stats: GetStats) -> Option<(FileMetaHandle, usize)> {
    let file = stats.file?;
    {
        let fg = file.read().unwrap();
        // Relaxed: allowed_seeks is a self-contained budget counter; no other memory is
        // published through it, and the candidate is re-validated under the write lock.
        let _ =
            fg.allowed_seeks
                .fetch_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed, |s| {
                    if s > 0 {
                        Some(s - 1)
                    } else {
                        None
                    }
                });
        if fg.allowed_seeks.load(AtomicOrdering::Relaxed) != 0 {
            return None;
        }
    }
    Some((file, stats.level))
}

/// new_version_iter returns an iterator over the entries in the specified ordered list of table
/// files.
pub fn new_version_iter(
    files: Vec<FileMetaHandle>,
    cache: Shared<TableCache>,
    ucmp: Arc<dyn Cmp + Send + Sync>,
) -> VersionIter {
    VersionIter {
        files,
        cache,
        cmp: InternalKeyCmp(ucmp),
        current: None,
        current_ix: 0,
    }
}

/// VersionIter iterates over the entries in an ordered list of table files (specifically, for
/// example, the tables in a level).
///
/// Note that VersionIter returns entries of type Deletion.
pub struct VersionIter {
    // NOTE: Maybe we need to change this to Rc to support modification of the file set after
    // creation of the iterator. Versions should be immutable, though.
    files: Vec<FileMetaHandle>,
    cache: Shared<TableCache>,
    cmp: InternalKeyCmp,

    current: Option<TableIterator>,
    current_ix: usize,
}

impl LdbIterator for VersionIter {
    fn advance(&mut self) -> bool {
        assert!(!self.files.is_empty());

        if let Some(ref mut t) = self.current {
            if t.advance() {
                return true;
            } else if self.current_ix >= self.files.len() - 1 {
                // Already on last table; can't advance further.
                return false;
            }

            // Load next table if current table is exhausted and we have more tables to go through.
            self.current_ix += 1;
        }

        // Initialize iterator or load next table.
        let file_num = self.files[self.current_ix].read().unwrap().num;
        if let Ok(tbl) = self.cache.write().unwrap().get_table(file_num) {
            self.current = Some(tbl.iter());
        } else {
            return false;
        }
        self.advance()
    }
    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        if let Some(ref t) = self.current {
            t.current()
        } else {
            None
        }
    }
    fn seek(&mut self, key: &[u8]) {
        if let Some(ix) = find_file(&self.cmp, &self.files, key) {
            let file_num = self.files[ix].read().unwrap().num;
            if let Ok(tbl) = self.cache.write().unwrap().get_table(file_num) {
                let mut iter = tbl.iter();
                iter.seek(key);
                if iter.valid() {
                    self.current_ix = ix;
                    self.current = Some(iter);
                    return;
                }
            }
        }
        self.reset();
    }
    fn reset(&mut self) {
        self.current = None;
        self.current_ix = 0;
    }
    fn valid(&self) -> bool {
        self.current.as_ref().map(|t| t.valid()).unwrap_or(false)
    }
    fn seek_to_last(&mut self) {
        // Mirrors C++ TwoLevelIterator::SeekToLast over the file-concatenating iterator: position
        // at the last file, then seek its table iterator to its last entry.
        if self.files.is_empty() {
            self.reset();
            return;
        }
        let last_ix = self.files.len() - 1;
        let file_num = self.files[last_ix].read().unwrap().num;
        if let Ok(tbl) = self.cache.write().unwrap().get_table(file_num) {
            let mut iter = tbl.iter();
            iter.seek_to_last();
            if iter.valid() {
                self.current_ix = last_ix;
                self.current = Some(iter);
                return;
            }
        }
        self.reset();
    }
    fn prev(&mut self) -> bool {
        if let Some(ref mut t) = self.current {
            if t.prev() {
                return true;
            } else if self.current_ix > 0 {
                let f = &self.files[self.current_ix - 1];
                // Find previous table, seek to last entry.
                let f_num = f.read().unwrap().num;
                let f_largest = f.read().unwrap().largest.clone();
                if let Ok(tbl) = self.cache.write().unwrap().get_table(f_num) {
                    let mut iter = tbl.iter();
                    iter.seek(&f_largest);
                    // The saved largest key must be in the table.
                    assert!(iter.valid());
                    self.current_ix -= 1;
                    *t = iter;
                    return true;
                }
            }
        }
        self.reset();
        false
    }
}

/// total_size returns the sum of sizes of the given files.
pub fn total_size<'a, I: Iterator<Item = &'a FileMetaHandle>>(files: I) -> usize {
    files.fold(0, |a, f| a + f.read().unwrap().size)
}

/// key_is_after_file returns true if the given user key is larger than the largest key in f.
fn key_is_after_file(cmp: &InternalKeyCmp, key: UserKey<'_>, f: &FileMetaHandle) -> bool {
    let f = f.read().unwrap();
    let ulargest = parse_internal_key(&f.largest).2;
    !key.is_empty() && cmp.cmp_inner(key, ulargest) == Ordering::Greater
}

/// key_is_before_file returns true if the given user key is larger than the largest key in f.
fn key_is_before_file(cmp: &InternalKeyCmp, key: UserKey<'_>, f: &FileMetaHandle) -> bool {
    let f = f.read().unwrap();
    let usmallest = parse_internal_key(&f.smallest).2;
    !key.is_empty() && cmp.cmp_inner(key, usmallest) == Ordering::Less
}

/// find_file returns the index of the file in files that potentially contains the internal key
/// key. files must not overlap and be ordered ascendingly. If no file can contain the key, None is
/// returned.
fn find_file(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    key: InternalKey<'_>,
) -> Option<usize> {
    let (mut left, mut right) = (0, files.len());
    while left < right {
        let mid = (left + right) / 2;
        if cmp.cmp(&files[mid].read().unwrap().largest, key) == Ordering::Less {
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
    smallest: UserKey<'_>,
    largest: UserKey<'_>,
) -> bool {
    let ikey = LookupKey::new(smallest, MAX_SEQUENCE_NUMBER);
    if let Some(ix) = find_file(cmp, files, ikey.internal_key()) {
        !key_is_before_file(cmp, largest, &files[ix])
    } else {
        false
    }
}

/// some_file_overlaps_range returns true if any of the given possibly overlapping files contains
/// keys in the range [smallest; largest].
fn some_file_overlaps_range(
    cmp: &InternalKeyCmp,
    files: &[FileMetaHandle],
    smallest: UserKey<'_>,
    largest: UserKey<'_>,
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
    use crate::util::cache::Cache;
    use crate::util::cmp::DefaultCmp;
    use crate::env::Env;
    use crate::util::key_types::ValueType;
    use crate::options::{self, Options};
    use crate::table::table_builder::TableBuilder;
    use crate::db::table_cache::table_file_name;
    use crate::util::types::{share, FileMetaData, FileNum};

    use std::path::Path;
    use std::sync::atomic::AtomicUsize;

    pub fn new_file(
        num: u64,
        smallest: &[u8],
        smallestix: u64,
        largest: &[u8],
        largestix: u64,
    ) -> FileMetaHandle {
        share(FileMetaData {
            allowed_seeks: AtomicUsize::new(10),
            size: 163840,
            num,
            smallest: LookupKey::new(smallest, smallestix).internal_key().to_vec(),
            largest: LookupKey::new(largest, largestix).internal_key().to_vec(),
        })
    }

    /// write_table creates a table with the given number and contents (must be sorted!) in the
    /// memenv. The sequence numbers given to keys start with startseq.
    pub fn write_table(
        me: &dyn Env,
        contents: &[(&[u8], &[u8], ValueType)],
        startseq: u64,
        num: FileNum,
    ) -> FileMetaHandle {
        let dst = me
            .open_writable_file(Path::new(&table_file_name("db", num)))
            .unwrap();
        let mut seq = startseq;
        let keys: Vec<Vec<u8>> = contents
            .iter()
            .map(|&(k, _, typ)| {
                seq += 1;
                LookupKey::new_full(k, seq - 1, typ).internal_key().to_vec()
            })
            .collect();

        let mut tbl = TableBuilder::new(options::for_test(), dst);
        for i in 0..contents.len() {
            tbl.add(&keys[i], contents[i].1).unwrap();
            seq += 1;
        }

        let f = new_file(
            num,
            contents[0].0,
            startseq,
            contents[contents.len() - 1].0,
            startseq + (contents.len() - 1) as u64,
        );
        f.write().unwrap().size = tbl.finish().unwrap();
        f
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

        let cache = TableCache::new("db", opts.clone(), share(Cache::new(128)), 100);
        let mut v = Version::new(share(cache), Arc::new(DefaultCmp));
        v.files[0] = vec![t1, t2];
        v.files[1] = vec![t3, t4, t5];
        v.files[2] = vec![t6, t7];
        v.files[3] = vec![t8, t9];
        (v, opts)
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::*;
    use super::*;

    use crate::util::cmp::DefaultCmp;
    use crate::util::error::Result;
    use crate::util::merging_iter::MergingIter;
    use crate::options;
    use crate::util::test_util::{test_iterator_properties, LdbIteratorIter};

    #[test]
    fn test_version_concat_iter() {
        let v = make_version().0;

        let expected_entries = [0, 9, 8, 4];
        (1..4).for_each(|l| {
            let mut iter = v.new_concat_iter(l);
            let iter = LdbIteratorIter::wrap(&mut iter);
            assert_eq!(iter.count(), expected_entries[l]);
        });
    }

    #[test]
    fn test_version_concat_iter_properties() {
        let v = make_version().0;
        let iter = v.new_concat_iter(3);
        test_iterator_properties(iter);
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
        let init = LookupKey::new(b"000", MAX_SEQUENCE_NUMBER);
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));
        LdbIteratorIter::wrap(&mut miter).fold(init.internal_key().to_vec(), |b, (k, _)| {
            assert!(cmp.cmp(&b, &k) == Ordering::Less);
            k
        });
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

        cases
            .iter()
            .for_each(|c| match v.get(LookupKey::new(c.0, c.1).internal_key()) {
                Ok(Some((val, _))) => assert_eq!(c.2.as_ref().unwrap().as_ref().unwrap(), &val),
                Ok(None) => assert!(c.2.as_ref().unwrap().as_ref().is_none()),
                Err(_) => assert!(c.2.is_err()),
            });
    }

    #[test]
    fn test_version_get_overlapping_basic() {
        let v = make_version().0;

        // Overlapped by tables 1 and 2.
        let ol = v.get_overlapping(LookupKey::new(b"aay", 50).internal_key());
        // Check that sorting order is newest-first in L0.
        assert_eq!(2, ol[0][0].read().unwrap().num);
        // Check that table from L1 matches.
        assert_eq!(3, ol[1][0].read().unwrap().num);

        let ol = v.get_overlapping(LookupKey::new(b"cb", 50).internal_key());
        assert_eq!(3, ol[1][0].read().unwrap().num);
        assert_eq!(6, ol[2][0].read().unwrap().num);

        let ol = v.get_overlapping(LookupKey::new(b"x", 50).internal_key());
        (0..NUM_LEVELS).for_each(|i| {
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
                assert!(v.overlap_in_level(level, k1, k2));
            } else {
                assert!(!v.overlap_in_level(level, k1, k2));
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
            assert_eq!(c.2, v.pick_memtable_output_level(c.0, c.1));
        }
    }

    #[test]
    fn test_version_overlapping_inputs() {
        let v = make_version().0;

        time_test!("overlapping-inputs");
        {
            // Range is expanded in overlapping level-0 files.
            let from = LookupKey::new("aab".as_bytes(), MAX_SEQUENCE_NUMBER);
            let to = LookupKey::new("aae".as_bytes(), 0);
            let r = v.overlapping_inputs(0, from.internal_key(), to.internal_key());
            assert_eq!(r.len(), 2);
            assert_eq!(r[0].read().unwrap().num, 1);
            assert_eq!(r[1].read().unwrap().num, 2);
        }
        {
            let from = LookupKey::new("cab".as_bytes(), MAX_SEQUENCE_NUMBER);
            let to = LookupKey::new("cbx".as_bytes(), 0);
            // expect one file.
            let r = v.overlapping_inputs(1, from.internal_key(), to.internal_key());
            assert_eq!(r.len(), 1);
            assert_eq!(r[0].read().unwrap().num, 3);
        }
        {
            let from = LookupKey::new("cab".as_bytes(), MAX_SEQUENCE_NUMBER);
            let to = LookupKey::new("ebx".as_bytes(), 0);
            let r = v.overlapping_inputs(1, from.internal_key(), to.internal_key());
            // Assert that correct number of files and correct files were returned.
            assert_eq!(r.len(), 3);
            assert_eq!(r[0].read().unwrap().num, 3);
            assert_eq!(r[1].read().unwrap().num, 4);
            assert_eq!(r[2].read().unwrap().num, 5);
        }
        {
            let from = LookupKey::new("hhh".as_bytes(), MAX_SEQUENCE_NUMBER);
            let to = LookupKey::new("ijk".as_bytes(), 0);
            let r = v.overlapping_inputs(2, from.internal_key(), to.internal_key());
            assert_eq!(r.len(), 0);
            let r = v.overlapping_inputs(1, from.internal_key(), to.internal_key());
            assert_eq!(r.len(), 0);
        }
    }

    #[test]
    fn test_version_record_read_sample() {
        let mut v = make_version().0;
        let k = LookupKey::new("aab".as_bytes(), MAX_SEQUENCE_NUMBER);
        let only_in_one = LookupKey::new("cax".as_bytes(), MAX_SEQUENCE_NUMBER);

        assert!(!v.record_read_sample(k.internal_key()));
        assert!(!v.record_read_sample(only_in_one.internal_key()));

        for fs in v.files.iter() {
            for f in fs {
                f.read()
                    .unwrap()
                    .allowed_seeks
                    .store(0, AtomicOrdering::SeqCst);
            }
        }
        assert!(v.record_read_sample(k.internal_key()));
    }

    #[test]
    fn test_version_update_stats_boundary() {
        // Item A: update_stats must decrement allowed_seeks first and only mark a compaction
        // candidate when allowed_seeks reaches exactly 0 -- never one seek early (the previous
        // buggy code tested `<= 1` *before* decrementing). This matches C++
        // Version::UpdateStats (db/version_set.cc:402).
        let mut v = make_version().0;
        let f = new_file(99, b"aaa", 1, b"zzz", 1);
        f.read()
            .unwrap()
            .allowed_seeks
            .store(3, AtomicOrdering::SeqCst);

        // First charge: 3 -> 2, no candidate yet.
        assert!(!v.update_stats(GetStats {
            file: Some(f.clone()),
            level: 1
        }));
        assert_eq!(
            f.read().unwrap().allowed_seeks.load(AtomicOrdering::SeqCst),
            2
        );
        assert!(v.file_to_compact.is_none());

        // Second charge: 2 -> 1, still no candidate (the old `<= 1`-before-decrement bug would
        // have fired here, one seek early).
        assert!(!v.update_stats(GetStats {
            file: Some(f.clone()),
            level: 1
        }));
        assert_eq!(
            f.read().unwrap().allowed_seeks.load(AtomicOrdering::SeqCst),
            1
        );
        assert!(v.file_to_compact.is_none());

        // Third charge: 1 -> 0, now the file becomes a compaction candidate.
        assert!(v.update_stats(GetStats {
            file: Some(f.clone()),
            level: 1
        }));
        assert_eq!(
            f.read().unwrap().allowed_seeks.load(AtomicOrdering::SeqCst),
            0
        );
        assert!(v.file_to_compact.is_some());
        assert_eq!(v.file_to_compact.as_ref().unwrap().read().unwrap().num, 99);
        assert_eq!(v.file_to_compact_lvl, 1);
    }

    #[test]
    fn test_version_get_first_file_hit_no_charge() {
        // Item B (dead-store fix): when the value is found in the very first file searched (only
        // one file actually read for the result), no seek is charged -- stats.file is None. This
        // mirrors C++ Version::Get, which only calls UpdateStats once `matches >= 2`.
        let v = make_version().0;
        // "daa"@100 is found immediately in the first (newest) overlapping file, L1 file 4.
        let key = LookupKey::new(b"daa", 100);
        let (_, stats) = v
            .get(key.internal_key())
            .expect("get should not error")
            .expect("daa should be found");
        assert!(
            stats.file.is_none(),
            "no seek charge when the value is found in the first file read"
        );
    }

    #[test]
    fn test_version_record_read_sample_marks_candidate() {
        // Item B: a read sample over a key spanning more than one file charges the first file read
        // and, once allowed_seeks are exhausted, marks it as a compaction candidate -- the wiring
        // that the iterator now honors. This feeds update_stats exactly like C++ RecordReadSample.
        let mut v = make_version().0;
        // "aab" overlaps L0 file 1 and L1 file 3 -> contained_in > 1, so the first file (L0,
        // newest) is charged.
        let key = LookupKey::new(b"aab", MAX_SEQUENCE_NUMBER);

        let ol = v.get_overlapping(key.internal_key());
        let charged = ol
            .iter()
            .find(|l| !l.is_empty())
            .map(|l| l[0].read().unwrap().num)
            .unwrap();
        let seeks = {
            // find allowed_seeks of the charged file
            let mut s = 0;
            for fs in v.files.iter() {
                for f in fs {
                    if f.read().unwrap().num == charged {
                        s = f.read().unwrap().allowed_seeks.load(AtomicOrdering::SeqCst);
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
        assert_eq!(
            v.file_to_compact.as_ref().unwrap().read().unwrap().num,
            charged
        );
    }

    #[test]
    fn test_version_key_ordering() {
        time_test!();
        let fmh = new_file(1, &[1, 0, 0], 0, &[2, 0, 0], 1);
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));

        // Keys before file.
        for k in &[&[0][..], &[1], &[1, 0], &[0, 9, 9, 9]] {
            assert!(key_is_before_file(&cmp, k, &fmh));
            assert!(!key_is_after_file(&cmp, k, &fmh));
        }
        // Keys in file.
        for k in &[
            &[1, 0, 0][..],
            &[1, 0, 1],
            &[1, 2, 3, 4],
            &[1, 9, 9],
            &[2, 0, 0],
        ] {
            assert!(!key_is_before_file(&cmp, k, &fmh));
            assert!(!key_is_after_file(&cmp, k, &fmh));
        }
        // Keys after file.
        for k in &[&[2, 0, 1][..], &[9, 9, 9], &[9, 9, 9, 9]] {
            assert!(!key_is_before_file(&cmp, k, &fmh));
            assert!(key_is_after_file(&cmp, k, &fmh));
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
            &[2, 5, 0],
            &[3, 1, 0]
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            &[2, 5, 0],
            &[7, 0, 0]
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            &[0, 0],
            &[2, 0, 0]
        ));
        assert!(some_file_overlaps_range(
            &cmp,
            &files_joint,
            &[0, 0],
            &[7, 0, 0]
        ));
        assert!(!some_file_overlaps_range(
            &cmp,
            &files_joint,
            &[0, 0],
            &[0, 5]
        ));
        assert!(!some_file_overlaps_range(
            &cmp,
            &files_joint,
            &[6, 0],
            &[7, 5]
        ));

        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            &[2, 0, 1],
            &[2, 5, 0]
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            &[3, 0, 1],
            &[4, 9, 0]
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            &[2, 0, 1],
            &[6, 5, 0]
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            &[0, 0, 1],
            &[2, 5, 0]
        ));
        assert!(some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            &[0, 0, 1],
            &[6, 5, 0]
        ));
        assert!(!some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            &[0, 0, 1],
            &[0, 1]
        ));
        assert!(!some_file_overlaps_range_disjoint(
            &cmp,
            &files_disjoint,
            &[6, 0, 1],
            &[7, 0, 1]
        ));
    }

    // -----------------------------------------------------------------------
    // Port of C++ db/version_set_test.cc FindFileTest.
    //
    // The C++ harness `Add(smallest, largest, smallest_seq=100, largest_seq=100)`
    // maps to `new_file`. `Find(key)` builds an InternalKey at seq 100 and calls
    // FindFile, returning files.size() when not found (our `find_file` returns
    // None in that case). `Overlaps(smallest, largest)` uses nullptr to mean an
    // unbounded boundary; our helpers `key_is_before/after_file` treat an empty
    // user key as unbounded, so we pass `b""` for nullptr. The `disjoint`
    // parameter selects between `some_file_overlaps_range_disjoint` (default,
    // sorted non-overlapping files) and `some_file_overlaps_range`.
    // -----------------------------------------------------------------------

    fn ff_cmp() -> InternalKeyCmp {
        InternalKeyCmp(Arc::new(DefaultCmp))
    }

    fn ff_find(files: &[FileMetaHandle], key: &[u8]) -> usize {
        let cmp = ff_cmp();
        let target = LookupKey::new(key, 100);
        find_file(&cmp, files, target.internal_key()).unwrap_or(files.len())
    }

    /// Overlaps with `disjoint_sorted_files_ = true` (the FindFileTest default).
    fn ff_overlaps(files: &[FileMetaHandle], smallest: &[u8], largest: &[u8]) -> bool {
        some_file_overlaps_range_disjoint(&ff_cmp(), files, smallest, largest)
    }

    /// Overlaps with `disjoint_sorted_files_ = false` (OverlappingFiles case).
    fn ff_overlaps_nondisjoint(files: &[FileMetaHandle], smallest: &[u8], largest: &[u8]) -> bool {
        some_file_overlaps_range(&ff_cmp(), files, smallest, largest)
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
