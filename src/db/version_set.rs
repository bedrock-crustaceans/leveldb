use crate::db::table_cache::TableCache;
use crate::db::version::{
    max_grandparent_overlap_bytes, new_version_iter, total_size, FileMetaHandle, Version,
};
use crate::db::version_edit::VersionEdit;
use crate::env::{Env, WritableFile};
use crate::log::{LogReader, LogWriter};
use crate::options::Options;
use crate::util::cmp::{Cmp, InternalKeyCmp};
use crate::util::error::{err, Result, Status, StatusCode};
use crate::util::key_types::{parse_internal_key, InternalKey, UserKey};
use crate::util::merging_iter::MergingIter;
use crate::util::types::{
    parse_file_name, share, FileMetaData, FileNum, FileType, LdbIterator, Level, PerLevel, Shared,
};

use std::cmp::Ordering;
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use parking_lot::RwLock;

pub struct Compaction {
    level: Level,
    max_file_size: usize,
    input_version: Option<Shared<Version>>,
    level_ixs: PerLevel<usize>,
    cmp: Arc<dyn Cmp + Send + Sync>,
    icmp: InternalKeyCmp,

    manual: bool,

    // "parent" inputs from level and level+1.
    inputs: [Vec<FileMetaHandle>; 2],
    grandparent_ix: usize,
    // remaining inputs from level+2..NUM_LEVELS
    grandparents: Option<Vec<FileMetaHandle>>,
    overlapped_bytes: usize,
    seen_key: bool,
    edit: VersionEdit,
}

impl Compaction {
    // Note: opt.cmp should be the user-supplied or default comparator (not an InternalKeyCmp).
    pub fn new(opt: &Options, level: Level, input: Option<Shared<Version>>) -> Compaction {
        Compaction {
            level,
            max_file_size: opt.max_file_size,
            input_version: input,
            level_ixs: Default::default(),
            cmp: opt.cmp.clone(),
            icmp: InternalKeyCmp(opt.cmp.clone()),
            manual: false,

            inputs: Default::default(),
            grandparent_ix: 0,
            grandparents: Default::default(),
            overlapped_bytes: 0,
            seen_key: false,
            edit: VersionEdit::new(),
        }
    }

    fn add_input(&mut self, parent: usize, f: FileMetaHandle) {
        assert!(parent <= 1);
        self.inputs[parent].push(f)
    }

    pub fn level(&self) -> Level {
        self.level
    }

    /// The level this compaction writes to, the one below `level`.
    pub fn output_level(&self) -> Level {
        self.level
            .next()
            .expect("a compaction never starts at the last level")
    }

    pub fn input(&self, parent: usize, ix: usize) -> FileMetaData {
        assert!(parent < 2);
        assert!(ix < self.inputs[parent].len());
        FileMetaData::clone(&self.inputs[parent][ix])
    }

    pub fn num_inputs(&self, parent: usize) -> usize {
        assert!(parent < 2);
        self.inputs[parent].len()
    }

    pub fn edit(&mut self) -> &mut VersionEdit {
        &mut self.edit
    }

    pub fn into_edit(self) -> VersionEdit {
        self.edit
    }

    /// add_input_deletions marks the current input files as deleted in the inner VersionEdit.
    pub fn add_input_deletions(&mut self) {
        let levels = [self.level, self.output_level()];
        for (inputs, level) in self.inputs.iter().zip(levels) {
            for f in inputs {
                self.edit.delete_file(level, f.num);
            }
        }
    }

    /// is_base_level_for checks whether the given key may exist in levels higher than this
    /// compaction's level plus 2. I.e., whether the levels for this compaction are the last ones
    /// to contain the key.
    pub fn is_base_level_for(&mut self, k: UserKey<'_>) -> bool {
        assert!(self.input_version.is_some());
        let inp_version = self.input_version.as_ref().unwrap();
        let v = inp_version.read();
        let Some(grandparent_level) = self.output_level().next() else {
            return true;
        };
        for level in grandparent_level.and_below() {
            let files = &v.files[level];
            while self.level_ixs[level] < files.len() {
                let f = &files[self.level_ixs[level]];
                if self.cmp.cmp(k, parse_internal_key(&f.largest).2) <= Ordering::Equal {
                    if self.cmp.cmp(k, parse_internal_key(&f.smallest).2) >= Ordering::Equal {
                        return false;
                    }
                    break;
                }
                self.level_ixs[level] += 1;
            }
        }
        true
    }

    pub fn is_trivial_move(&self) -> bool {
        if self.manual {
            return false;
        }

        let inputs_size;
        if let Some(gp) = self.grandparents.as_ref() {
            inputs_size = total_size(gp.iter());
        } else {
            inputs_size = 0;
        }
        self.num_inputs(0) == 1
            && self.num_inputs(1) == 0
            && inputs_size <= max_grandparent_overlap_bytes(self.max_file_size)
    }

    pub fn should_stop_before(&mut self, k: InternalKey<'_>) -> bool {
        if self.grandparents.is_none() {
            self.seen_key = true;
            return false;
        }
        let grandparents = self.grandparents.as_ref().unwrap();
        while self.grandparent_ix < grandparents.len()
            && self.icmp.cmp(k, &grandparents[self.grandparent_ix].largest) == Ordering::Greater
        {
            if self.seen_key {
                self.overlapped_bytes += grandparents[self.grandparent_ix].size;
            }
            self.grandparent_ix += 1;
        }
        self.seen_key = true;

        if self.overlapped_bytes > max_grandparent_overlap_bytes(self.max_file_size) {
            self.overlapped_bytes = 0;
            true
        } else {
            false
        }
    }
}

/// VersionSet managed the various versions that are live within a database. A single version
/// contains references to the files on disk as they were at a certain point.
pub struct VersionSet {
    dbname: PathBuf,
    opt: Options,
    cmp: InternalKeyCmp,
    cache: Arc<TableCache>,

    pub next_file_num: u64,
    pub manifest_num: u64,
    pub last_seq: u64,
    pub log_num: u64,
    pub prev_log_num: u64,

    current: Option<Shared<Version>>,
    compaction_ptrs: PerLevel<Vec<u8>>,

    /// Registry of every version that has ever been installed as `current` and is still alive.
    /// Readers (gets, iterators, snapshots-in-use) hold `Shared<Version>` clones of OLDER
    /// versions, and the files those versions reference must not be deleted while the version is
    /// alive, even after a newer version has become `current`.
    ///
    /// Entries are `Weak` so a version is dropped as soon as its last strong reference goes away.
    /// `live_files` upgrades each `Weak`, pruning dead ones in place, and unions the files of every
    /// still-live version.
    live_versions: Vec<Weak<RwLock<Version>>>,

    /// Table file numbers that have been allocated for an in-flight table build (an L0 memtable
    /// flush or a compaction output) but are not yet referenced by any version. They exist on disk
    /// while their builder runs, so they must be treated as live by `live_files` — otherwise a
    /// concurrent `delete_obsolete_files` would delete a table that is still being written.
    pending_outputs: HashSet<FileNum>,

    descriptor_log: Option<LogWriter<Box<dyn WritableFile + Send + Sync>>>,
    /// Set when a failed install left behind a new MANIFEST that CURRENT may name although its
    /// edit was never applied. Creating that MANIFEST again would truncate it, so log_and_apply
    /// fails with this error until the database is reopened.
    manifest_install_error: Option<Status>,
}

impl VersionSet {
    // Note: opt.cmp should not contain an InternalKeyCmp at this point, but instead the default or
    // user-supplied one.
    pub fn new<P: AsRef<Path>>(db: P, opt: Options, cache: Arc<TableCache>) -> VersionSet {
        let v = share(Version::new(cache.clone(), &opt));
        let initial = Arc::downgrade(&v);
        VersionSet {
            dbname: db.as_ref().to_owned(),
            cmp: InternalKeyCmp(opt.cmp.clone()),
            opt,
            cache,

            next_file_num: 2,
            manifest_num: 0,
            last_seq: 0,
            log_num: 0,
            prev_log_num: 0,

            current: Some(v),
            compaction_ptrs: Default::default(),
            live_versions: vec![initial],
            pending_outputs: HashSet::new(),
            descriptor_log: None,
            manifest_install_error: None,
        }
    }

    /// add_pending_output records `num` as an in-flight table build so that `live_files` (and hence
    /// `delete_obsolete_files`) will not delete it while it is being written.
    pub fn add_pending_output(&mut self, num: FileNum) {
        self.pending_outputs.insert(num);
    }

    /// remove_pending_output clears the in-flight marker set by `add_pending_output`, to be called
    /// once the file is either installed in a version or has been cleaned up.
    pub fn remove_pending_output(&mut self, num: FileNum) {
        self.pending_outputs.remove(&num);
    }

    pub fn current_summary(&self) -> String {
        self.current.as_ref().unwrap().read().level_summary()
    }

    /// live_files returns the file numbers of every table referenced by any live version, plus the
    /// in-flight table builds. It walks ALL live versions rather than only `current`: a reader
    /// (get, iterator, snapshot-in-use) may still hold an older version whose files must not be
    /// deleted, even though a newer version has since become `current`.
    ///
    /// `&mut self` because it prunes dead `Weak` registry entries in place -- the amortized analog
    /// of a `Version` removing itself from the list in its destructor. `current` is itself in the
    /// registry, so it is covered by the walk.
    pub fn live_files(&mut self) -> HashSet<FileNum> {
        let mut files = HashSet::new();
        // In-flight table builds (memtable flushes and compaction outputs) exist on disk before
        // they are referenced by any version; keep them.
        files.extend(self.pending_outputs.iter().copied());

        // Walk every still-live version, pruning registry entries whose version has been dropped.
        self.live_versions.retain(|weak| {
            if let Some(version) = weak.upgrade() {
                let v = version.read();
                for level in v.files.iter() {
                    for file in level {
                        files.insert(file.num);
                    }
                }
                true
            } else {
                false
            }
        });
        files
    }

    /// current returns a reference to the current version. It panics if there is no current
    /// version.
    pub fn current(&self) -> Shared<Version> {
        assert!(self.current.is_some());
        self.current.as_ref().unwrap().clone()
    }

    pub fn add_version(&mut self, v: Version) {
        // Every version that becomes `current` is registered so that `live_files` keeps its files
        // alive for as long as any reader still holds a strong reference to it. Prune dead entries
        // opportunistically to bound the registry under iterator-heavy workloads.
        self.live_versions.retain(|w| w.strong_count() > 0);
        let shared = share(v);
        self.live_versions.push(Arc::downgrade(&shared));
        self.current = Some(shared);
    }

    pub fn new_file_number(&mut self) -> FileNum {
        self.next_file_num += 1;
        self.next_file_num - 1
    }

    pub fn reuse_file_number(&mut self, n: FileNum) {
        if n == self.next_file_num - 1 {
            self.next_file_num = n;
        }
    }

    pub fn mark_file_number_used(&mut self, n: FileNum) {
        if self.next_file_num <= n {
            self.next_file_num = n + 1;
        }
    }

    /// needs_compaction returns true if a compaction makes sense at this point.
    pub fn needs_compaction(&self) -> bool {
        assert!(self.current.is_some());
        let v = self.current.as_ref().unwrap();
        let v = v.read();
        v.compaction_score.unwrap_or(0.0) >= 1.0 || v.file_to_compact.is_some()
    }

    pub fn pick_compaction(&mut self) -> Option<Compaction> {
        assert!(self.current.is_some());

        let mut c = Compaction::new(&self.opt, Level::ZERO, self.current.clone());
        let level;

        {
            let current = self.current();
            let current = current.read();

            // Size compaction?
            if current.compaction_score.unwrap_or(0.0) >= 1.0 {
                level = current.compaction_level.unwrap();
                assert!(level.next().is_some());

                for f in &current.files[level] {
                    if self.compaction_ptrs[level].is_empty()
                        || self.cmp.cmp(&f.largest, &self.compaction_ptrs[level])
                            == Ordering::Greater
                    {
                        c.add_input(0, f.clone());
                        break;
                    }
                }

                if c.num_inputs(0) == 0 {
                    c.add_input(0, current.files[level][0].clone());
                }
            } else if let Some(ref ftc) = current.file_to_compact {
                // Seek compaction?
                level = current.file_to_compact_lvl;
                c.add_input(0, ftc.clone());
            } else {
                return None;
            }

            c.level = level;
            c.input_version.clone_from(&self.current);

            if level == Level::ZERO {
                let (smallest, largest) = get_range(&self.cmp, c.inputs[0].iter());
                c.inputs[0] = current.overlapping_inputs(level, Some(&smallest), Some(&largest));
                assert!(!c.inputs[0].is_empty());
            }
        }
        // current read guard dropped here before setup_other_inputs acquires it again.

        self.setup_other_inputs(&mut c);
        Some(c)
    }

    /// compact_range returns a compaction of the files in `level` overlapping [from; to], where a
    /// `None` bound leaves that end of the range unbounded.
    pub fn compact_range(
        &mut self,
        level: Level,
        from: Option<InternalKey<'_>>,
        to: Option<InternalKey<'_>>,
    ) -> Option<Compaction> {
        assert!(self.current.is_some());
        let mut inputs = self
            .current
            .as_ref()
            .unwrap()
            .read()
            .overlapping_inputs(level, from, to);
        if inputs.is_empty() {
            return None;
        }

        if level > Level::ZERO {
            let mut total = 0;
            for i in 0..inputs.len() {
                total += inputs[i].size;
                if total >= self.opt.max_file_size {
                    inputs.truncate(i + 1);
                    break;
                }
            }
        }

        let mut c = Compaction::new(&self.opt, level, self.current.clone());
        c.inputs[0] = inputs;
        c.manual = true;
        self.setup_other_inputs(&mut c);
        Some(c)
    }

    fn setup_other_inputs(&mut self, compaction: &mut Compaction) {
        assert!(self.current.is_some());
        let current = self.current.as_ref().unwrap();
        let current = current.read();

        let level = compaction.level;
        let output_level = compaction.output_level();

        // issue-320 fix: pull in files at `level` that share a user key with the boundary of
        // inputs[0]. Without this, compaction can drop a newer entry of a user key while an older
        // same-user-key entry survives in a lower level, resurfacing stale/deleted keys.
        add_boundary_inputs(&self.cmp, &current.files[level], &mut compaction.inputs[0]);
        let (mut smallest, mut largest) = get_range(&self.cmp, compaction.inputs[0].iter());

        // Set up level+1 inputs.
        compaction.inputs[1] =
            current.overlapping_inputs(output_level, Some(&smallest), Some(&largest));
        add_boundary_inputs(
            &self.cmp,
            &current.files[output_level],
            &mut compaction.inputs[1],
        );

        let (mut allstart, mut alllimit) = get_range(
            &self.cmp,
            compaction.inputs[0]
                .iter()
                .chain(compaction.inputs[1].iter()),
        );

        // Check if we can add more inputs in the current level without having to compact more
        // inputs from level+1.
        if !compaction.inputs[1].is_empty() {
            let mut expanded0 = current.overlapping_inputs(level, Some(&allstart), Some(&alllimit));
            add_boundary_inputs(&self.cmp, &current.files[level], &mut expanded0);
            let inputs1_size = total_size(compaction.inputs[1].iter());
            let expanded0_size = total_size(expanded0.iter());
            // ...if we picked up more files in the current level, and the total size is acceptable
            if expanded0.len() > compaction.num_inputs(0)
                && (inputs1_size + expanded0_size) < 25 * self.opt.max_file_size
            {
                let (new_start, new_limit) = get_range(&self.cmp, expanded0.iter());
                let mut expanded1 =
                    current.overlapping_inputs(output_level, Some(&new_start), Some(&new_limit));
                add_boundary_inputs(&self.cmp, &current.files[output_level], &mut expanded1);
                if expanded1.len() == compaction.num_inputs(1) {
                    log!(
                        self.opt.log,
                        "Expanding inputs@{} {}+{} ({}+{} bytes) to {}+{} ({}+{} bytes)",
                        level,
                        compaction.inputs[0].len(),
                        compaction.inputs[1].len(),
                        total_size(compaction.inputs[0].iter()),
                        total_size(compaction.inputs[1].iter()),
                        expanded0.len(),
                        expanded1.len(),
                        total_size(expanded0.iter()),
                        total_size(expanded1.iter())
                    );

                    smallest = new_start;
                    largest = new_limit;
                    compaction.inputs[0] = expanded0;
                    compaction.inputs[1] = expanded1;
                    let (newallstart, newalllimit) = get_range(
                        &self.cmp,
                        compaction.inputs[0]
                            .iter()
                            .chain(compaction.inputs[1].iter()),
                    );
                    allstart = newallstart;
                    alllimit = newalllimit;
                }
            }
        }

        // Set the list of grandparent (l+2) inputs to the files overlapped by the current overall
        // range.
        if let Some(grandparent_level) = output_level.next() {
            let grandparents =
                current.overlapping_inputs(grandparent_level, Some(&allstart), Some(&alllimit));
            compaction.grandparents = Some(grandparents);
        }

        log!(
            self.opt.log,
            "Compacting @{} {:?} .. {:?}",
            level,
            smallest,
            largest
        );

        compaction.edit().set_compact_pointer(level, &largest);
        self.compaction_ptrs[level] = largest;
    }

    /// write_snapshot writes the current version, with all files, to the manifest.
    fn write_snapshot(&mut self) -> Result<usize> {
        assert!(self.descriptor_log.is_some());

        let mut edit = VersionEdit::new();
        edit.set_comparator_name(self.opt.cmp.id());

        // Save compaction pointers.
        for (level, ptr) in self.compaction_ptrs.iter_levels() {
            if !ptr.is_empty() {
                edit.set_compact_pointer(level, ptr);
            }
        }

        let current = self.current.as_ref().unwrap().read();
        // Save files.
        for (level, fs) in current.files.iter_levels() {
            for f in fs {
                edit.add_file(level, FileMetaData::clone(f));
            }
        }
        self.descriptor_log
            .as_mut()
            .unwrap()
            .add_record(&edit.encode())
    }

    /// log_and_apply merges the given edit with the current state and generates a new version. It
    /// writes the VersionEdit to the manifest.
    pub fn log_and_apply(&mut self, mut edit: VersionEdit) -> Result<()> {
        assert!(self.current.is_some());
        if let Some(e) = &self.manifest_install_error {
            return Err(e.clone());
        }

        if edit.log_number.is_none() {
            edit.set_log_num(self.log_num);
        } else {
            assert!(edit.log_number.unwrap() >= self.log_num);
            assert!(edit.log_number.unwrap() < self.next_file_num);
        }
        if edit.prev_log_number.is_none() {
            edit.set_prev_log_num(self.prev_log_num);
        }
        edit.set_next_file(self.next_file_num);
        edit.set_last_seq(self.last_seq);

        let mut v = Version::new(self.cache.clone(), &self.opt);
        {
            let mut builder = Builder::new();
            builder.apply(&edit, &mut self.compaction_ptrs);
            builder.save_to(&self.cmp, &self.current.as_ref().unwrap().read(), &mut v)?;
        }
        self.finalize(&mut v);

        // If a fresh descriptor (MANIFEST) file is created during this call, remember its path so
        // that it can be removed again should the write below fail. `new_manifest_file` is only
        // non-empty when this invocation created the manifest; a reused, still-valid manifest must
        // never be deleted.
        let mut new_manifest_file: Option<PathBuf> = None;
        if self.descriptor_log.is_none() {
            let descname = manifest_file_name(&self.dbname, self.manifest_num);
            edit.set_next_file(self.next_file_num);
            // Wrap the create-and-snapshot sequence so a failure can be rolled back below instead
            // of leaving a half-initialized descriptor_log behind.
            let mut create = || -> Result<()> {
                self.descriptor_log = Some(LogWriter::new(
                    self.opt.env.open_writable_file(Path::new(&descname))?,
                ));
                self.write_snapshot()?;
                Ok(())
            };
            if let Err(e) = create() {
                // We may have opened the file and/or installed a descriptor_log. Tear both down and
                // remove the file before propagating, so recovery state stays consistent.
                self.descriptor_log = None;
                let _ = self.opt.env.delete(Path::new(&descname));
                return Err(e);
            }
            new_manifest_file = Some(descname);
        }

        // Write the new record to the MANIFEST log and persist it. On any failure here (or in the
        // CURRENT-file update below) we must roll back the state that this call created.
        let encoded = edit.encode();
        let mut write = || -> Result<()> {
            if let Some(ref mut lw) = self.descriptor_log {
                lw.add_record(&encoded)?;
                lw.flush()?;
                // Make the MANIFEST record durable before CURRENT can reference it.
                lw.sync()?;
            }
            // If we just created a new descriptor file, install it by writing a new CURRENT file
            // that points to it.
            if new_manifest_file.is_some() {
                set_current_file(self.opt.env.as_ref(), &self.dbname, self.manifest_num)?;
            }
            Ok(())
        };

        match write() {
            Ok(()) => {
                self.add_version(v);
                // log_number was set above.
                self.log_num = edit.log_number.unwrap();
                Ok(())
            }
            Err(e) => {
                // Roll back:
                //  - drop the staged version `v` (never installed into the version set),
                //  - only if THIS call created the manifest, tear down the descriptor log/file
                //    handles and remove the freshly created manifest file -- unless CURRENT may
                //    already name it: set_current_file syncs the directory only after renaming.
                // `v` is dropped at the end of this scope. `next_file_num` was not advanced in this
                // function (the manifest file number was reserved during recovery), so there is
                // nothing to restore there.
                drop(v);
                if let Some(descname) = new_manifest_file {
                    self.descriptor_log = None;
                    let env = self.opt.env.as_ref();
                    if current_may_name_manifest(env, &self.dbname, self.manifest_num) {
                        self.manifest_install_error = Some(e.clone());
                    } else {
                        let _ = env.delete(Path::new(&descname));
                    }
                }
                Err(e)
            }
        }
    }

    fn finalize(&self, v: &mut Version) {
        let mut best_lvl = None;
        let mut best_score = None;

        // The last level is never compacted further.
        for l in Level::all().filter(|l| l.next().is_some()) {
            let score = if l == Level::ZERO {
                v.files[l].len() as f64 / 4.0
            } else {
                let mut max_bytes = 10.0 * f64::from(1 << 20);
                for _ in 0..l.as_usize() - 1 {
                    max_bytes *= 10.0;
                }
                total_size(v.files[l].iter()) as f64 / max_bytes
            };
            if let Some(ref mut b) = best_score {
                if *b < score {
                    *b = score;
                    best_lvl = Some(l);
                }
            } else {
                best_score = Some(score);
                best_lvl = Some(l);
            }
        }
        v.compaction_score = best_score;
        v.compaction_level = best_lvl;
    }

    /// recover recovers the state of a LevelDB instance from the files on disk. If recover()
    /// returns true, the a manifest needs to be written eventually (using log_and_apply()).
    pub fn recover(&mut self) -> Result<bool> {
        assert!(self.current.is_some());

        let mut current = read_current_file(self.opt.env.as_ref(), &self.dbname)?;
        let len = current.len();
        current.truncate(len - 1);
        let current = Path::new(&current);

        let descfilename = self.dbname.join(current);
        let mut builder = Builder::new();
        {
            let mut descfile = match self.opt.env.open_sequential_file(&descfilename) {
                Err(e) if e.code == StatusCode::NotFound => {
                    return err(
                        StatusCode::Corruption,
                        &format!("CURRENT points to a non-existent file: {}", e),
                    );
                }
                r => r?,
            };
            let mut logreader = LogReader::new(
                &mut descfile,
                // checksum=
                true,
            );

            let mut log_number = None;
            let mut prev_log_number = None;
            let mut next_file_number = None;
            let mut last_seq = None;

            let mut buf = Vec::new();
            loop {
                // Every edit in the MANIFEST is needed to reconstruct the current version, so
                // both read errors and skipped corrupt records fail recovery.
                let read = logreader.read(&mut buf)?;
                if let Some(dropped) = logreader.take_dropped().into_iter().next() {
                    return Err(dropped.reason.annotate(descfilename.display().to_string()));
                }
                if !read {
                    break;
                }
                let edit = VersionEdit::decode_from(&buf)?;

                // Validate the comparator name against the one the DB is being opened with: a
                // MANIFEST records the USER comparator's name (write_snapshot stores
                // `self.opt.cmp.id()`), so a mismatch means the caller supplied a different
                // comparator than the DB was created with, which would corrupt the on-disk
                // ordering. Reject with InvalidArgument rather than open.
                if let Some(name) = edit.comparator_name() {
                    if name != self.opt.cmp.id() {
                        return err(
                            StatusCode::InvalidArgument,
                            &format!(
                                "comparator '{}' from MANIFEST does not match existing \
                                 comparator '{}'",
                                name,
                                self.opt.cmp.id()
                            ),
                        );
                    }
                }

                builder.apply(&edit, &mut self.compaction_ptrs);
                if let Some(ln) = edit.log_number {
                    log_number = Some(ln);
                }
                if let Some(nfn) = edit.next_file_number {
                    next_file_number = Some(nfn);
                }
                if let Some(ls) = edit.last_seq {
                    last_seq = Some(ls);
                }
                if let Some(pln) = edit.prev_log_number {
                    prev_log_number = Some(pln);
                }
            }

            if let Some(ln) = log_number {
                self.log_num = ln;
                self.mark_file_number_used(ln);
            } else {
                return err(
                    StatusCode::Corruption,
                    "no meta-lognumber entry in descriptor",
                );
            }
            if let Some(nfn) = next_file_number {
                self.next_file_num = nfn + 1;
            } else {
                return err(
                    StatusCode::Corruption,
                    "no meta-next-file entry in descriptor",
                );
            }
            if let Some(ls) = last_seq {
                self.last_seq = ls;
            } else {
                return err(
                    StatusCode::Corruption,
                    "no last-sequence entry in descriptor",
                );
            }
            if let Some(pln) = prev_log_number {
                self.prev_log_num = pln;
                self.mark_file_number_used(prev_log_number.unwrap());
            } else {
                self.prev_log_num = 0;
            }
        }

        let mut v = Version::new(self.cache.clone(), &self.opt);
        builder.save_to(&self.cmp, &self.current.as_ref().unwrap().read(), &mut v)?;
        self.finalize(&mut v);
        self.add_version(v);
        self.manifest_num = self.next_file_num - 1;
        log!(
            self.opt.log,
            "Recovered manifest with next_file={} manifest_num={} log_num={} prev_log_num={} \
             last_seq={}",
            self.next_file_num,
            self.manifest_num,
            self.log_num,
            self.prev_log_num,
            self.last_seq
        );

        // A new manifest needs to be written only if we don't reuse the existing one.
        Ok(!self.reuse_manifest(&descfilename, current))
    }

    /// reuse_manifest checks whether the current manifest can be reused.
    fn reuse_manifest(
        &mut self,
        current_manifest_path: &Path,
        current_manifest_base: &Path,
    ) -> bool {
        // Note: The original has only one option, reuse_logs; reuse_logs has to be set in order to
        // reuse manifests.
        // However, there's not much that stops us from reusing manifests without reusing logs or
        // vice versa. One issue exists though: If no write operations are done, empty log files
        // will accumulate every time a DB is opened, until at least one write happens (otherwise,
        // the logs won't be compacted and deleted).
        if !self.opt.reuse_manifest {
            return false;
        }
        // The original doesn't reuse manifests; we do.
        if let Ok((num, typ)) = parse_file_name(current_manifest_base) {
            if typ != FileType::Descriptor {
                return false;
            }
            if let Ok(size) = self.opt.env.size_of(Path::new(current_manifest_path)) {
                if size >= self.opt.max_file_size {
                    return false;
                }

                assert!(self.descriptor_log.is_none());
                let s = self
                    .opt
                    .env
                    .open_appendable_file(Path::new(current_manifest_path));
                if let Ok(f) = s {
                    log!(self.opt.log, "reusing manifest {:?}", current_manifest_path);
                    self.descriptor_log = Some(LogWriter::new_with_off(f, size));
                    self.manifest_num = num;
                    return true;
                } else {
                    log!(self.opt.log, "reuse_manifest: {}", s.err().unwrap());
                }
            }
        }
        false
    }
}

/// make_input_iterator returns an iterator over the inputs of a compaction, reading the tables
/// through `cache`. It needs no VersionSet, so the level-0 inputs it opens are not opened under the
/// VersionSet's lock.
///
/// If one of the input tables cannot be opened at all (missing file / unreadable header), the
/// error is propagated unconditionally so the compaction aborts, regardless of
/// `paranoid_checks`. Silently dropping an input here would delete the input file on commit
/// with zero/partial output -> data loss. Read errors later on stop the iterator, which reports
/// them through `status()`.
///
/// As in LevelDB, `paranoid_checks` makes the iterator verify block checksums even if
/// `verify_checksums` is off.
pub fn make_input_iterator(
    c: &Compaction,
    cache: &Arc<TableCache>,
    opt: &Options,
) -> Result<Box<dyn LdbIterator + Send>> {
    let cap = if c.level == Level::ZERO {
        c.num_inputs(0) + 1
    } else {
        2
    };
    let paranoid = opt.paranoid_checks;
    let mut iters: Vec<Box<dyn LdbIterator + Send>> = Vec::with_capacity(cap);
    for i in 0..2 {
        if c.num_inputs(i) == 0 {
            continue;
        }
        if i == 0 && c.level == Level::ZERO {
            // Add individual iterators for L0 tables.
            for fi in 0..c.num_inputs(i) {
                let f = &c.inputs[i][fi];
                let f_num = f.num;
                let s = cache.get_table(f_num);
                match s {
                    Ok(tbl) if paranoid => iters.push(Box::new(tbl.verifying_iter())),
                    Ok(tbl) => iters.push(Box::new(tbl.iter())),
                    Err(e) => {
                        return Err(
                            e.annotate(format!("error opening compaction input table {}", f_num))
                        );
                    }
                }
            }
        } else {
            // Create concatenating iterator higher levels.
            let iter = new_version_iter(c.inputs[i].clone(), cache.clone(), opt.cmp.clone());
            if paranoid {
                iters.push(Box::new(iter.verifying_checksums()));
            } else {
                iters.push(Box::new(iter));
            }
        }
    }
    assert!(iters.len() <= cap);
    let cmp: Arc<dyn Cmp + Send + Sync> = Arc::new(InternalKeyCmp(opt.cmp.clone()));
    Ok(Box::new(MergingIter::new(cmp, iters)))
}

struct Builder {
    // (added, deleted) files per level.
    deleted: PerLevel<Vec<FileNum>>,
    added: PerLevel<Vec<FileMetaHandle>>,
}

impl Builder {
    fn new() -> Builder {
        Builder {
            deleted: Default::default(),
            added: Default::default(),
        }
    }

    /// apply applies the edits recorded in edit to the builder state. compaction pointers are
    /// copied to the supplied compaction_ptrs array.
    fn apply(&mut self, edit: &VersionEdit, compaction_ptrs: &mut PerLevel<Vec<u8>>) {
        for c in edit.compaction_ptrs.iter() {
            compaction_ptrs[c.level].clone_from(&c.key);
        }
        for &(level, num) in edit.deleted.iter() {
            self.deleted[level].push(num);
        }
        for &(level, ref f) in edit.new_files.iter() {
            let f = f.clone();
            let seeks = std::cmp::max(f.size / 16384, 100);
            // `f` is freshly owned here, so this atomic store just initializes its seek budget.
            f.allowed_seeks
                .store(seeks, std::sync::atomic::Ordering::SeqCst);
            // Remove this file from the list of deleted files.
            self.deleted[level] = self.deleted[level]
                .iter()
                .filter_map(|d| if *d != f.num { Some(*d) } else { None })
                .collect();
            self.added[level].push(Arc::new(f));
        }
    }

    /// maybe_add_file adds a file f at level to version v, if it's not already marked as deleted
    /// in this edit. It also checks that the ordering of files is preserved: the MANIFEST is
    /// on-disk, trusted-but-unvalidated input, so a violation here means a corrupt/malicious
    /// MANIFEST rather than an internal bug, and must surface as `Err(Corruption)` instead of
    /// aborting the process.
    fn maybe_add_file(
        &mut self,
        cmp: &InternalKeyCmp,
        v: &mut Version,
        level: Level,
        f: FileMetaHandle,
    ) -> Result<()> {
        // Only add file if it's not already deleted.
        if self.deleted[level].iter().any(|d| *d == f.num) {
            return Ok(());
        }
        {
            let files = &v.files[level];
            if level > Level::ZERO && !files.is_empty() {
                // File must be after last file in level.
                if cmp.cmp(&files[files.len() - 1].largest, &f.smallest) != Ordering::Less {
                    return err(
                        StatusCode::Corruption,
                        "corrupt MANIFEST: files at the same level are not in order or overlap",
                    );
                }
            }
        }
        v.files[level].push(f);
        Ok(())
    }

    /// save_to saves the edits applied to the builder to v, adding all non-deleted files from
    /// Version base to v. base is only read: it may be the published current Version. Returns
    /// `Err(Corruption)` if the resulting files violate the no-overlap invariant for level>0,
    /// since that state can only be reached via a corrupt MANIFEST.
    fn save_to(&mut self, cmp: &InternalKeyCmp, base: &Version, v: &mut Version) -> Result<()> {
        for level in Level::all() {
            sort_files_by_smallest(cmp, &mut self.added[level]);
            let basefiles = &base.files[level];
            // Every Version's files come out of an earlier save_to, so they are already sorted.
            debug_assert!(basefiles
                .windows(2)
                .all(|w| { cmp.cmp(&w[0].smallest, &w[1].smallest) != Ordering::Greater }));
            v.files[level].reserve(basefiles.len() + self.added[level].len());

            let iadded = self.added[level].iter().cloned();
            let ibasefiles = basefiles.iter().cloned();
            let merged = merge_iters(iadded, ibasefiles, |a, b| cmp.cmp(&a.smallest, &b.smallest));
            for m in merged {
                self.maybe_add_file(cmp, v, level, m)?;
            }

            // Make sure that there is no overlap in higher levels.
            if level == Level::ZERO {
                continue;
            }
            for i in 1..v.files[level].len() {
                let (prev, this) = (&v.files[level][i - 1], &v.files[level][i]);
                if cmp.cmp(&prev.largest, &this.smallest) >= Ordering::Equal {
                    return err(
                        StatusCode::Corruption,
                        "corrupt MANIFEST: overlapping files at the same level",
                    );
                }
            }
        }
        Ok(())
    }
}

fn manifest_name(file_num: FileNum) -> PathBuf {
    Path::new(&format!("MANIFEST-{:06}", file_num)).to_owned()
}

pub fn manifest_file_name<P: AsRef<Path>>(dbname: P, file_num: FileNum) -> PathBuf {
    dbname.as_ref().join(manifest_name(file_num))
}

fn temp_file_name<P: AsRef<Path>>(dbname: P, file_num: FileNum) -> PathBuf {
    dbname.as_ref().join(format!("{:06}.dbtmp", file_num))
}

fn current_file_name<P: AsRef<Path>>(dbname: P) -> PathBuf {
    dbname.as_ref().join("CURRENT").to_owned()
}

pub fn read_current_file(env: &dyn Env, dbname: &Path) -> Result<String> {
    let mut current = String::new();
    let mut f = env.open_sequential_file(Path::new(&current_file_name(dbname)))?;
    f.read_to_string(&mut current)?;
    if current.is_empty() || !current.ends_with('\n') {
        return err(
            StatusCode::Corruption,
            "current file is empty or has no newline",
        );
    }
    Ok(current)
}

/// current_may_name_manifest returns whether CURRENT names the given MANIFEST. An unreadable
/// CURRENT counts as naming it, so that a MANIFEST it might reference is never deleted.
fn current_may_name_manifest(env: &dyn Env, dbname: &Path, manifest_num: FileNum) -> bool {
    match read_current_file(env, dbname) {
        Ok(current) => Path::new(current.trim_end_matches('\n')) == manifest_name(manifest_num),
        Err(_) => true,
    }
}

pub fn set_current_file<P: AsRef<Path>>(
    env: &dyn Env,
    dbname: P,
    manifest_file_num: FileNum,
) -> Result<()> {
    let dbname = dbname.as_ref();
    let manifest_base = manifest_name(manifest_file_num);
    let tempfile = temp_file_name(dbname, manifest_file_num);
    {
        let mut f = env.open_writable_file(Path::new(&tempfile))?;
        f.write_all(manifest_base.display().to_string().as_bytes())?;
        f.write_all(b"\n")?;
        // Persist the temp CURRENT contents before the rename.
        f.sync()?;
    }
    let currentfile = current_file_name(dbname);
    if let Err(e) = env.rename(Path::new(&tempfile), Path::new(&currentfile)) {
        // ignore error.
        let _ = env.delete(Path::new(&tempfile));
        return Err(e);
    }
    // Make the rename itself durable so a crash can't leave CURRENT missing
    // or pointing at a non-durable MANIFEST.
    env.sync_directory(dbname)?;
    Ok(())
}

/// sort_files_by_smallest sorts the list of files by the smallest keys of the files.
fn sort_files_by_smallest<C: Cmp>(cmp: &C, files: &mut [FileMetaHandle]) {
    files.sort_by(|a, b| cmp.cmp(&a.smallest, &b.smallest))
}

/// merge_iters merges and collects the items from two sorted iterators.
fn merge_iters<
    Item,
    C: Fn(&Item, &Item) -> Ordering,
    I: Iterator<Item = Item>,
    J: Iterator<Item = Item>,
>(
    mut iter_a: I,
    mut iter_b: J,
    cmp: C,
) -> Vec<Item> {
    let mut a = iter_a.next();
    let mut b = iter_b.next();
    let mut out = vec![];
    while a.is_some() && b.is_some() {
        let ord = cmp(a.as_ref().unwrap(), b.as_ref().unwrap());
        if ord == Ordering::Less {
            out.push(a.unwrap());
            a = iter_a.next();
        } else {
            out.push(b.unwrap());
            b = iter_b.next();
        }
    }

    // Push cached elements.
    if let Some(a_) = a {
        out.push(a_);
    }
    if let Some(b_) = b {
        out.push(b_);
    }

    // Push remaining elements from either iterator.
    for a in iter_a {
        out.push(a);
    }
    for b in iter_b {
        out.push(b);
    }
    out
}

/// get_range returns the indices of the files within files that have the smallest lower bound
/// respectively the largest upper bound.
fn get_range<'a, C: Cmp, I: Iterator<Item = &'a FileMetaHandle>>(
    c: &C,
    files: I,
) -> (Vec<u8>, Vec<u8>) {
    let mut smallest = None;
    let mut largest = None;
    for f in files {
        if smallest.is_none() {
            smallest = Some(f.smallest.clone());
        }
        if largest.is_none() {
            largest = Some(f.largest.clone());
        }
        if c.cmp(&f.smallest, smallest.as_ref().unwrap()) == Ordering::Less {
            smallest = Some(f.smallest.clone());
        }
        if c.cmp(&f.largest, largest.as_ref().unwrap()) == Ordering::Greater {
            largest = Some(f.largest.clone());
        }
    }
    (smallest.unwrap(), largest.unwrap())
}

/// find_largest_key returns the largest internal key (in `icmp` order) among `files`, or None if
/// `files` is empty.
fn find_largest_key(icmp: &InternalKeyCmp, files: &[FileMetaHandle]) -> Option<Vec<u8>> {
    let mut largest: Option<Vec<u8>> = None;
    for f in files {
        match largest {
            None => largest = Some(f.largest.clone()),
            Some(ref l) if icmp.cmp(&f.largest, l) == Ordering::Greater => {
                largest = Some(f.largest.clone())
            }
            _ => {}
        }
    }
    largest
}

/// find_smallest_boundary_file finds the file b2=(l2, u2) in `level_files` with the smallest
/// boundary l2 such that l2 > largest_key and user_key(l2) == user_key(largest_key).
fn find_smallest_boundary_file(
    icmp: &InternalKeyCmp,
    level_files: &[FileMetaHandle],
    largest_key: &[u8],
) -> Option<FileMetaHandle> {
    let largest_user_key = parse_internal_key(largest_key).2;
    let mut smallest_boundary_file: Option<FileMetaHandle> = None;
    for f in level_files {
        let smallest = f.smallest.clone();
        if icmp.cmp(&smallest, largest_key) == Ordering::Greater
            && icmp.cmp_inner(parse_internal_key(&smallest).2, largest_user_key) == Ordering::Equal
        {
            let is_smaller = match smallest_boundary_file {
                None => true,
                Some(ref cur) => icmp.cmp(&smallest, &cur.smallest) == Ordering::Less,
            };
            if is_smaller {
                smallest_boundary_file = Some(f.clone());
            }
        }
    }
    smallest_boundary_file
}

/// add_boundary_inputs extends `compaction_files` with "boundary" files from `level_files`: files
/// that share a user key with the largest key of `compaction_files`.
///
/// NOTE: a user key can be split across two files at the same level when its versions straddle a
/// snapshot boundary. Without pulling in the boundary file, a compaction could move only part of
/// that user key's versions, leaving files whose key ranges overlap and violating the invariant
/// that files within a level (other than level 0) have disjoint key ranges.
fn add_boundary_inputs(
    icmp: &InternalKeyCmp,
    level_files: &[FileMetaHandle],
    compaction_files: &mut Vec<FileMetaHandle>,
) {
    let mut largest_key = match find_largest_key(icmp, compaction_files) {
        None => return,
        Some(k) => k,
    };

    loop {
        match find_smallest_boundary_file(icmp, level_files, &largest_key) {
            Some(boundary) => {
                largest_key = boundary.largest.clone();
                compaction_files.push(boundary);
            }
            None => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::version::testutil::make_version;
    use crate::env::mem_env::MemEnv;
    use crate::env::{FileLock, Logger, RandomAccess};
    use crate::options;
    use crate::util::cache::Cache;
    use crate::util::cmp::DefaultCmp;
    use crate::util::key_types::LookupKey;
    use crate::util::test_util::LdbIteratorIter;
    use crate::util::types::{FileMetaData, MAX_SEQUENCE_NUMBER};

    use std::io::Read;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

    fn example_files() -> Vec<FileMetaHandle> {
        let f1 = FileMetaData {
            num: 1,
            size: 10,
            smallest: b"f".to_vec(),
            largest: b"g".to_vec(),
            ..Default::default()
        };
        let f2 = FileMetaData {
            num: 2,
            size: 20,
            smallest: b"e".to_vec(),
            largest: b"f".to_vec(),
            ..Default::default()
        };
        let f3 = FileMetaData {
            num: 3,
            size: 30,
            smallest: b"a".to_vec(),
            largest: b"b".to_vec(),
            ..Default::default()
        };
        let f4 = FileMetaData {
            num: 4,
            size: 40,
            smallest: b"q".to_vec(),
            largest: b"z".to_vec(),
            ..Default::default()
        };
        vec![f1, f2, f3, f4].into_iter().map(Arc::new).collect()
    }

    // Builds a file metadata handle whose smallest/largest are internal keys for the given user
    // keys and sequence numbers.
    fn boundary_file(num: u64, smallest: (&[u8], u64), largest: (&[u8], u64)) -> FileMetaHandle {
        Arc::new(FileMetaData {
            num,
            size: 0,
            smallest: LookupKey::new(smallest.0, smallest.1)
                .internal_key()
                .to_vec()
                .into(),
            largest: LookupKey::new(largest.0, largest.1)
                .internal_key()
                .to_vec()
                .into(),
            ..Default::default()
        })
    }

    /// sized_file returns a file of `size` bytes spanning the user keys [smallest, largest].
    fn sized_file(num: u64, size: usize, smallest: &[u8], largest: &[u8]) -> FileMetaHandle {
        Arc::new(FileMetaData {
            num,
            size,
            smallest: LookupKey::new(smallest, 100).internal_key().to_vec(),
            largest: LookupKey::new(largest, 100).internal_key().to_vec(),
            ..Default::default()
        })
    }

    /// version_set_with returns a VersionSet whose current version holds the given
    /// `(level, file)` pairs.
    fn version_set_with(opt: &Options, files: Vec<(usize, FileMetaHandle)>) -> VersionSet {
        let cache = Arc::new(TableCache::new(
            "db",
            opt.clone(),
            share(Cache::new(128)),
            100,
        ));
        let mut vs = VersionSet::new("db", opt.clone(), cache.clone());
        let mut v = Version::new(cache, opt);
        for (level, f) in files {
            v.files[Level::of(level)].push(f);
        }
        vs.finalize(&mut v);
        vs.add_version(v);
        vs
    }

    fn file_nums(files: &[FileMetaHandle]) -> Vec<FileNum> {
        files.iter().map(|f| f.num).collect()
    }

    #[test]
    fn test_add_boundary_inputs_pulls_in_matching_user_key() {
        let icmp = InternalKeyCmp(Arc::new(DefaultCmp));
        // Compaction set: a single file ending at user key "100".
        let f1 = boundary_file(1, (b"100", 3), (b"100", 2));
        // Level file b2 starts at the same user key "100" with a smaller (older) sequence number,
        // so its smallest internal key is > f1.largest. It must be pulled in.
        let b2 = boundary_file(2, (b"100", 1), (b"200", 3));
        // Unrelated file, should not be pulled in.
        let other = boundary_file(3, (b"300", 5), (b"400", 5));

        let level_files = vec![b2.clone(), other];
        let mut compaction_files = vec![f1.clone()];
        add_boundary_inputs(&icmp, &level_files, &mut compaction_files);

        assert_eq!(2, compaction_files.len());
        assert_eq!(1, compaction_files[0].num);
        assert_eq!(2, compaction_files[1].num);
    }

    #[test]
    fn test_add_boundary_inputs_chains_multiple_boundary_files() {
        let icmp = InternalKeyCmp(Arc::new(DefaultCmp));
        let f1 = boundary_file(1, (b"100", 6), (b"100", 5));
        let b2 = boundary_file(2, (b"100", 4), (b"100", 3));
        let b3 = boundary_file(3, (b"100", 2), (b"100", 1));

        let level_files = vec![b3.clone(), b2.clone()];
        let mut compaction_files = vec![f1];
        add_boundary_inputs(&icmp, &level_files, &mut compaction_files);

        // Both boundary files share user key "100" and chain off each other's largest key.
        assert_eq!(3, compaction_files.len());
        assert_eq!(2, compaction_files[1].num);
        assert_eq!(3, compaction_files[2].num);
    }

    #[test]
    fn test_add_boundary_inputs_no_match_adds_nothing() {
        let icmp = InternalKeyCmp(Arc::new(DefaultCmp));
        let f1 = boundary_file(1, (b"100", 3), (b"100", 2));
        // Level files share no user key with f1's largest user key.
        let other1 = boundary_file(2, (b"200", 5), (b"300", 5));
        let other2 = boundary_file(3, (b"400", 5), (b"500", 5));

        let level_files = vec![other1, other2];
        let mut compaction_files = vec![f1];
        add_boundary_inputs(&icmp, &level_files, &mut compaction_files);

        assert_eq!(1, compaction_files.len());
        assert_eq!(1, compaction_files[0].num);
    }

    #[test]
    fn test_add_boundary_inputs_empty_compaction_files() {
        let icmp = InternalKeyCmp(Arc::new(DefaultCmp));
        let level_files = vec![boundary_file(2, (b"100", 1), (b"200", 3))];
        let mut compaction_files: Vec<FileMetaHandle> = vec![];
        add_boundary_inputs(&icmp, &level_files, &mut compaction_files);
        assert!(compaction_files.is_empty());
    }

    // Port of version_set_test.cc AddBoundaryInputsTest.TestTwoBoundaryFiles.
    #[test]
    fn test_add_boundary_inputs_two_boundary_files() {
        let icmp = InternalKeyCmp(Arc::new(DefaultCmp));
        let f1 = boundary_file(1, (b"100", 6), (b"100", 5));
        let f2 = boundary_file(2, (b"100", 2), (b"300", 1));
        let f3 = boundary_file(3, (b"100", 4), (b"100", 3));

        let level_files = vec![f2, f3, f1.clone()];
        let mut compaction_files = vec![f1];
        add_boundary_inputs(&icmp, &level_files, &mut compaction_files);

        assert_eq!(vec![1, 3, 2], file_nums(&compaction_files));
    }

    // Port of version_set_test.cc AddBoundaryInputsTest.TestDisjoinFilePointers: the compaction
    // file is not itself one of the level's files.
    #[test]
    fn test_add_boundary_inputs_disjoint_file_pointers() {
        let icmp = InternalKeyCmp(Arc::new(DefaultCmp));
        let f1 = boundary_file(1, (b"100", 6), (b"100", 5));
        let f2 = boundary_file(2, (b"100", 6), (b"100", 5));
        let f3 = boundary_file(3, (b"100", 2), (b"300", 1));
        let f4 = boundary_file(4, (b"100", 4), (b"100", 3));

        let level_files = vec![f2, f3, f4];
        let mut compaction_files = vec![f1];
        add_boundary_inputs(&icmp, &level_files, &mut compaction_files);

        assert_eq!(vec![1, 4, 3], file_nums(&compaction_files));
    }

    #[test]
    fn test_version_set_merge_iters() {
        let v1 = vec![2, 4, 6, 8, 10];
        let v2 = vec![1, 3, 5, 7];
        assert_eq!(
            vec![1, 2, 3, 4, 5, 6, 7, 8, 10],
            merge_iters(v1.into_iter(), v2.into_iter(), |a, b| a.cmp(b))
        );
    }

    #[test]
    fn test_version_set_total_size() {
        assert_eq!(100, total_size(example_files().iter()));
    }

    #[test]
    fn test_version_set_get_range() {
        let cmp = DefaultCmp;
        let fs = example_files();
        assert_eq!((b"a".to_vec(), b"z".to_vec()), get_range(&cmp, fs.iter()));
    }

    #[test]
    fn test_version_set_builder() {
        let (v, opt) = make_version();

        let fmd = FileMetaData {
            num: 21,
            size: 123,
            smallest: LookupKey::new(b"klm", 777).internal_key().to_vec(),
            largest: LookupKey::new(b"kop", 700).internal_key().to_vec(),
            ..Default::default()
        };

        let mut ve = VersionEdit::new();
        ve.add_file(Level::of(1), fmd);
        // This deletion should be undone by apply().
        ve.delete_file(Level::of(1), 21);
        ve.delete_file(Level::ZERO, 2);
        ve.set_compact_pointer(Level::of(2), LookupKey::new(b"xxx", 123).internal_key());

        let mut b = Builder::new();
        let mut ptrs: PerLevel<Vec<u8>> = Default::default();
        b.apply(&ve, &mut ptrs);

        assert_eq!(
            &[120_u8, 120, 120, 1, 123, 0, 0, 0, 0, 0, 0],
            ptrs[Level::of(2)].as_slice()
        );
        assert_eq!(2, b.deleted[Level::ZERO][0]);
        assert_eq!(1, b.added[Level::of(1)].len());

        let mut v2 = Version::new(
            Arc::new(TableCache::new(
                "db",
                opt.clone(),
                share(Cache::new(128)),
                100,
            )),
            &opt,
        );
        b.save_to(&InternalKeyCmp(opt.cmp.clone()), &v, &mut v2)
            .unwrap();
        // Second file in L0 was removed.
        assert_eq!(1, v2.files[Level::ZERO].len());
        // File was added to L1.
        assert_eq!(4, v2.files[Level::of(1)].len());
        assert_eq!(21, v2.files[Level::of(1)][3].num);
    }

    #[test]
    fn test_version_set_log_and_apply() {
        let (_, mut opt) = make_version();
        // This test exercises write_snapshot() directly after recover(), which requires the
        // manifest to be reused (so that descriptor_log is set by recover). Opt in explicitly.
        opt.reuse_manifest = true;
        let mut vs = VersionSet::new(
            "db",
            opt.clone(),
            Arc::new(TableCache::new(
                "db",
                opt.clone(),
                share(Cache::new(128)),
                100,
            )),
        );

        assert_eq!(2, vs.new_file_number());
        // Simulate NewDB
        {
            let mut ve = VersionEdit::new();
            ve.set_comparator_name("leveldb.BytewiseComparator");
            ve.set_log_num(10);
            ve.set_next_file(20);
            ve.set_last_seq(30);

            // Write first manifest to be recovered from.
            let manifest = manifest_file_name("db", 19);
            let mffile = opt.env.open_writable_file(Path::new(&manifest)).unwrap();
            let mut lw = LogWriter::new(mffile);
            lw.add_record(&ve.encode()).unwrap();
            lw.flush().unwrap();
            set_current_file(opt.env.as_ref(), "db", 19).unwrap();
        }

        // Recover from new state.
        {
            vs.recover().unwrap();
            assert_eq!(10, vs.log_num);
            assert_eq!(21, vs.next_file_num);
            assert_eq!(30, vs.last_seq);
            assert_eq!(
                0,
                vs.current.as_ref().unwrap().read().files[Level::ZERO].len()
            );
            assert_eq!(
                0,
                vs.current.as_ref().unwrap().read().files[Level::of(1)].len()
            );
            assert_eq!(35, vs.write_snapshot().unwrap());
        }

        // Simulate compaction by adding a file.
        {
            let mut ve = VersionEdit::new();
            ve.set_log_num(11);
            let fmd = FileMetaData {
                num: 21,
                size: 123,
                smallest: LookupKey::new(b"abc", 777).internal_key().to_vec(),
                largest: LookupKey::new(b"def", 700).internal_key().to_vec(),
                ..Default::default()
            };
            ve.add_file(Level::of(1), fmd);
            vs.log_and_apply(ve).unwrap();

            assert!(opt.env.exists(&Path::new("db").join("CURRENT")).unwrap());
            assert!(opt
                .env
                .exists(&Path::new("db").join("MANIFEST-000019"))
                .unwrap());
            // next_file_num and last_seq are untouched by log_and_apply
            assert_eq!(21, vs.new_file_number());
            assert_eq!(22, vs.next_file_num);
            assert_eq!(30, vs.last_seq);
            // the following fields are touched by log_and_apply.
            assert_eq!(11, vs.log_num);

            // The previous "compaction" should have added one file to the first level in the
            // current version.
            assert_eq!(
                0,
                vs.current.as_ref().unwrap().read().files[Level::ZERO].len()
            );
            assert_eq!(
                1,
                vs.current.as_ref().unwrap().read().files[Level::of(1)].len()
            );
            assert_eq!(63, vs.write_snapshot().unwrap());
        }
    }

    /// An Env whose sync_directory fails while `fail_sync_dir` is set.
    struct FlakyDirEnv {
        inner: MemEnv,
        fail_sync_dir: AtomicBool,
    }

    impl Env for FlakyDirEnv {
        fn open_sequential_file(&self, p: &Path) -> Result<Box<dyn Read + Send>> {
            self.inner.open_sequential_file(p)
        }
        fn open_random_access_file(&self, p: &Path) -> Result<Box<dyn RandomAccess + Send + Sync>> {
            self.inner.open_random_access_file(p)
        }
        fn open_writable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
            self.inner.open_writable_file(p)
        }
        fn open_appendable_file(&self, p: &Path) -> Result<Box<dyn WritableFile + Send + Sync>> {
            self.inner.open_appendable_file(p)
        }
        fn exists(&self, p: &Path) -> Result<bool> {
            self.inner.exists(p)
        }
        fn children(&self, p: &Path) -> Result<Vec<PathBuf>> {
            self.inner.children(p)
        }
        fn size_of(&self, p: &Path) -> Result<usize> {
            self.inner.size_of(p)
        }
        fn delete(&self, p: &Path) -> Result<()> {
            self.inner.delete(p)
        }
        fn mkdir(&self, p: &Path) -> Result<()> {
            self.inner.mkdir(p)
        }
        fn rmdir(&self, p: &Path) -> Result<()> {
            self.inner.rmdir(p)
        }
        fn rename(&self, a: &Path, b: &Path) -> Result<()> {
            self.inner.rename(a, b)
        }
        fn sync_directory(&self, p: &Path) -> Result<()> {
            if self.fail_sync_dir.load(AtomicOrdering::SeqCst) {
                return err(StatusCode::IOError, "injected sync_directory failure");
            }
            self.inner.sync_directory(p)
        }
        fn lock(&self, p: &Path) -> Result<FileLock> {
            self.inner.lock(p)
        }
        fn unlock(&self, l: FileLock) -> Result<()> {
            self.inner.unlock(l)
        }
        fn new_logger(&self, p: &Path) -> Result<Logger> {
            self.inner.new_logger(p)
        }
        fn micros(&self) -> u64 {
            self.inner.micros()
        }
        fn sleep_for(&self, d: std::time::Duration) {
            self.inner.sleep_for(d)
        }
    }

    fn new_version_set(opt: &Options) -> VersionSet {
        let cache = TableCache::new("db", opt.clone(), share(Cache::new(128)), 100);
        VersionSet::new("db", opt.clone(), Arc::new(cache))
    }

    /// failed_manifest_install returns a VersionSet whose install of a fresh MANIFEST failed in the
    /// directory sync after CURRENT had been renamed to name it. The returned Options' env is
    /// healthy again.
    fn failed_manifest_install() -> (VersionSet, Options) {
        let env = Arc::new(FlakyDirEnv {
            inner: MemEnv::new(),
            fail_sync_dir: AtomicBool::new(false),
        });
        let mut opt = options::for_test();
        opt.env = env.clone();

        let mut ve = VersionEdit::new();
        ve.set_comparator_name(opt.cmp.id());
        ve.set_log_num(10);
        ve.set_next_file(20);
        ve.set_last_seq(30);
        let manifest = manifest_file_name("db", 19);
        let mut lw = LogWriter::new(opt.env.open_writable_file(&manifest).unwrap());
        lw.add_record(&ve.encode()).unwrap();
        lw.flush().unwrap();
        set_current_file(opt.env.as_ref(), "db", 19).unwrap();

        let mut vs = new_version_set(&opt);
        vs.recover().unwrap();
        env.fail_sync_dir.store(true, AtomicOrdering::SeqCst);
        assert!(vs.log_and_apply(VersionEdit::new()).is_err());
        env.fail_sync_dir.store(false, AtomicOrdering::SeqCst);
        (vs, opt)
    }

    #[test]
    fn test_version_set_failed_manifest_install_keeps_current_manifest() {
        let (_, opt) = failed_manifest_install();
        // CURRENT may already name the new MANIFEST, so the rollback must have kept it.
        new_version_set(&opt).recover().unwrap();
    }

    #[test]
    fn test_version_set_refuses_log_and_apply_after_failed_manifest_install() {
        let (mut vs, opt) = failed_manifest_install();
        let current = read_current_file(opt.env.as_ref(), Path::new("db")).unwrap();
        let manifest = Path::new("db").join(current.trim_end());
        let size = opt.env.size_of(&manifest).unwrap();

        // Retrying would rewrite the MANIFEST that CURRENT names from scratch.
        assert!(vs.log_and_apply(VersionEdit::new()).is_err());
        assert_eq!(size, opt.env.size_of(&manifest).unwrap());
        new_version_set(&opt).recover().unwrap();
    }

    #[test]
    fn test_version_set_recover_reports_missing_manifest_as_corruption() {
        let opt = options::for_test();
        set_current_file(opt.env.as_ref(), "db", 19).unwrap();
        let cache = TableCache::new("db", opt.clone(), share(Cache::new(128)), 100);
        let mut vs = VersionSet::new("db", opt, Arc::new(cache));

        let e = vs.recover().expect_err("recover must fail");
        assert_eq!(StatusCode::Corruption, e.code);
    }

    #[test]
    fn test_version_set_utils() {
        let (v, opt) = make_version();
        let mut vs = VersionSet::new(
            "db",
            opt.clone(),
            Arc::new(TableCache::new("db", opt, share(Cache::new(128)), 100)),
        );
        vs.add_version(v);
        // live_files()
        assert_eq!(9, vs.live_files().len());
        assert!(vs.live_files().contains(&3));

        let v = vs.current();
        let v = v.read();
        // num_level_bytes()
        assert_eq!(483, v.num_level_bytes(Level::ZERO));
        assert_eq!(651, v.num_level_bytes(Level::of(1)));
        assert_eq!(468, v.num_level_bytes(Level::of(2)));
        // num_level_files()
        assert_eq!(2, v.num_level_files(Level::ZERO));
        assert_eq!(3, v.num_level_files(Level::of(1)));
        assert_eq!(2, v.num_level_files(Level::of(2)));
        // new_file_number()
        assert_eq!(2, vs.new_file_number());
        assert_eq!(3, vs.new_file_number());
    }

    #[test]
    fn test_version_set_pick_compaction() {
        let (mut v, opt) = make_version();
        let mut vs = VersionSet::new(
            "db",
            opt.clone(),
            Arc::new(TableCache::new("db", opt, share(Cache::new(128)), 100)),
        );

        v.compaction_score = Some(2.0);
        v.compaction_level = Some(Level::ZERO);
        vs.add_version(v);

        // Size compaction
        {
            let c = vs.pick_compaction().unwrap();
            assert_eq!(2, c.inputs[0].len());
            assert_eq!(1, c.inputs[1].len());
            assert_eq!(0, c.level.as_usize());
            assert!(c.input_version.is_some());
        }
        // Seek compaction
        {
            let current = vs.current();
            current.write().compaction_score = None;
            current.write().compaction_level = None;
            current.write().file_to_compact_lvl = Level::of(1);

            let fmd = current.read().files[Level::of(1)][0].clone();
            current.write().file_to_compact = Some(fmd);

            let c = vs.pick_compaction().unwrap();
            assert_eq!(3, c.inputs[0].len()); // inputs on l+0 are expanded.
            assert_eq!(1, c.inputs[1].len());
            assert_eq!(1, c.level.as_usize());
            assert!(c.input_version.is_some());
        }
    }

    /// size_compaction_at returns a VersionSet holding `files` whose current version asks for a
    /// size compaction of `level`.
    fn size_compaction_at(
        level: usize,
        opt: &Options,
        files: Vec<(usize, FileMetaHandle)>,
    ) -> VersionSet {
        let vs = version_set_with(opt, files);
        let current = vs.current();
        current.write().compaction_score = Some(2.0);
        current.write().compaction_level = Some(Level::of(level));
        vs
    }

    #[test]
    fn test_version_set_setup_other_inputs_expands_level_inputs() {
        // Picking L1 file 1 pulls in L2 file 4, which overlaps all of L1; L1 can then grow to
        // files 1-3 without adding any L2 input.
        let opt = options::for_test();
        let mut vs = size_compaction_at(
            1,
            &opt,
            vec![
                (1, sized_file(1, 100, b"a", b"c")),
                (1, sized_file(2, 100, b"d", b"f")),
                (1, sized_file(3, 100, b"g", b"i")),
                (2, sized_file(4, 100, b"a", b"i")),
            ],
        );

        let c = vs.pick_compaction().unwrap();
        assert_eq!(vec![1, 2, 3], file_nums(&c.inputs[0]));
        assert_eq!(vec![4], file_nums(&c.inputs[1]));
        // The compaction pointer advances to the largest key of the expanded inputs.
        assert_eq!(
            LookupKey::new(b"i", 100).internal_key(),
            vs.compaction_ptrs[Level::of(1)].as_slice()
        );
    }

    #[test]
    fn test_version_set_setup_other_inputs_expansion_respects_byte_limit() {
        let mut opt = options::for_test();
        opt.max_file_size = 100;
        // Expanding to files 1-3 would compact 3100 bytes, over the 25 * max_file_size limit.
        let mut vs = size_compaction_at(
            1,
            &opt,
            vec![
                (1, sized_file(1, 1000, b"a", b"c")),
                (1, sized_file(2, 1000, b"d", b"f")),
                (1, sized_file(3, 1000, b"g", b"i")),
                (2, sized_file(4, 100, b"a", b"i")),
            ],
        );

        let c = vs.pick_compaction().unwrap();
        assert_eq!(vec![1], file_nums(&c.inputs[0]));
    }

    #[test]
    fn test_version_set_pick_compaction_wraps_compaction_pointer() {
        let opt = options::for_test();
        let mut vs = size_compaction_at(
            1,
            &opt,
            vec![
                (1, sized_file(1, 100, b"a", b"c")),
                (1, sized_file(2, 100, b"d", b"f")),
            ],
        );
        vs.compaction_ptrs[Level::of(1)] = LookupKey::new(b"d", 100).internal_key().to_vec();

        let c = vs.pick_compaction().unwrap();
        assert_eq!(vec![2], file_nums(&c.inputs[0]));
        // The pointer is now past every file, so picking starts over at the first one.
        let c = vs.pick_compaction().unwrap();
        assert_eq!(vec![1], file_nums(&c.inputs[0]));
    }

    #[test]
    fn test_compaction_should_stop_before_grandparent_overlap() {
        let mut opt = options::for_test();
        opt.max_file_size = 100;
        let mut c = Compaction::new(&opt, Level::ZERO, None);
        c.grandparents = Some(vec![
            sized_file(1, 600, b"a", b"b"),
            sized_file(2, 600, b"c", b"d"),
            sized_file(3, 600, b"e", b"f"),
            sized_file(4, 600, b"g", b"h"),
        ]);
        let key = |k: &[u8]| LookupKey::new(k, 100).internal_key().to_vec();

        // The first key passes grandparent 1, which is not counted.
        assert!(!c.should_stop_before(&key(b"c")));
        // Passing grandparent 2 makes 600 bytes.
        assert!(!c.should_stop_before(&key(b"e")));
        // Passing grandparent 3 makes 1200 bytes, over 10 * max_file_size; the count restarts
        // for the next output file.
        assert!(c.should_stop_before(&key(b"g")));
        assert!(!c.should_stop_before(&key(b"g")));
    }

    /// iterator_properties tests that it contains len elements and that they are ordered in
    /// ascending order by cmp.
    fn iterator_properties<It: LdbIterator>(
        mut it: It,
        len: usize,
        cmp: Arc<dyn Cmp + Send + Sync>,
    ) {
        let mut wr = LdbIteratorIter::wrap(&mut it);
        let first = wr.next().unwrap();
        let mut count = 1;
        wr.fold(first, |(a, _), (b, c)| {
            assert_eq!(Ordering::Less, cmp.cmp(&a, &b));
            count += 1;
            (b, c)
        });
        assert_eq!(len, count);
    }

    #[test]
    fn test_version_set_compaction() {
        let (v, opt) = make_version();
        let mut vs = VersionSet::new(
            "db",
            opt.clone(),
            Arc::new(TableCache::new("db", opt, share(Cache::new(128)), 100)),
        );
        time_test!();
        vs.add_version(v);

        {
            // approximate_offset()
            let v = vs.current();
            assert_eq!(
                0,
                v.read()
                    .tables()
                    .approximate_offset(LookupKey::new(b"aaa", 9000).internal_key())
            );
            assert_eq!(
                232,
                v.read()
                    .tables()
                    .approximate_offset(LookupKey::new(b"bab", 9000).internal_key())
            );
            // 917, not 1134: approximate_offset compares internal keys with the internal-key
            // comparator. The lookup "fab"@9000 sorts BEFORE the stored "fab"@<lower-seq> entry,
            // so the file whose largest key is "fab" contributes only the in-table offset of that
            // key's block, not its full file size.
            assert_eq!(
                917,
                v.read()
                    .tables()
                    .approximate_offset(LookupKey::new(b"fab", 9000).internal_key())
            );
        }
        // The following tests reuse the same version set and verify that various compactions work
        // like they should.
        {
            time_test!("compaction tests");
            // compact level 0 with a partial range.
            let from = LookupKey::new(b"000", 1000);
            let to = LookupKey::new(b"ab", 1010);
            let c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert_eq!(2, c.inputs[0].len());
            assert_eq!(1, c.inputs[1].len());
            assert_eq!(1, c.grandparents.unwrap().len());

            // compact level 0, but entire range of keys in version.
            let from = LookupKey::new(b"000", 1000);
            let to = LookupKey::new(b"zzz", 1010);
            let c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert_eq!(2, c.inputs[0].len());
            assert_eq!(1, c.inputs[1].len());
            assert_eq!(1, c.grandparents.as_ref().unwrap().len());
            iterator_properties(
                make_input_iterator(&c, &vs.cache, &vs.opt).unwrap(),
                12,
                Arc::new(vs.cmp.clone()),
            );

            // Expand input range on higher level.
            let from = LookupKey::new(b"dab", 1000);
            let to = LookupKey::new(b"eab", 1010);
            let c = vs
                .compact_range(
                    Level::of(1),
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert_eq!(3, c.inputs[0].len());
            assert_eq!(1, c.inputs[1].len());
            assert_eq!(0, c.grandparents.as_ref().unwrap().len());
            iterator_properties(
                make_input_iterator(&c, &vs.cache, &vs.opt).unwrap(),
                12,
                Arc::new(vs.cmp.clone()),
            );

            // is_trivial_move
            let from = LookupKey::new(b"fab", 1000);
            let to = LookupKey::new(b"fba", 1010);
            let mut c = vs
                .compact_range(
                    Level::of(2),
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            // A manual compaction must never take the trivial-move fast path, even when
            // the inputs would otherwise qualify (single file, no overlap).
            assert!(c.manual);
            assert!(!c.is_trivial_move());
            // The same inputs DO qualify for a trivial move for an automatic compaction.
            c.manual = false;
            assert!(c.is_trivial_move());

            // should_stop_before
            let from = LookupKey::new(b"000", 1000);
            let to = LookupKey::new(b"zzz", 1010);
            let mid = LookupKey::new(b"abc", 1010);
            let mut c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert!(!c.should_stop_before(from.internal_key()));
            assert!(!c.should_stop_before(mid.internal_key()));
            assert!(!c.should_stop_before(to.internal_key()));

            // is_base_level_for
            let from = LookupKey::new(b"000", 1000);
            let to = LookupKey::new(b"zzz", 1010);
            let mut c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert!(c.is_base_level_for(b"aaa"));
            assert!(!c.is_base_level_for(b"hac"));

            // input/add_input_deletions
            let from = LookupKey::new(b"000", 1000);
            let to = LookupKey::new(b"zzz", 1010);
            let mut c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            for inp in &[(0, 0, 1), (0, 1, 2), (1, 0, 3)] {
                let f = &c.inputs[inp.0][inp.1];
                assert_eq!(inp.2, f.num);
            }
            c.add_input_deletions();
            assert_eq!(23, c.edit().encode().len())
        }
    }

    #[test]
    fn test_version_set_compact_range_stops_at_max_file_size() {
        let mut opt = options::for_test();
        opt.max_file_size = 1000;
        let mut vs = version_set_with(
            &opt,
            vec![
                (1, sized_file(10, 1000, b"a", b"b")),
                (1, sized_file(11, 1000, b"c", b"d")),
                (1, sized_file(12, 1000, b"e", b"f")),
            ],
        );

        let from = LookupKey::new(b"a", MAX_SEQUENCE_NUMBER);
        let to = LookupKey::new(b"z", 0);
        let c = vs
            .compact_range(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            )
            .unwrap();
        // The first file alone already reaches max_file_size.
        assert_eq!(vec![10], file_nums(&c.inputs[0]));
    }

    // A compaction input that cannot be opened must NEVER be silently dropped: doing so would
    // delete the input file on commit with zero/partial output (data loss). Upstream LevelDB aborts
    // the compaction unconditionally via the merging iterator's status in DoCompactionWork,
    // REGARDLESS of paranoid_checks. So make_input_iterator must propagate the open error in both
    // configurations.
    #[test]
    fn test_make_input_iterator_open_error_propagates() {
        for paranoid in [true, false] {
            // Fresh in-memory env so that the referenced L0 table file does not exist.
            let mut opt = options::for_test();
            opt.paranoid_checks = paranoid;

            let cache = Arc::new(TableCache::new(
                "db",
                opt.clone(),
                share(Cache::new(128)),
                100,
            ));
            let vs = VersionSet::new("db", opt.clone(), cache);

            // L0 compaction referencing a table number that has no backing file.
            let mut c = Compaction::new(&opt, Level::ZERO, None);
            let missing = FileMetaData {
                num: 424242,
                size: 10,
                smallest: LookupKey::new(b"aaa", 1).internal_key().to_vec(),
                largest: LookupKey::new(b"zzz", 1).internal_key().to_vec(),
                ..Default::default()
            };
            c.add_input(0, Arc::new(missing));

            // The open failure must surface as an error rather than a partial (silently truncated)
            // iterator, independent of paranoid_checks.
            let res = make_input_iterator(&c, &vs.cache, &vs.opt);
            assert!(
                res.is_err(),
                "expected make_input_iterator to propagate the table-open error \
                 (paranoid_checks = {paranoid})"
            );
        }
    }

    // Covers this module's private file-naming helpers: manifest/temp/CURRENT file names. Log and
    // lock file names are covered in db_impl.rs; table and info-log file names are covered in
    // table_cache.rs / db_impl.rs's own tests.
    #[test]
    fn test_cpp_port_filename_construction_manifest_temp_current() {
        use crate::util::types::parse_file_name;

        let fname = manifest_file_name("foo", 2);
        assert_eq!(fname.parent().unwrap(), Path::new("foo"));
        let (num, typ) = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(num, 2);
        assert_eq!(typ, crate::util::types::FileType::Descriptor);

        let fname = temp_file_name("tmp", 999);
        assert_eq!(fname.parent().unwrap(), Path::new("tmp"));
        let (num, typ) = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(num, 999);
        assert_eq!(typ, crate::util::types::FileType::Temp);

        let fname = current_file_name("foo");
        assert_eq!(fname.parent().unwrap(), Path::new("foo"));
        let (num, typ) = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(num, 0);
        assert_eq!(typ, crate::util::types::FileType::Current);
    }

    #[test]
    fn test_log_and_apply_does_not_lock_current_version_for_writing() {
        let (_, opt) = make_version();
        let mut vs = new_version_set(&opt);
        let current = vs.current();
        let reader = current.read();

        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut ve = VersionEdit::new();
            ve.add_file(
                Level::of(1),
                FileMetaData::clone(&sized_file(5, 100, b"a", b"b")),
            );
            tx.send(vs.log_and_apply(ve)).unwrap();
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(10));
        drop(reader);
        result
            .expect("log_and_apply blocked on a reader of the current Version")
            .unwrap();
    }

    // A MANIFEST is trusted, unvalidated input -- corruption (bit rot, truncation, a
    // hand-edited/malicious file) can describe two files at the same level>0 whose ranges
    // overlap. Applying such an edit must surface `Result::Err(Corruption)` rather than
    // panicking the process.
    #[test]
    fn test_corrupt_manifest_overlapping_files_errors() {
        let (_, opt) = make_version();
        let mut vs = VersionSet::new(
            "corrupt-manifest-db",
            opt.clone(),
            Arc::new(TableCache::new(
                "corrupt-manifest-db",
                opt.clone(),
                share(Cache::new(128)),
                100,
            )),
        );

        // Two files at level 1 whose ranges overlap -- not producible by a correct compaction,
        // but perfectly representable (and hence possible after corruption) in a VersionEdit.
        let f_a = FileMetaData {
            num: 100,
            size: 10,
            smallest: LookupKey::new(b"a", 5).internal_key().to_vec(),
            largest: LookupKey::new(b"m", 5).internal_key().to_vec(),
            ..Default::default()
        };
        let f_b = FileMetaData {
            num: 101,
            size: 10,
            smallest: LookupKey::new(b"c", 5).internal_key().to_vec(),
            largest: LookupKey::new(b"z", 5).internal_key().to_vec(),
            ..Default::default()
        };

        let mut ve = VersionEdit::new();
        ve.add_file(Level::of(1), f_a);
        ve.add_file(Level::of(1), f_b);

        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| vs.log_and_apply(ve)));

        assert!(
            result.is_ok() && result.unwrap().is_err(),
            "corrupt manifest with overlapping same-level files must surface a Corruption error, \
             not panic or be silently accepted as Ok"
        );
    }
}
