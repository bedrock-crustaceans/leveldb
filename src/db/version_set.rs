use crate::db::infolog::log;
use crate::db::table_cache::TableCache;
use crate::db::version::{
    max_grandparent_overlap_bytes, new_version_iter, total_size, FileMetaHandle, Version,
};
use crate::db::version_edit::VersionEdit;
use crate::env::{Env, WritableFile};
use crate::log::{LogReader, LogWriter};
use crate::options::{Options, SanitizedOptions};
use crate::util::cmp::{Cmp, InternalKeyCmp};
use crate::util::error::{err, Result, Status, StatusCode};
use crate::util::key_types::{InternalKey, InternalKeyBuf, UserKey};
use crate::util::merging_iter::MergingIter;
use crate::util::types::{
    parse_file_name, share, FileMetaData, FileNum, LdbIterator, Level, ParsedName, PerLevel,
    SequenceNumber, Shared, L0_COMPACTION_TRIGGER,
};

use std::cmp::Ordering;
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use parking_lot::RwLock;

/// The files a compaction merges.
#[derive(Default)]
pub struct Inputs {
    /// The files at the compaction's level.
    pub level: Vec<FileMetaHandle>,
    /// The files at the level below that overlap them.
    pub next: Vec<FileMetaHandle>,
}

/// A planned compaction: which files to merge into which level.
pub struct Compaction {
    level: Level,
    output_level: Level,
    max_file_size: usize,
    input_version: Shared<Version>,
    cmp: Arc<dyn Cmp + Send + Sync>,
    icmp: InternalKeyCmp,

    manual: bool,

    inputs: Inputs,
    /// The files below `output_level` that the inputs overlap.
    grandparents: Vec<FileMetaHandle>,
    edit: VersionEdit,
}

impl Compaction {
    /// Plans a compaction of `inputs` from `level` of `input_version` into the level below.
    /// `level` must not be the last level.
    // Note: opt.cmp should be the user-supplied or default comparator (not an InternalKeyCmp).
    pub fn new(
        opt: &Options,
        input_version: Shared<Version>,
        level: Level,
        inputs: Inputs,
        grandparents: Vec<FileMetaHandle>,
        manual: bool,
    ) -> Compaction {
        Compaction {
            level,
            output_level: level
                .next()
                .expect("a compaction never starts at the last level"),
            max_file_size: opt.max_file_size,
            input_version,
            cmp: opt.cmp.clone(),
            icmp: InternalKeyCmp(opt.cmp.clone()),
            manual,
            inputs,
            grandparents,
            edit: VersionEdit::new(),
        }
    }

    pub fn level(&self) -> Level {
        self.level
    }

    /// The level this compaction writes to, the one below `level`.
    pub fn output_level(&self) -> Level {
        self.output_level
    }

    pub fn inputs(&self) -> &Inputs {
        &self.inputs
    }

    pub fn edit(&mut self) -> &mut VersionEdit {
        &mut self.edit
    }

    pub fn into_edit(self) -> VersionEdit {
        self.edit
    }

    /// add_input_deletions marks the current input files as deleted in the inner VersionEdit.
    pub fn add_input_deletions(&mut self) {
        let inputs = [
            (self.level, &self.inputs.level),
            (self.output_level, &self.inputs.next),
        ];
        for (level, files) in inputs {
            for f in files {
                self.edit.delete_file(level, f.num);
            }
        }
    }

    pub fn is_trivial_move(&self) -> bool {
        if self.manual {
            return false;
        }

        self.inputs.level.len() == 1
            && self.inputs.next.is_empty()
            && total_size(self.grandparents.iter())
                <= max_grandparent_overlap_bytes(self.max_file_size)
    }
}

/// How far a compaction's output, written in key order, has advanced through the files of the
/// deeper levels.
#[derive(Default)]
pub struct OutputCursor {
    /// Per level, the first file of the input version that the current key may lie in.
    level_ixs: PerLevel<usize>,
    grandparent_ix: usize,
    /// Bytes of the grandparents that the current output file overlaps.
    overlapped_bytes: usize,
    seen_key: bool,
}

impl OutputCursor {
    /// is_base_level_for checks whether the given key may exist in levels higher than `c`'s
    /// level plus 2. I.e., whether the levels for this compaction are the last ones to contain
    /// the key. Keys must be passed in increasing order.
    pub fn is_base_level_for(&mut self, c: &Compaction, k: &UserKey) -> bool {
        let v = c.input_version.read();
        let Some(grandparent_level) = c.output_level.next() else {
            return true;
        };
        for level in grandparent_level.and_below() {
            let files = &v.files[level];
            while self.level_ixs[level] < files.len() {
                let f = &files[self.level_ixs[level]];
                if c.cmp.cmp(k.as_bytes(), f.largest.user_key().as_bytes()) <= Ordering::Equal {
                    if c.cmp.cmp(k.as_bytes(), f.smallest.user_key().as_bytes()) >= Ordering::Equal
                    {
                        return false;
                    }
                    break;
                }
                self.level_ixs[level] += 1;
            }
        }
        true
    }

    /// should_stop_before returns whether `c`'s current output file should end before `k`, so
    /// that it does not overlap too many grandparent bytes. Keys must be passed in increasing
    /// order.
    pub fn should_stop_before(&mut self, c: &Compaction, k: &InternalKey) -> bool {
        let grandparents = &c.grandparents;
        while self.grandparent_ix < grandparents.len()
            && c.icmp
                .compare(k, &grandparents[self.grandparent_ix].largest)
                == Ordering::Greater
        {
            if self.seen_key {
                self.overlapped_bytes += grandparents[self.grandparent_ix].size;
            }
            self.grandparent_ix += 1;
        }
        self.seen_key = true;

        if self.overlapped_bytes > max_grandparent_overlap_bytes(c.max_file_size) {
            self.overlapped_bytes = 0;
            true
        } else {
            false
        }
    }
}

type ManifestWriter = LogWriter<Box<dyn WritableFile + Send + Sync>>;

/// The MANIFEST that `log_and_apply` appends edits to.
enum Manifest {
    /// None is open: the next `log_and_apply` creates one, starting with a snapshot of the current
    /// state, and names it in CURRENT.
    Unopened,
    Open(ManifestWriter),
    /// A failed install left behind a new MANIFEST that CURRENT may name although its edit was
    /// never applied. Creating that MANIFEST again would truncate it, so `log_and_apply` fails
    /// with this error until the database is reopened.
    Poisoned(Status),
}

/// VersionSet managed the various versions that are live within a database. A single version
/// contains references to the files on disk as they were at a certain point.
pub struct VersionSet {
    dbname: PathBuf,
    opt: SanitizedOptions,
    cmp: InternalKeyCmp,
    cache: Arc<TableCache>,

    pub next_file_num: FileNum,
    /// The number of the MANIFEST to write to. Until `recover` reserves one, the first MANIFEST
    /// of a new database.
    pub manifest_num: FileNum,
    last_seq: SequenceNumber,
    /// The oldest WAL that is not yet compacted into a table, if any.
    pub log_num: Option<FileNum>,
    pub prev_log_num: Option<FileNum>,

    current: Shared<Version>,
    /// Per level, the largest key of the last compaction there; the next one starts after it.
    compaction_ptrs: PerLevel<Option<InternalKeyBuf>>,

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

    manifest: Manifest,
}

impl VersionSet {
    // Note: opt.cmp should not contain an InternalKeyCmp at this point, but instead the default or
    // user-supplied one.
    pub fn new<P: AsRef<Path>>(db: P, opt: SanitizedOptions, cache: Arc<TableCache>) -> VersionSet {
        let v = share(Version::new(cache.clone(), &opt));
        let initial = Arc::downgrade(&v);
        VersionSet {
            dbname: db.as_ref().to_owned(),
            cmp: InternalKeyCmp(opt.cmp.clone()),
            opt,
            cache,

            next_file_num: FIRST_MANIFEST.next().unwrap(),
            manifest_num: FIRST_MANIFEST,
            last_seq: SequenceNumber::ZERO,
            log_num: None,
            prev_log_num: None,

            current: v,
            compaction_ptrs: Default::default(),
            live_versions: vec![initial],
            pending_outputs: HashSet::new(),
            manifest: Manifest::Unopened,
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
        self.current.read().level_summary()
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

    /// current returns a reference to the current version.
    pub fn current(&self) -> Shared<Version> {
        self.current.clone()
    }

    pub fn add_version(&mut self, v: Version) {
        // Every version that becomes `current` is registered so that `live_files` keeps its files
        // alive for as long as any reader still holds a strong reference to it. Prune dead entries
        // opportunistically to bound the registry under iterator-heavy workloads.
        self.live_versions.retain(|w| w.strong_count() > 0);
        let shared = share(v);
        self.live_versions.push(Arc::downgrade(&shared));
        self.current = shared;
    }

    /// The sequence number of the newest write.
    pub fn last_sequence(&self) -> SequenceNumber {
        self.last_seq
    }

    /// Accounts for `n` more writes. The write path checks that their sequence numbers fit before
    /// it hands them out, so this panics only on a bug.
    pub fn advance_last_sequence(&mut self, n: u64) {
        self.last_seq = self
            .last_seq
            .checked_add(n)
            .expect("the write path checked that the sequence numbers fit");
    }

    /// Raises the last sequence number to `seq`, unless it is already past it.
    pub fn raise_last_sequence_to(&mut self, seq: SequenceNumber) {
        self.last_seq = self.last_seq.max(seq);
    }

    /// Allocates a file number. Like `mark_file_number_used`, fails only after a corrupt
    /// MANIFEST or a foreign file has used up the numbers.
    pub fn new_file_number(&mut self) -> Result<FileNum> {
        let n = self.next_file_num;
        self.next_file_num = n.next()?;
        Ok(n)
    }

    pub fn reuse_file_number(&mut self, n: FileNum) {
        if n.next().is_ok_and(|next| next == self.next_file_num) {
            self.next_file_num = n;
        }
    }

    pub fn mark_file_number_used(&mut self, n: FileNum) -> Result<()> {
        if self.next_file_num <= n {
            self.next_file_num = n.next()?;
        }
        Ok(())
    }

    /// needs_compaction returns true if a compaction makes sense at this point.
    pub fn needs_compaction(&self) -> bool {
        let v = self.current.read();
        v.size_compaction.is_some_and(|(_, score)| score >= 1.0) || v.file_to_compact.is_some()
    }

    pub fn pick_compaction(&mut self) -> Option<Compaction> {
        let (level, inputs) = {
            let current = self.current.read();

            // Size compaction?
            let (level, inputs) =
                if let Some((level, _)) = current.size_compaction.filter(|&(_, s)| s >= 1.0) {
                    assert!(level.next().is_some());
                    let first = current.files[level].iter().find(|f| {
                        self.compaction_ptrs[level].as_ref().is_none_or(|ptr| {
                            self.cmp.compare(&f.largest, ptr) == Ordering::Greater
                        })
                    });
                    let first = first.unwrap_or(&current.files[level][0]);
                    (level, vec![first.clone()])
                } else if let Some((ftc, ftc_level)) = &current.file_to_compact {
                    // Seek compaction?
                    (*ftc_level, vec![ftc.clone()])
                } else {
                    return None;
                };

            if level == Level::ZERO {
                let (smallest, largest) = get_range(&self.cmp, inputs.iter());
                let inputs = current.overlapping_inputs(level, Some(&smallest), Some(&largest));
                assert!(!inputs.is_empty());
                (level, inputs)
            } else {
                (level, inputs)
            }
        };
        // current read guard dropped here before setup_other_inputs acquires it again.

        Some(self.setup_other_inputs(level, inputs, false))
    }

    /// compact_range returns a compaction of the files in `level` overlapping [from; to], where a
    /// `None` bound leaves that end of the range unbounded.
    pub fn compact_range(
        &mut self,
        level: Level,
        from: Option<&InternalKey>,
        to: Option<&InternalKey>,
    ) -> Option<Compaction> {
        let mut inputs = self.current.read().overlapping_inputs(level, from, to);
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

        Some(self.setup_other_inputs(level, inputs, true))
    }

    /// setup_other_inputs plans a compaction of `level_inputs` at `level`, adding the files they
    /// overlap in the level below, and more files of `level` where that adds no files below.
    fn setup_other_inputs(
        &mut self,
        level: Level,
        level_inputs: Vec<FileMetaHandle>,
        manual: bool,
    ) -> Compaction {
        let current = self.current.read();

        let output_level = level
            .next()
            .expect("a compaction never starts at the last level");
        let mut inputs = Inputs {
            level: level_inputs,
            next: vec![],
        };

        // issue-320 fix: pull in files at `level` that share a user key with the boundary of
        // `inputs.level`. Without this, compaction can drop a newer entry of a user key while an
        // older same-user-key entry survives in a lower level, resurfacing stale/deleted keys.
        add_boundary_inputs(&self.cmp, &current.files[level], &mut inputs.level);
        let (mut smallest, mut largest) = get_range(&self.cmp, inputs.level.iter());

        // Set up level+1 inputs.
        inputs.next = current.overlapping_inputs(output_level, Some(&smallest), Some(&largest));
        add_boundary_inputs(&self.cmp, &current.files[output_level], &mut inputs.next);

        let (mut allstart, mut alllimit) =
            get_range(&self.cmp, inputs.level.iter().chain(inputs.next.iter()));

        // Check if we can add more inputs in the current level without having to compact more
        // inputs from level+1.
        if !inputs.next.is_empty() {
            let mut expanded0 = current.overlapping_inputs(level, Some(&allstart), Some(&alllimit));
            add_boundary_inputs(&self.cmp, &current.files[level], &mut expanded0);
            let inputs1_size = total_size(inputs.next.iter());
            let expanded0_size = total_size(expanded0.iter());
            // ...if we picked up more files in the current level, and the total size is acceptable
            if expanded0.len() > inputs.level.len()
                && (inputs1_size + expanded0_size) < 25 * self.opt.max_file_size
            {
                let (new_start, new_limit) = get_range(&self.cmp, expanded0.iter());
                let mut expanded1 =
                    current.overlapping_inputs(output_level, Some(&new_start), Some(&new_limit));
                add_boundary_inputs(&self.cmp, &current.files[output_level], &mut expanded1);
                if expanded1.len() == inputs.next.len() {
                    log!(
                        self.opt.log,
                        "Expanding inputs@{} {}+{} ({}+{} bytes) to {}+{} ({}+{} bytes)",
                        level,
                        inputs.level.len(),
                        inputs.next.len(),
                        total_size(inputs.level.iter()),
                        total_size(inputs.next.iter()),
                        expanded0.len(),
                        expanded1.len(),
                        total_size(expanded0.iter()),
                        total_size(expanded1.iter())
                    );

                    smallest = new_start;
                    largest = new_limit;
                    inputs.level = expanded0;
                    inputs.next = expanded1;
                    let (newallstart, newalllimit) =
                        get_range(&self.cmp, inputs.level.iter().chain(inputs.next.iter()));
                    allstart = newallstart;
                    alllimit = newalllimit;
                }
            }
        }

        // Set the list of grandparent (l+2) inputs to the files overlapped by the current overall
        // range.
        let grandparents = match output_level.next() {
            Some(grandparent_level) => {
                current.overlapping_inputs(grandparent_level, Some(&allstart), Some(&alllimit))
            }
            None => vec![],
        };

        log!(
            self.opt.log,
            "Compacting @{} {:?} .. {:?}",
            level,
            smallest,
            largest
        );

        let mut compaction = Compaction::new(
            &self.opt,
            self.current.clone(),
            level,
            inputs,
            grandparents,
            manual,
        );
        compaction.edit().set_compact_pointer(level, &largest);
        self.compaction_ptrs[level] = Some(largest);
        compaction
    }

    /// write_snapshot writes the current version, with all files, to a MANIFEST.
    fn write_snapshot(&self, log: &mut ManifestWriter) -> Result<usize> {
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(self.opt.cmp.id());

        // Save compaction pointers.
        for (level, ptr) in self.compaction_ptrs.iter_levels() {
            if let Some(ptr) = ptr {
                edit.set_compact_pointer(level, ptr);
            }
        }

        let current = self.current.read();
        // Save files.
        for (level, fs) in current.files.iter_levels() {
            for f in fs {
                edit.add_file(level, f.to_new_file());
            }
        }
        log.add_record(&edit.encode())
    }

    /// log_and_apply merges the given edit with the current state and generates a new version. It
    /// writes the VersionEdit to the manifest.
    pub fn log_and_apply(&mut self, mut edit: VersionEdit) -> Result<()> {
        if let Manifest::Poisoned(e) = &self.manifest {
            return Err(e.clone());
        }

        match edit.log_number {
            None => edit.set_log_num(self.log_num),
            Some(log_num) => {
                assert!(log_num >= self.log_num);
                assert!(log_num < Some(self.next_file_num));
            }
        }
        if edit.prev_log_number.is_none() {
            edit.set_prev_log_num(self.prev_log_num);
        }
        edit.set_next_file(self.next_file_num);
        edit.set_last_seq(self.last_sequence());

        let mut v = Version::new(self.cache.clone(), &self.opt);
        {
            let mut builder = Builder::new();
            builder.apply(&edit, &mut self.compaction_ptrs);
            builder.save_to(&self.cmp, &self.current.read(), &mut v)?;
        }
        self.finalize(&mut v);

        // A MANIFEST created by this call stays local, with its path, until CURRENT names it, so
        // that a failure below leaves no MANIFEST open. A reused, still-valid MANIFEST is never
        // deleted.
        let mut new_manifest: Option<(ManifestWriter, PathBuf)> = None;
        if let Manifest::Unopened = self.manifest {
            let descname = manifest_file_name(&self.dbname, self.manifest_num);
            edit.set_next_file(self.next_file_num);
            let create = || -> Result<ManifestWriter> {
                let mut log =
                    LogWriter::new(self.opt.env.open_writable_file(Path::new(&descname))?);
                self.write_snapshot(&mut log)?;
                Ok(log)
            };
            match create() {
                Ok(log) => new_manifest = Some((log, descname)),
                Err(e) => {
                    // Remove the file, if it was created, before propagating, so recovery state
                    // stays consistent.
                    let _ = self.opt.env.delete(Path::new(&descname));
                    return Err(e);
                }
            }
        }

        // Write the new record to the MANIFEST log and persist it. On any failure here (or in the
        // CURRENT-file update below) we must roll back the state that this call created.
        let encoded = edit.encode();
        let mut write = || -> Result<()> {
            let log = match (&mut new_manifest, &mut self.manifest) {
                (Some((log, _)), _) | (None, Manifest::Open(log)) => log,
                (None, Manifest::Unopened | Manifest::Poisoned(_)) => {
                    unreachable!("an unopened MANIFEST was created above, a poisoned one refused")
                }
            };
            log.add_record(&encoded)?;
            log.flush()?;
            // Make the MANIFEST record durable before CURRENT can reference it.
            log.sync()?;
            // If we just created a new descriptor file, install it by writing a new CURRENT file
            // that points to it.
            if new_manifest.is_some() {
                set_current_file(self.opt.env.as_ref(), &self.dbname, self.manifest_num)?;
            }
            Ok(())
        };

        match write() {
            Ok(()) => {
                if let Some((log, _)) = new_manifest {
                    self.manifest = Manifest::Open(log);
                }
                self.add_version(v);
                // log_number was set above.
                self.log_num = edit.log_number.unwrap();
                Ok(())
            }
            Err(e) => {
                // Roll back:
                //  - drop the staged version `v` (never installed into the version set),
                //  - only if THIS call created the manifest, close it and remove the file --
                //    unless CURRENT may already name it: set_current_file syncs the directory only
                //    after renaming.
                // `next_file_num` was not advanced in this function (the manifest file number was
                // reserved during recovery), so there is nothing to restore there.
                drop(v);
                if let Some((log, descname)) = new_manifest {
                    drop(log);
                    let env = self.opt.env.as_ref();
                    if current_may_name_manifest(env, &self.dbname, self.manifest_num) {
                        self.manifest = Manifest::Poisoned(e.clone());
                    } else {
                        let _ = env.delete(Path::new(&descname));
                    }
                }
                Err(e)
            }
        }
    }

    fn finalize(&self, v: &mut Version) {
        let mut best: Option<(Level, f64)> = None;

        // The last level is never compacted further.
        for l in Level::all().filter(|l| l.next().is_some()) {
            let score = if l == Level::ZERO {
                v.files[l].len() as f64 / L0_COMPACTION_TRIGGER as f64
            } else {
                let mut max_bytes = 10.0 * f64::from(1 << 20);
                for _ in 0..l.as_usize() - 1 {
                    max_bytes *= 10.0;
                }
                total_size(v.files[l].iter()) as f64 / max_bytes
            };
            if best.is_none_or(|(_, best_score)| best_score < score) {
                best = Some((l, score));
            }
        }
        v.size_compaction = best;
    }

    /// recover recovers the state of a LevelDB instance from the files on disk. If recover()
    /// returns true, the a manifest needs to be written eventually (using log_and_apply()).
    pub fn recover(&mut self) -> Result<bool> {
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
                if let Some(ln) = ln {
                    self.mark_file_number_used(ln)?;
                }
            } else {
                return err(
                    StatusCode::Corruption,
                    "no meta-lognumber entry in descriptor",
                );
            }
            if let Some(nfn) = next_file_number {
                self.next_file_num = nfn.next()?;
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
            self.prev_log_num = prev_log_number.flatten();
            if let Some(pln) = self.prev_log_num {
                self.mark_file_number_used(pln)?;
            }
        }

        let mut v = Version::new(self.cache.clone(), &self.opt);
        builder.save_to(&self.cmp, &self.current.read(), &mut v)?;
        self.finalize(&mut v);
        self.add_version(v);
        // next_file_num is at least 2: one past a recorded next file number.
        self.manifest_num = FileNum::new(self.next_file_num.get() - 1).unwrap();
        log!(
            self.opt.log,
            "Recovered manifest with next_file={} manifest_num={} log_num={:?} \
             prev_log_num={:?} last_seq={}",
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
        if let Ok(parsed) = parse_file_name(current_manifest_base) {
            let ParsedName::Descriptor(num) = parsed else {
                return false;
            };
            if let Ok(size) = self.opt.env.size_of(Path::new(current_manifest_path)) {
                if size >= self.opt.max_file_size {
                    return false;
                }

                assert!(matches!(self.manifest, Manifest::Unopened));
                let s = self
                    .opt
                    .env
                    .open_appendable_file(Path::new(current_manifest_path));
                if let Ok(f) = s {
                    log!(self.opt.log, "reusing manifest {:?}", current_manifest_path);
                    self.manifest = Manifest::Open(LogWriter::new_with_off(f, size));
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
        c.inputs.level.len() + 1
    } else {
        2
    };
    let paranoid = opt.paranoid_checks;
    let mut iters: Vec<Box<dyn LdbIterator + Send>> = Vec::with_capacity(cap);
    let inputs = [(c.level, &c.inputs.level), (c.output_level, &c.inputs.next)];
    for (level, files) in inputs {
        if files.is_empty() {
            continue;
        }
        if level == Level::ZERO {
            // Add individual iterators for L0 tables.
            for f in files {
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
            let iter = new_version_iter(files.clone(), cache.clone(), opt.cmp.clone());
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
    fn apply(
        &mut self,
        edit: &VersionEdit,
        compaction_ptrs: &mut PerLevel<Option<InternalKeyBuf>>,
    ) {
        for c in edit.compaction_ptrs.iter() {
            compaction_ptrs[c.level] = Some(c.key.clone());
        }
        for &(level, num) in edit.deleted.iter() {
            self.deleted[level].push(num);
        }
        for (level, f) in edit.new_files.iter() {
            // Remove this file from the list of deleted files.
            self.deleted[*level] = self.deleted[*level]
                .iter()
                .filter_map(|d| if *d != f.num { Some(*d) } else { None })
                .collect();
            self.added[*level].push(Arc::new(FileMetaData::from(f.clone())));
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
                if cmp.compare(&files[files.len() - 1].largest, &f.smallest) != Ordering::Less {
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
                .all(|w| { cmp.compare(&w[0].smallest, &w[1].smallest) != Ordering::Greater }));
            v.files[level].reserve(basefiles.len() + self.added[level].len());

            let iadded = self.added[level].iter().cloned();
            let ibasefiles = basefiles.iter().cloned();
            let merged = merge_iters(iadded, ibasefiles, |a, b| {
                cmp.compare(&a.smallest, &b.smallest)
            });
            for m in merged {
                self.maybe_add_file(cmp, v, level, m)?;
            }

            // Make sure that there is no overlap in higher levels.
            if level == Level::ZERO {
                continue;
            }
            for i in 1..v.files[level].len() {
                let (prev, this) = (&v.files[level][i - 1], &v.files[level][i]);
                if cmp.compare(&prev.largest, &this.smallest) >= Ordering::Equal {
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

/// The number of a new database's first MANIFEST.
pub const FIRST_MANIFEST: FileNum = FileNum::new(1).unwrap();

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
fn sort_files_by_smallest(cmp: &InternalKeyCmp, files: &mut [FileMetaHandle]) {
    files.sort_by(|a, b| cmp.compare(&a.smallest, &b.smallest))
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
fn get_range<'a, I: Iterator<Item = &'a FileMetaHandle>>(
    c: &InternalKeyCmp,
    files: I,
) -> (InternalKeyBuf, InternalKeyBuf) {
    let mut smallest = None;
    let mut largest = None;
    for f in files {
        if smallest.is_none() {
            smallest = Some(f.smallest.clone());
        }
        if largest.is_none() {
            largest = Some(f.largest.clone());
        }
        if c.compare(&f.smallest, smallest.as_ref().unwrap()) == Ordering::Less {
            smallest = Some(f.smallest.clone());
        }
        if c.compare(&f.largest, largest.as_ref().unwrap()) == Ordering::Greater {
            largest = Some(f.largest.clone());
        }
    }
    (smallest.unwrap(), largest.unwrap())
}

/// find_largest_key returns the largest internal key (in `icmp` order) among `files`, or None if
/// `files` is empty.
fn find_largest_key(icmp: &InternalKeyCmp, files: &[FileMetaHandle]) -> Option<InternalKeyBuf> {
    let mut largest: Option<InternalKeyBuf> = None;
    for f in files {
        match largest {
            None => largest = Some(f.largest.clone()),
            Some(ref l) if icmp.compare(&f.largest, l) == Ordering::Greater => {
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
    largest_key: &InternalKey,
) -> Option<FileMetaHandle> {
    let largest_user_key = largest_key.user_key();
    let mut smallest_boundary_file: Option<FileMetaHandle> = None;
    for f in level_files {
        let smallest = &f.smallest;
        if icmp.compare(smallest, largest_key) == Ordering::Greater
            && icmp.user_compare(smallest.user_key(), largest_user_key) == Ordering::Equal
        {
            let is_smaller = match smallest_boundary_file {
                None => true,
                Some(ref cur) => icmp.compare(smallest, &cur.smallest) == Ordering::Less,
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
    use crate::env::{FileLock, RandomAccess};
    use crate::infolog::Logger;
    use crate::options;
    use crate::util::cache::Cache;
    use crate::util::cmp::DefaultCmp;
    use crate::util::key_types::LookupKey;
    use crate::util::test_util::LdbIteratorIter;
    use crate::util::types::{NewFile, SequenceNumber};

    use std::io::Read;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

    fn example_files() -> Vec<FileMetaHandle> {
        let f1 = FileMetaData {
            num: FileNum::of(1),
            size: 10,
            smallest: InternalKeyBuf::from_vec(b"f".to_vec()),
            largest: InternalKeyBuf::from_vec(b"g".to_vec()),
            allowed_seeks: AtomicUsize::new(0),
        };
        let f2 = FileMetaData {
            num: FileNum::of(2),
            size: 20,
            smallest: InternalKeyBuf::from_vec(b"e".to_vec()),
            largest: InternalKeyBuf::from_vec(b"f".to_vec()),
            allowed_seeks: AtomicUsize::new(0),
        };
        let f3 = FileMetaData {
            num: FileNum::of(3),
            size: 30,
            smallest: InternalKeyBuf::from_vec(b"a".to_vec()),
            largest: InternalKeyBuf::from_vec(b"b".to_vec()),
            allowed_seeks: AtomicUsize::new(0),
        };
        let f4 = FileMetaData {
            num: FileNum::of(4),
            size: 40,
            smallest: InternalKeyBuf::from_vec(b"q".to_vec()),
            largest: InternalKeyBuf::from_vec(b"z".to_vec()),
            allowed_seeks: AtomicUsize::new(0),
        };
        vec![f1, f2, f3, f4].into_iter().map(Arc::new).collect()
    }

    // Builds a file metadata handle whose smallest/largest are internal keys for the given user
    // keys and sequence numbers.
    fn boundary_file(num: u64, smallest: (&[u8], u64), largest: (&[u8], u64)) -> FileMetaHandle {
        Arc::new(FileMetaData {
            num: FileNum::of(num),
            size: 0,
            smallest: LookupKey::new(smallest.0, SequenceNumber::of(smallest.1))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(largest.0, SequenceNumber::of(largest.1))
                .internal_key()
                .to_owned(),
            allowed_seeks: AtomicUsize::new(0),
        })
    }

    /// sized_file returns a file of `size` bytes spanning the user keys [smallest, largest].
    fn sized_file(num: u64, size: usize, smallest: &[u8], largest: &[u8]) -> FileMetaHandle {
        Arc::new(FileMetaData {
            num: FileNum::of(num),
            size,
            smallest: LookupKey::new(smallest, SequenceNumber::of(100))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(largest, SequenceNumber::of(100))
                .internal_key()
                .to_owned(),
            allowed_seeks: AtomicUsize::new(0),
        })
    }

    /// version_set_with returns a VersionSet whose current version holds the given
    /// `(level, file)` pairs.
    fn version_set_with(opt: &Options, files: Vec<(usize, FileMetaHandle)>) -> VersionSet {
        let cache = Arc::new(TableCache::new(
            "db",
            options::sanitized(&opt),
            Arc::new(Cache::new(128)),
            100,
        ));
        let mut vs = VersionSet::new("db", options::sanitized(&opt), cache.clone());
        let mut v = Version::new(cache, opt);
        for (level, f) in files {
            v.files[Level::of(level)].push(f);
        }
        vs.finalize(&mut v);
        vs.add_version(v);
        vs
    }

    fn file_nums(files: &[FileMetaHandle]) -> Vec<u64> {
        files.iter().map(|f| f.num.get()).collect()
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
        assert_eq!(1, compaction_files[0].num.get());
        assert_eq!(2, compaction_files[1].num.get());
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
        assert_eq!(2, compaction_files[1].num.get());
        assert_eq!(3, compaction_files[2].num.get());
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
        assert_eq!(1, compaction_files[0].num.get());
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
        let cmp = InternalKeyCmp(Arc::new(DefaultCmp));
        let fs = example_files();
        let (smallest, largest) = get_range(&cmp, fs.iter());
        assert_eq!(
            (&b"a"[..], &b"z"[..]),
            (smallest.as_bytes(), largest.as_bytes())
        );
    }

    #[test]
    fn test_version_set_builder() {
        let (v, opt) = make_version();

        let fmd = NewFile {
            num: FileNum::of(21),
            size: 123,
            smallest: LookupKey::new(b"klm", SequenceNumber::of(777))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(b"kop", SequenceNumber::of(700))
                .internal_key()
                .to_owned(),
        };

        let mut ve = VersionEdit::new();
        ve.add_file(Level::of(1), fmd);
        // This deletion should be undone by apply().
        ve.delete_file(Level::of(1), FileNum::of(21));
        ve.delete_file(Level::ZERO, FileNum::of(2));
        ve.set_compact_pointer(
            Level::of(2),
            LookupKey::new(b"xxx", SequenceNumber::of(123)).internal_key(),
        );

        let mut b = Builder::new();
        let mut ptrs: PerLevel<Option<InternalKeyBuf>> = Default::default();
        b.apply(&ve, &mut ptrs);

        assert_eq!(
            &[120_u8, 120, 120, 1, 123, 0, 0, 0, 0, 0, 0],
            ptrs[Level::of(2)].as_deref().unwrap().as_bytes()
        );
        assert_eq!(2, b.deleted[Level::ZERO][0].get());
        assert_eq!(1, b.added[Level::of(1)].len());

        let mut v2 = Version::new(
            Arc::new(TableCache::new(
                "db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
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
        assert_eq!(21, v2.files[Level::of(1)][3].num.get());
    }

    /// write_snapshot appends a snapshot of `vs` to its open MANIFEST.
    fn write_snapshot(vs: &mut VersionSet) -> Result<usize> {
        let Manifest::Open(mut log) = std::mem::replace(&mut vs.manifest, Manifest::Unopened)
        else {
            panic!("no MANIFEST is open");
        };
        let written = vs.write_snapshot(&mut log);
        vs.manifest = Manifest::Open(log);
        written
    }

    #[test]
    fn test_version_set_log_and_apply() {
        let (_, mut opt) = make_version();
        // This test exercises write_snapshot() directly after recover(), which requires the
        // manifest to be reused (so that recover opens it). Opt in explicitly.
        opt.reuse_manifest = true;
        let mut vs = VersionSet::new(
            "db",
            options::sanitized(&opt),
            Arc::new(TableCache::new(
                "db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            )),
        );

        assert_eq!(2, vs.new_file_number().unwrap().get());
        // Simulate NewDB
        {
            let mut ve = VersionEdit::new();
            ve.set_comparator_name("leveldb.BytewiseComparator");
            ve.set_log_num(FileNum::new(10));
            ve.set_next_file(FileNum::of(20));
            ve.set_last_seq(SequenceNumber::of(30));

            // Write first manifest to be recovered from.
            let manifest = manifest_file_name("db", FileNum::of(19));
            let mffile = opt.env.open_writable_file(Path::new(&manifest)).unwrap();
            let mut lw = LogWriter::new(mffile);
            lw.add_record(&ve.encode()).unwrap();
            lw.flush().unwrap();
            set_current_file(opt.env.as_ref(), "db", FileNum::of(19)).unwrap();
        }

        // Recover from new state.
        {
            vs.recover().unwrap();
            assert_eq!(FileNum::new(10), vs.log_num);
            assert_eq!(21, vs.next_file_num.get());
            assert_eq!(30, vs.last_sequence().get());
            assert_eq!(0, vs.current.read().files[Level::ZERO].len());
            assert_eq!(0, vs.current.read().files[Level::of(1)].len());
            assert_eq!(35, write_snapshot(&mut vs).unwrap());
        }

        // Simulate compaction by adding a file.
        {
            let mut ve = VersionEdit::new();
            ve.set_log_num(FileNum::new(11));
            let fmd = NewFile {
                num: FileNum::of(21),
                size: 123,
                smallest: LookupKey::new(b"abc", SequenceNumber::of(777))
                    .internal_key()
                    .to_owned(),
                largest: LookupKey::new(b"def", SequenceNumber::of(700))
                    .internal_key()
                    .to_owned(),
            };
            ve.add_file(Level::of(1), fmd);
            vs.log_and_apply(ve).unwrap();

            assert!(opt.env.exists(&Path::new("db").join("CURRENT")).unwrap());
            assert!(opt
                .env
                .exists(&Path::new("db").join("MANIFEST-000019"))
                .unwrap());
            // next_file_num and last_seq are untouched by log_and_apply
            assert_eq!(21, vs.new_file_number().unwrap().get());
            assert_eq!(22, vs.next_file_num.get());
            assert_eq!(30, vs.last_sequence().get());
            // the following fields are touched by log_and_apply.
            assert_eq!(FileNum::new(11), vs.log_num);

            // The previous "compaction" should have added one file to the first level in the
            // current version.
            assert_eq!(0, vs.current.read().files[Level::ZERO].len());
            assert_eq!(1, vs.current.read().files[Level::of(1)].len());
            assert_eq!(63, write_snapshot(&mut vs).unwrap());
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
        let cache = TableCache::new(
            "db",
            options::sanitized(&opt),
            Arc::new(Cache::new(128)),
            100,
        );
        VersionSet::new("db", options::sanitized(&opt), Arc::new(cache))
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
        ve.set_log_num(FileNum::new(10));
        ve.set_next_file(FileNum::of(20));
        ve.set_last_seq(SequenceNumber::of(30));
        let manifest = manifest_file_name("db", FileNum::of(19));
        let mut lw = LogWriter::new(opt.env.open_writable_file(&manifest).unwrap());
        lw.add_record(&ve.encode()).unwrap();
        lw.flush().unwrap();
        set_current_file(opt.env.as_ref(), "db", FileNum::of(19)).unwrap();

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
        set_current_file(opt.env.as_ref(), "db", FileNum::of(19)).unwrap();
        let cache = TableCache::new(
            "db",
            options::sanitized(&opt),
            Arc::new(Cache::new(128)),
            100,
        );
        let mut vs = VersionSet::new("db", options::sanitized(&opt), Arc::new(cache));

        let e = vs.recover().expect_err("recover must fail");
        assert_eq!(StatusCode::Corruption, e.code);
    }

    // A MANIFEST whose file numbers cannot be advanced past is corrupt, not a reason to panic.
    #[test]
    fn test_version_set_recover_rejects_file_numbers_that_cannot_be_advanced() {
        for (log_num, next_file) in [(10, u64::MAX), (u64::MAX, 20)] {
            let opt = options::for_test();
            let mut ve = VersionEdit::new();
            ve.set_comparator_name(opt.cmp.id());
            ve.set_log_num(FileNum::new(log_num));
            ve.set_next_file(FileNum::of(next_file));
            ve.set_last_seq(SequenceNumber::of(30));
            let manifest = manifest_file_name("db", FileNum::of(19));
            let mut lw = LogWriter::new(opt.env.open_writable_file(&manifest).unwrap());
            lw.add_record(&ve.encode()).unwrap();
            lw.flush().unwrap();
            set_current_file(opt.env.as_ref(), "db", FileNum::of(19)).unwrap();

            let e = new_version_set(&opt)
                .recover()
                .expect_err("recover must fail");
            assert_eq!(StatusCode::Corruption, e.code, "{e}");
        }
    }

    #[test]
    fn test_version_set_utils() {
        let (v, opt) = make_version();
        let mut vs = VersionSet::new(
            "db",
            options::sanitized(&opt),
            Arc::new(TableCache::new(
                "db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            )),
        );
        vs.add_version(v);
        // live_files()
        assert_eq!(9, vs.live_files().len());
        assert!(vs.live_files().contains(&FileNum::of(3)));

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
        assert_eq!(2, vs.new_file_number().unwrap().get());
        assert_eq!(3, vs.new_file_number().unwrap().get());
    }

    #[test]
    fn test_version_set_pick_compaction() {
        let (mut v, opt) = make_version();
        let mut vs = VersionSet::new(
            "db",
            options::sanitized(&opt),
            Arc::new(TableCache::new(
                "db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            )),
        );

        v.size_compaction = Some((Level::ZERO, 2.0));
        vs.add_version(v);

        // Size compaction
        {
            let c = vs.pick_compaction().unwrap();
            assert_eq!(2, c.inputs.level.len());
            assert_eq!(1, c.inputs.next.len());
            assert_eq!(0, c.level.as_usize());
        }
        // Seek compaction
        {
            let current = vs.current();
            current.write().size_compaction = None;

            let fmd = current.read().files[Level::of(1)][0].clone();
            current.write().file_to_compact = Some((fmd, Level::of(1)));

            let c = vs.pick_compaction().unwrap();
            assert_eq!(3, c.inputs.level.len()); // inputs on l+0 are expanded.
            assert_eq!(1, c.inputs.next.len());
            assert_eq!(1, c.level.as_usize());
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
        current.write().size_compaction = Some((Level::of(level), 2.0));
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
        assert_eq!(vec![1, 2, 3], file_nums(&c.inputs.level));
        assert_eq!(vec![4], file_nums(&c.inputs.next));
        // The compaction pointer advances to the largest key of the expanded inputs.
        assert_eq!(
            LookupKey::new(b"i", SequenceNumber::of(100)).internal_key(),
            vs.compaction_ptrs[Level::of(1)].as_deref().unwrap()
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
        assert_eq!(vec![1], file_nums(&c.inputs.level));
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
        vs.compaction_ptrs[Level::of(1)] = Some(
            LookupKey::new(b"d", SequenceNumber::of(100))
                .internal_key()
                .to_owned(),
        );

        let c = vs.pick_compaction().unwrap();
        assert_eq!(vec![2], file_nums(&c.inputs.level));
        // The pointer is now past every file, so picking starts over at the first one.
        let c = vs.pick_compaction().unwrap();
        assert_eq!(vec![1], file_nums(&c.inputs.level));
    }

    #[test]
    fn test_compaction_should_stop_before_grandparent_overlap() {
        let mut opt = options::for_test();
        opt.max_file_size = 100;
        let grandparents = vec![
            sized_file(1, 600, b"a", b"b"),
            sized_file(2, 600, b"c", b"d"),
            sized_file(3, 600, b"e", b"f"),
            sized_file(4, 600, b"g", b"h"),
        ];
        let c = Compaction::new(
            &opt,
            new_version_set(&opt).current(),
            Level::ZERO,
            Inputs::default(),
            grandparents,
            false,
        );
        let mut cursor = OutputCursor::default();
        let key = |k: &[u8]| {
            LookupKey::new(k, SequenceNumber::of(100))
                .internal_key()
                .to_owned()
        };

        // The first key passes grandparent 1, which is not counted.
        assert!(!cursor.should_stop_before(&c, &key(b"c")));
        // Passing grandparent 2 makes 600 bytes.
        assert!(!cursor.should_stop_before(&c, &key(b"e")));
        // Passing grandparent 3 makes 1200 bytes, over 10 * max_file_size; the count restarts
        // for the next output file.
        assert!(cursor.should_stop_before(&c, &key(b"g")));
        assert!(!cursor.should_stop_before(&c, &key(b"g")));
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
            options::sanitized(&opt),
            Arc::new(TableCache::new(
                "db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            )),
        );
        time_test!();
        vs.add_version(v);

        {
            // approximate_offset()
            let v = vs.current();
            assert_eq!(
                0,
                v.read().tables().approximate_offset(
                    LookupKey::new(b"aaa", SequenceNumber::of(9000)).internal_key()
                )
            );
            assert_eq!(
                232,
                v.read().tables().approximate_offset(
                    LookupKey::new(b"bab", SequenceNumber::of(9000)).internal_key()
                )
            );
            // 917, not 1134: approximate_offset compares internal keys with the internal-key
            // comparator. The lookup "fab"@9000 sorts BEFORE the stored "fab"@<lower-seq> entry,
            // so the file whose largest key is "fab" contributes only the in-table offset of that
            // key's block, not its full file size.
            assert_eq!(
                917,
                v.read().tables().approximate_offset(
                    LookupKey::new(b"fab", SequenceNumber::of(9000)).internal_key()
                )
            );
        }
        // The following tests reuse the same version set and verify that various compactions work
        // like they should.
        {
            time_test!("compaction tests");
            // compact level 0 with a partial range.
            let from = LookupKey::new(b"000", SequenceNumber::of(1000));
            let to = LookupKey::new(b"ab", SequenceNumber::of(1010));
            let c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert_eq!(2, c.inputs.level.len());
            assert_eq!(1, c.inputs.next.len());
            assert_eq!(1, c.grandparents.len());

            // compact level 0, but entire range of keys in version.
            let from = LookupKey::new(b"000", SequenceNumber::of(1000));
            let to = LookupKey::new(b"zzz", SequenceNumber::of(1010));
            let c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert_eq!(2, c.inputs.level.len());
            assert_eq!(1, c.inputs.next.len());
            assert_eq!(1, c.grandparents.len());
            iterator_properties(
                make_input_iterator(&c, &vs.cache, &vs.opt).unwrap(),
                12,
                Arc::new(vs.cmp.clone()),
            );

            // Expand input range on higher level.
            let from = LookupKey::new(b"dab", SequenceNumber::of(1000));
            let to = LookupKey::new(b"eab", SequenceNumber::of(1010));
            let c = vs
                .compact_range(
                    Level::of(1),
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            assert_eq!(3, c.inputs.level.len());
            assert_eq!(1, c.inputs.next.len());
            assert_eq!(0, c.grandparents.len());
            iterator_properties(
                make_input_iterator(&c, &vs.cache, &vs.opt).unwrap(),
                12,
                Arc::new(vs.cmp.clone()),
            );

            // is_trivial_move
            let from = LookupKey::new(b"fab", SequenceNumber::of(1000));
            let to = LookupKey::new(b"fba", SequenceNumber::of(1010));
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
            let from = LookupKey::new(b"000", SequenceNumber::of(1000));
            let to = LookupKey::new(b"zzz", SequenceNumber::of(1010));
            let mid = LookupKey::new(b"abc", SequenceNumber::of(1010));
            let c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            let mut cursor = OutputCursor::default();
            assert!(!cursor.should_stop_before(&c, from.internal_key()));
            assert!(!cursor.should_stop_before(&c, mid.internal_key()));
            assert!(!cursor.should_stop_before(&c, to.internal_key()));

            // is_base_level_for
            let from = LookupKey::new(b"000", SequenceNumber::of(1000));
            let to = LookupKey::new(b"zzz", SequenceNumber::of(1010));
            let c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            let mut cursor = OutputCursor::default();
            assert!(cursor.is_base_level_for(&c, b"aaa".as_ref()));
            assert!(!cursor.is_base_level_for(&c, b"hac".as_ref()));

            // input/add_input_deletions
            let from = LookupKey::new(b"000", SequenceNumber::of(1000));
            let to = LookupKey::new(b"zzz", SequenceNumber::of(1010));
            let mut c = vs
                .compact_range(
                    Level::ZERO,
                    Some(from.internal_key()),
                    Some(to.internal_key()),
                )
                .unwrap();
            for inp in &[(0, 0, 1), (0, 1, 2), (1, 0, 3)] {
                let side = [&c.inputs.level, &c.inputs.next][inp.0];
                let f = &side[inp.1];
                assert_eq!(inp.2, f.num.get());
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

        let from = LookupKey::new(b"a", SequenceNumber::MAX);
        let to = LookupKey::new(b"z", SequenceNumber::of(0));
        let c = vs
            .compact_range(
                Level::of(1),
                Some(from.internal_key()),
                Some(to.internal_key()),
            )
            .unwrap();
        // The first file alone already reaches max_file_size.
        assert_eq!(vec![10], file_nums(&c.inputs.level));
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
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            ));
            let vs = VersionSet::new("db", options::sanitized(&opt), cache);

            // L0 compaction referencing a table number that has no backing file.
            let missing = FileMetaData {
                num: FileNum::of(424242),
                size: 10,
                smallest: LookupKey::new(b"aaa", SequenceNumber::of(1))
                    .internal_key()
                    .to_owned(),
                largest: LookupKey::new(b"zzz", SequenceNumber::of(1))
                    .internal_key()
                    .to_owned(),
                allowed_seeks: AtomicUsize::new(0),
            };
            let inputs = Inputs {
                level: vec![Arc::new(missing)],
                next: vec![],
            };
            let c = Compaction::new(&opt, vs.current(), Level::ZERO, inputs, vec![], false);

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
        use crate::util::types::{parse_file_name, ParsedName};

        let fname = manifest_file_name("foo", FileNum::of(2));
        assert_eq!(fname.parent().unwrap(), Path::new("foo"));
        let parsed = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(parsed, ParsedName::Descriptor(FileNum::of(2)));

        let fname = temp_file_name("tmp", FileNum::of(999));
        assert_eq!(fname.parent().unwrap(), Path::new("tmp"));
        let parsed = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(parsed, ParsedName::Temp(FileNum::of(999)));

        let fname = current_file_name("foo");
        assert_eq!(fname.parent().unwrap(), Path::new("foo"));
        let parsed = parse_file_name(fname.file_name().unwrap()).unwrap();
        assert_eq!(parsed, ParsedName::Current);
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
            ve.add_file(Level::of(1), sized_file(5, 100, b"a", b"b").to_new_file());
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
            options::sanitized(&opt),
            Arc::new(TableCache::new(
                "corrupt-manifest-db",
                options::sanitized(&opt),
                Arc::new(Cache::new(128)),
                100,
            )),
        );

        // Two files at level 1 whose ranges overlap -- not producible by a correct compaction,
        // but perfectly representable (and hence possible after corruption) in a VersionEdit.
        let f_a = NewFile {
            num: FileNum::of(100),
            size: 10,
            smallest: LookupKey::new(b"a", SequenceNumber::of(5))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(b"m", SequenceNumber::of(5))
                .internal_key()
                .to_owned(),
        };
        let f_b = NewFile {
            num: FileNum::of(101),
            size: 10,
            smallest: LookupKey::new(b"c", SequenceNumber::of(5))
                .internal_key()
                .to_owned(),
            largest: LookupKey::new(b"z", SequenceNumber::of(5))
                .internal_key()
                .to_owned(),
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
