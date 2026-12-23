pub(crate) mod builder;
pub(crate) mod compaction;
pub(crate) mod edit;
pub(crate) mod files;
pub(crate) mod get;
#[cfg(test)]
mod golden;
pub(crate) mod level;
pub(crate) mod level_cursor;
pub(crate) mod level_options;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) mod version;

use crate::util::cmp::InternalKeyComparator;
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::key_types::InternalKeyBuf;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::builder::{Builder, FIRST_MANIFEST, most_loaded};
use crate::versions::compaction::{
    Compaction, Stretch, compact_range_in, pick_compaction_in, pick_size_compaction_in,
};
use crate::versions::edit::VersionEdit;
use crate::versions::files::FileMetaHandle;
use crate::versions::level::{Level, PerLevel};
use crate::versions::level_options::LevelOptions;
use crate::versions::version::Version;

use rustc_hash::{FxHashMap, FxHashSet};
use std::sync::{Arc, Weak};

/// The versions of a database: the current one, the older ones iterators still hold, and the
/// sequence number, file number and log bookkeeping the MANIFEST records. An edit is staged into a
/// MANIFEST record and installed once the host has written that record.
pub struct Versions {
    opt: LevelOptions,
    cmp: InternalKeyComparator,
    current: Arc<Version>,
    compaction_ptrs: PerLevel<Option<InternalKeyBuf>>,
    next_file: FileNum,
    l0_ordered_from: FileNum,
    manifest_number: FileNum,
    last_seq: SequenceNumber,
    log_number: Option<FileNum>,
    prev_log_number: Option<FileNum>,
    live: Vec<Weak<Version>>,
    released: bool,
    seek_candidate: Option<(FileMetaHandle, Level)>,
    seeks_charged: FxHashMap<FileNum, (FileMetaHandle, usize)>,
}

/// An edit applied to the current version but not yet installed, with the MANIFEST record that
/// describes it.
pub struct Staged {
    version: Version,
    record: Vec<u8>,
    log_number: Option<FileNum>,
    prev_log_number: Option<FileNum>,
}

impl Staged {
    pub fn record(&self) -> &[u8] {
        &self.record
    }
}

const SECOND_FILE: FileNum = FileNum::new(2).unwrap();

impl Versions {
    pub fn new(opt: LevelOptions) -> Versions {
        let current = Arc::new(Version::new(&opt));
        Versions {
            cmp: InternalKeyComparator(opt.cmp.clone()),
            opt,
            live: vec![Arc::downgrade(&current)],
            released: false,
            seek_candidate: None,
            seeks_charged: FxHashMap::default(),
            current,
            compaction_ptrs: PerLevel::default(),
            next_file: SECOND_FILE,
            l0_ordered_from: SECOND_FILE,
            manifest_number: FIRST_MANIFEST,
            last_seq: SequenceNumber::ZERO,
            log_number: None,
            prev_log_number: None,
        }
    }

    pub fn current(&self) -> &Arc<Version> {
        &self.current
    }

    pub fn last_sequence(&self) -> SequenceNumber {
        self.last_seq
    }

    pub fn advance_last_sequence(&mut self, n: u64) -> Result<()> {
        let Some(last_seq) = self.last_seq.checked_add(n) else {
            return err(ErrorKind::Internal, "the sequence numbers ran out");
        };
        self.last_seq = last_seq;
        Ok(())
    }

    pub fn raise_last_sequence_to(&mut self, seq: SequenceNumber) {
        self.last_seq = self.last_seq.max(seq);
    }

    pub fn log_number(&self) -> Option<FileNum> {
        self.log_number
    }

    pub fn prev_log_number(&self) -> Option<FileNum> {
        self.prev_log_number
    }

    pub fn manifest_number(&self) -> FileNum {
        self.manifest_number
    }

    #[cfg(test)]
    pub fn next_file_number(&self) -> FileNum {
        self.next_file
    }

    pub fn new_file_number(&mut self) -> Result<FileNum> {
        let num = self.next_file;
        self.next_file = num.next()?;
        Ok(num)
    }

    pub fn mark_file_number_used(&mut self, num: FileNum) -> Result<()> {
        if self.next_file <= num {
            self.next_file = num.next()?;
        }
        Ok(())
    }

    pub fn set_manifest_number(&mut self, number: FileNum) {
        self.manifest_number = number;
    }

    pub fn reserve_manifest_number(&mut self) -> Result<FileNum> {
        let num = self.new_file_number()?;
        self.manifest_number = num;
        Ok(num)
    }

    /// Stops trusting the numbers of the tables that exist now to tell which one is newer. After a
    /// repair they need not agree, since tables of every level end up at level 0.
    pub fn distrust_existing_file_order(&mut self) {
        self.l0_ordered_from = self.next_file;
    }

    /// The first file number from which a level 0 table is newer than every lower numbered one.
    pub fn l0_ordered_from(&self) -> FileNum {
        self.l0_ordered_from
    }

    pub fn needs_compaction(&self) -> bool {
        let v = &self.current;
        v.size_compaction.is_some_and(|(_, score)| score >= 1.0) || self.seek_candidate.is_some()
    }

    pub fn pick_compaction(&mut self) -> Option<Compaction> {
        pick_compaction_in(
            &self.opt,
            &self.cmp,
            &self.current,
            &mut self.compaction_ptrs,
            self.seek_candidate.as_ref(),
        )
    }

    /// The most needed size compaction out of the levels down to `deepest`. One out of `deepest`
    /// itself rewrites its input even where the file could move down as it is.
    pub fn pick_compaction_down_to(&mut self, deepest: Level) -> Option<Compaction> {
        let (level, _) =
            most_loaded(&self.current, &self.opt, deepest).filter(|&(_, score)| score >= 1.0)?;
        pick_size_compaction_in(
            &self.opt,
            &self.cmp,
            &self.current,
            &mut self.compaction_ptrs,
            level,
            level == deepest,
        )
    }

    pub fn charge_seek(&mut self, file: &FileMetaHandle, level: Level) -> bool {
        if !self.current.files[level]
            .iter()
            .any(|f| Arc::ptr_eq(f, file))
        {
            return false;
        }
        let (_, charged) = self
            .seeks_charged
            .entry(file.num)
            .or_insert_with(|| (file.clone(), 0));
        *charged = charged.saturating_add(1);
        if *charged >= file.allowed_seeks && self.seek_candidate.is_none() {
            self.seek_candidate = Some((file.clone(), level));
            return true;
        }
        false
    }

    pub fn compact_range(&mut self, level: Level, stretch: Stretch<'_>) -> Option<Compaction> {
        compact_range_in(
            &self.opt,
            &self.cmp,
            &self.current,
            &mut self.compaction_ptrs,
            level,
            stretch,
        )
    }

    /// Whether a version was dropped since the last call to [`live_files`](Versions::live_files).
    pub fn has_released(&self) -> bool {
        self.released || self.live.iter().any(is_released)
    }

    pub fn live_files(&mut self) -> FxHashSet<FileNum> {
        self.released = false;
        let mut files = FxHashSet::default();
        self.live.retain(|weak| match weak.upgrade() {
            Some(version) => {
                for level in version.files.iter() {
                    files.extend(level.iter().map(|f| f.num));
                }
                true
            }
            None => false,
        });
        files
    }

    pub fn snapshot_record(&self) -> Vec<u8> {
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(self.opt.cmp.name());
        for (level, ptr) in self.compaction_ptrs.iter_levels() {
            if let Some(ptr) = ptr {
                edit.set_compact_pointer(level, ptr.as_key());
            }
        }
        for (level, files) in self.current.files.iter_levels() {
            for f in files {
                edit.add_file(level, f.to_new_file());
            }
        }
        edit.encode()
    }

    pub fn stage(&mut self, mut edit: VersionEdit) -> Result<Staged> {
        match edit.log_number {
            None => edit.set_log_num(self.log_number),
            Some(log_number) => {
                if log_number < self.log_number || log_number >= Some(self.next_file) {
                    return Err(Error::new(
                        ErrorKind::Internal,
                        "a version edit names a log outside the live range",
                    ));
                }
            }
        }
        if edit.prev_log_number.is_none() {
            edit.set_prev_log_num(self.prev_log_number);
        }
        edit.set_next_file(self.next_file);
        edit.set_last_seq(self.last_seq);

        let record = edit.encode();
        let (log_number, prev_log_number) =
            (edit.log_number.flatten(), edit.prev_log_number.flatten());
        let mut builder = Builder::new();
        builder.apply(edit, &mut self.compaction_ptrs);
        let version = builder
            .build(&self.opt, &self.cmp, &self.current)
            .map_err(|e| Error::new(ErrorKind::Internal, e.message()).annotate("a version edit"))?;
        Ok(Staged {
            version,
            record,
            log_number,
            prev_log_number,
        })
    }

    pub fn install(&mut self, staged: Staged) {
        let version = Arc::new(staged.version);
        let still_live = |file: &FileMetaHandle, level: Level| {
            version.files[level].iter().any(|f| Arc::ptr_eq(f, file))
        };
        if let Some((file, level)) = &self.seek_candidate
            && !still_live(file, *level)
        {
            self.seek_candidate = None;
        }
        if !self.seeks_charged.is_empty() {
            let live: FxHashSet<_> = version.files.iter().flatten().map(Arc::as_ptr).collect();
            self.seeks_charged
                .retain(|_, (file, _)| live.contains(&Arc::as_ptr(file)));
        }
        let known = self.live.len();
        self.live.retain(|version| !is_released(version));
        self.released |= self.live.len() < known;
        self.live.push(Arc::downgrade(&version));
        self.current = version;
        self.log_number = staged.log_number;
        self.prev_log_number = staged.prev_log_number;
    }
}

fn is_released(version: &Weak<Version>) -> bool {
    version.strong_count() == 0
}

enum Recorded {
    Missing,
    Value(Option<FileNum>),
}

/// Rebuilds [`Versions`] by replaying the records of a MANIFEST.
pub struct Recovery {
    opt: LevelOptions,
    builder: Builder,
    compaction_ptrs: PerLevel<Option<InternalKeyBuf>>,
    log_number: Recorded,
    prev_log_number: Recorded,
    next_file: Option<FileNum>,
    last_seq: Option<SequenceNumber>,
}

impl Recovery {
    pub fn new(opt: LevelOptions) -> Recovery {
        Recovery {
            opt,
            builder: Builder::new(),
            compaction_ptrs: PerLevel::default(),
            log_number: Recorded::Missing,
            prev_log_number: Recorded::Missing,
            next_file: None,
            last_seq: None,
        }
    }

    pub fn feed(&mut self, record: &[u8]) -> Result<()> {
        let edit = VersionEdit::decode_from(record)?;
        if let Some(name) = edit.comparator_name()
            && name != self.opt.cmp.name()
        {
            return err(
                ErrorKind::ComparatorMismatch,
                format!(
                    "the database uses comparator '{}' but was opened with '{}'",
                    name,
                    self.opt.cmp.name()
                ),
            );
        }
        if let Some(n) = edit.log_number {
            self.log_number = Recorded::Value(n);
        }
        if let Some(n) = edit.next_file_number {
            self.next_file = Some(n);
        }
        if let Some(n) = edit.last_seq {
            self.last_seq = Some(n);
        }
        if let Some(n) = edit.prev_log_number {
            self.prev_log_number = Recorded::Value(n);
        }
        self.builder.apply(edit, &mut self.compaction_ptrs);
        Ok(())
    }

    pub fn finish(self) -> Result<Versions> {
        let Recorded::Value(log_number) = self.log_number else {
            return err(
                ErrorKind::Corruption,
                "no meta-lognumber entry in descriptor",
            );
        };
        let Some(next_file) = self.next_file else {
            return err(
                ErrorKind::Corruption,
                "no meta-next-file entry in descriptor",
            );
        };
        let Some(last_seq) = self.last_seq else {
            return err(
                ErrorKind::Corruption,
                "no last-sequence entry in descriptor",
            );
        };
        let mut versions = Versions::new(self.opt.clone());
        versions.compaction_ptrs = self.compaction_ptrs;
        versions.log_number = log_number;
        versions.next_file = next_file.next()?;
        if let Some(n) = log_number {
            versions.mark_file_number_used(n)?;
        }
        versions.last_seq = last_seq;
        versions.prev_log_number = match self.prev_log_number {
            Recorded::Value(n) => n,
            Recorded::Missing => None,
        };
        if let Some(n) = versions.prev_log_number {
            versions.mark_file_number_used(n)?;
        }

        let version = self
            .builder
            .build(&self.opt, &versions.cmp, &versions.current)
            .map_err(|e| e.annotate("corrupt MANIFEST"))?;
        versions.current = Arc::new(version);
        versions.live = vec![Arc::downgrade(&versions.current)];
        let Some(manifest_number) = FileNum::new(versions.next_file.get() - 1) else {
            return err(ErrorKind::Internal, "the next file number is below 2");
        };
        versions.manifest_number = manifest_number;
        Ok(versions)
    }
}

#[cfg(test)]
mod tests;
