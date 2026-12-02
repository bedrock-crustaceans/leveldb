pub(crate) mod builder;
pub(crate) mod compaction;
pub(crate) mod edit;
pub(crate) mod filename;
pub(crate) mod files;
pub(crate) mod get;
pub(crate) mod level;
pub(crate) mod level_iter;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) mod version;

use crate::options::Options;
use crate::util::cmp::InternalKeyCmp;
use crate::util::error::{ErrorKind, Result, err};
use crate::util::key_types::InternalKeyBuf;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::builder::{Builder, FIRST_MANIFEST, finalize};
use crate::versions::compaction::{Compaction, compact_range_in, pick_compaction_in};
use crate::versions::edit::VersionEdit;
use crate::versions::files::FileMetaHandle;
use crate::versions::level::{Level, PerLevel};
use crate::versions::version::Version;

use rustc_hash::{FxHashMap, FxHashSet};
use std::sync::{Arc, Weak};

pub struct Versions {
    opt: Options,
    cmp: InternalKeyCmp,
    current: Arc<Version>,
    compaction_ptrs: PerLevel<Option<InternalKeyBuf>>,
    next_file: FileNum,
    manifest_number: FileNum,
    last_seq: SequenceNumber,
    log_number: Option<FileNum>,
    prev_log_number: Option<FileNum>,
    live: Vec<Weak<Version>>,
    seek_candidate: Option<(FileMetaHandle, Level)>,
    seeks_charged: FxHashMap<FileNum, (FileMetaHandle, usize)>,
}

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

impl Versions {
    pub fn new(opt: &Options) -> Versions {
        let current = Arc::new(Version::new(opt));
        Versions {
            opt: opt.clone(),
            cmp: InternalKeyCmp(opt.cmp.clone()),
            live: vec![Arc::downgrade(&current)],
            seek_candidate: None,
            seeks_charged: FxHashMap::default(),
            current,
            compaction_ptrs: PerLevel::default(),
            next_file: FIRST_MANIFEST
                .next()
                .expect("the first file number has a successor"),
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

    pub fn advance_last_sequence(&mut self, n: u64) {
        self.last_seq = self
            .last_seq
            .checked_add(n)
            .expect("the write path checked that the sequence numbers fit");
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

    pub fn compact_range(
        &mut self,
        level: crate::versions::level::Level,
        from: Option<crate::util::key_types::InternalKey<'_>>,
        to: Option<crate::util::key_types::InternalKey<'_>>,
    ) -> Option<Compaction> {
        compact_range_in(
            &self.opt,
            &self.cmp,
            &self.current,
            &mut self.compaction_ptrs,
            level,
            from,
            to,
        )
    }

    pub fn live_files(&mut self) -> FxHashSet<FileNum> {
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
        edit.set_comparator_name(self.opt.cmp.id());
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
                assert!(log_number >= self.log_number);
                assert!(log_number < Some(self.next_file));
            }
        }
        if edit.prev_log_number.is_none() {
            edit.set_prev_log_num(self.prev_log_number);
        }
        edit.set_next_file(self.next_file);
        edit.set_last_seq(self.last_seq);

        let mut version = Version::new(&self.opt);
        let mut builder = Builder::new();
        builder.apply(&edit, &mut self.compaction_ptrs);
        builder.save_to(&self.cmp, &self.current, &mut version)?;
        finalize(&mut version, &self.opt);
        Ok(Staged {
            version,
            record: edit.encode(),
            log_number: edit.log_number.flatten(),
            prev_log_number: edit.prev_log_number.flatten(),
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
        self.seeks_charged.retain(|_, (file, _)| {
            version
                .files
                .iter()
                .any(|files| files.iter().any(|f| Arc::ptr_eq(f, file)))
        });
        self.live.push(Arc::downgrade(&version));
        self.current = version;
        self.log_number = staged.log_number;
        self.prev_log_number = staged.prev_log_number;
    }
}

enum Recorded {
    Missing,
    Value(Option<FileNum>),
}

pub struct Recovery {
    opt: Options,
    builder: Builder,
    compaction_ptrs: PerLevel<Option<InternalKeyBuf>>,
    log_number: Recorded,
    prev_log_number: Recorded,
    next_file: Option<FileNum>,
    last_seq: Option<SequenceNumber>,
}

impl Recovery {
    pub fn new(opt: &Options) -> Recovery {
        Recovery {
            opt: opt.clone(),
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
        match edit.comparator_name() {
            Some(name) if name != self.opt.cmp.id() => {
                return err(
                    ErrorKind::InvalidArgument,
                    &format!(
                        "comparator '{}' from MANIFEST does not match existing comparator '{}'",
                        name,
                        self.opt.cmp.id()
                    ),
                );
            }
            _ => {}
        }
        self.builder.apply(&edit, &mut self.compaction_ptrs);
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
        Ok(())
    }

    pub fn finish(mut self) -> Result<Versions> {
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
        let mut versions = Versions::new(&self.opt);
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

        let mut version = Version::new(&self.opt);
        self.builder
            .save_to(&versions.cmp, &versions.current, &mut version)?;
        finalize(&mut version, &self.opt);
        versions.current = Arc::new(version);
        versions.live = vec![Arc::downgrade(&versions.current)];
        versions.manifest_number =
            FileNum::new(versions.next_file.get() - 1).expect("the next file number is at least 2");
        Ok(versions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;

    use crate::versions::files::NewFile;
    use crate::versions::level::Level;
    use crate::versions::test_util::manifest_file as file;

    #[test]
    fn test_versions_stage_install_and_recover_round_trip() {
        let opt = options::for_test();
        let mut versions = Versions::new(&opt);
        let manifest = versions.reserve_manifest_number().unwrap();
        assert_eq!(manifest, FileNum::of(2));

        let mut records = vec![versions.snapshot_record()];

        let mut edit = VersionEdit::new();
        edit.add_file(Level::ZERO, file(7, b"a", b"f"));
        versions.mark_file_number_used(FileNum::of(7)).unwrap();
        versions.advance_last_sequence(9);
        let staged = versions.stage(edit).unwrap();
        records.push(staged.record().to_vec());
        versions.install(staged);

        let mut edit = VersionEdit::new();
        edit.add_file(Level::of(1), file(8, b"g", b"k"));
        edit.delete_file(Level::ZERO, FileNum::of(7));
        versions.mark_file_number_used(FileNum::of(8)).unwrap();
        let staged = versions.stage(edit).unwrap();
        records.push(staged.record().to_vec());
        versions.install(staged);

        assert_eq!(versions.current().files[Level::ZERO].len(), 0);
        assert_eq!(versions.current().files[Level::of(1)].len(), 1);

        let mut recovery = Recovery::new(&opt);
        for record in &records {
            recovery.feed(record).unwrap();
        }
        let recovered = recovery.finish().unwrap();
        assert_eq!(recovered.last_sequence(), versions.last_sequence());
        assert_eq!(
            recovered.next_file_number(),
            versions.next_file_number().next().unwrap()
        );
        assert_eq!(recovered.manifest_number(), versions.next_file_number());
        assert_eq!(recovered.current().files[Level::of(1)].len(), 1);
        assert_eq!(
            recovered.current().files[Level::of(1)][0].num,
            FileNum::of(8)
        );
    }

    #[test]
    fn test_recovery_does_not_reuse_the_log_number_when_next_file_is_stale() {
        let opt = options::for_test();
        let mut recovery = Recovery::new(&opt);
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(opt.cmp.id());
        edit.set_log_num(Some(FileNum::of(10)));
        edit.set_next_file(FileNum::of(5));
        edit.set_last_seq(SequenceNumber::ZERO);
        recovery.feed(&edit.encode()).unwrap();
        let mut recovered = recovery.finish().unwrap();
        assert_eq!(recovered.new_file_number().unwrap(), FileNum::of(11));
    }

    #[test]
    fn test_recovery_rejects_a_file_with_smallest_above_largest() {
        let opt = options::for_test();
        let mut recovery = Recovery::new(&opt);
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(opt.cmp.id());
        edit.set_log_num(None);
        edit.set_next_file(FileNum::of(9));
        edit.set_last_seq(SequenceNumber::ZERO);
        edit.add_file(Level::of(1), file(7, b"z", b"a"));
        recovery.feed(&edit.encode()).unwrap();
        assert_eq!(
            recovery.finish().err().map(|e| e.kind()),
            Some(ErrorKind::Corruption)
        );
    }

    #[test]
    fn test_recovery_drops_only_the_deleted_files() {
        let opt = options::for_test();
        let mut recovery = Recovery::new(&opt);
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(opt.cmp.id());
        edit.set_log_num(None);
        edit.set_next_file(FileNum::of(20));
        edit.set_last_seq(SequenceNumber::ZERO);
        edit.add_file(Level::of(1), file(7, b"a", b"f"));
        edit.add_file(Level::of(1), file(8, b"g", b"k"));
        recovery.feed(&edit.encode()).unwrap();
        let mut edit = VersionEdit::new();
        edit.delete_file(Level::of(1), FileNum::of(7));
        recovery.feed(&edit.encode()).unwrap();
        let recovered = recovery.finish().unwrap();
        let files = &recovered.current().files[Level::of(1)];
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].num, FileNum::of(8));
    }

    #[test]
    fn test_recovery_requires_the_meta_entries() {
        let opt = options::for_test();
        let mut recovery = Recovery::new(&opt);
        let mut edit = VersionEdit::new();
        edit.set_comparator_name(opt.cmp.id());
        recovery.feed(&edit.encode()).unwrap();
        assert_eq!(
            recovery.finish().err().map(|e| e.kind()),
            Some(ErrorKind::Corruption)
        );
    }

    #[test]
    fn test_recovery_rejects_a_different_comparator() {
        let opt = options::for_test();
        let mut recovery = Recovery::new(&opt);
        let mut edit = VersionEdit::new();
        edit.set_comparator_name("some.other.comparator");
        assert_eq!(
            recovery.feed(&edit.encode()).err().map(|e| e.kind()),
            Some(ErrorKind::InvalidArgument)
        );
    }

    fn install_files(versions: &mut Versions, files: &[(Level, NewFile)]) {
        let mut edit = VersionEdit::new();
        for (level, f) in files {
            versions.mark_file_number_used(f.num).unwrap();
            edit.add_file(*level, f.clone());
        }
        let staged = versions.stage(edit).unwrap();
        versions.install(staged);
    }

    fn sample(versions: &Versions, user_key: &[u8]) -> Option<(FileMetaHandle, Level)> {
        let key = crate::util::key_types::LookupKey::new(user_key, SequenceNumber::MAX);
        versions.current().sample_read(key.internal_key())
    }

    #[test]
    fn test_sample_read_charges_only_keys_spanning_several_files() {
        let mut versions = Versions::new(&options::for_test());
        install_files(
            &mut versions,
            &[
                (Level::ZERO, file(7, b"a", b"f")),
                (Level::of(1), file(8, b"a", b"k")),
            ],
        );

        let (first, level) = sample(&versions, b"c").unwrap();
        assert_eq!((first.num, level), (FileNum::of(7), Level::ZERO));
        assert!(sample(&versions, b"h").is_none());
    }

    #[test]
    fn test_charge_seek_marks_a_candidate_exactly_at_the_budget() {
        let mut versions = Versions::new(&options::for_test());
        install_files(&mut versions, &[(Level::of(1), file(9, b"a", b"z"))]);
        let handle = versions.current().files[Level::of(1)][0].clone();

        for _ in 1..handle.allowed_seeks {
            assert!(!versions.charge_seek(&handle, Level::of(1)));
            assert!(!versions.needs_compaction());
        }
        assert!(versions.charge_seek(&handle, Level::of(1)));
        assert!(versions.needs_compaction());
        assert!(!versions.charge_seek(&handle, Level::of(1)));
    }

    #[test]
    fn test_install_drops_the_charges_and_candidate_of_a_moved_file() {
        let mut versions = Versions::new(&options::for_test());
        install_files(&mut versions, &[(Level::of(1), file(9, b"a", b"z"))]);
        let handle = versions.current().files[Level::of(1)][0].clone();
        for _ in 0..handle.allowed_seeks {
            versions.charge_seek(&handle, Level::of(1));
        }
        assert!(versions.needs_compaction());

        let mut edit = VersionEdit::new();
        edit.delete_file(Level::of(1), FileNum::of(9));
        edit.add_file(Level::of(2), file(9, b"a", b"z"));
        let staged = versions.stage(edit).unwrap();
        versions.install(staged);

        assert!(!versions.needs_compaction());
        assert!(versions.seeks_charged.is_empty());
        assert!(!versions.charge_seek(&handle, Level::of(1)));
        assert!(!versions.needs_compaction());
    }
}
