#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::assert_is_empty
)]

use crate::options::{self, Options};
use crate::util::key_types::{InternalKeyBuf, UserKey, ValueType};
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::Versions;
use crate::versions::compaction::{Compaction, OutputCursor};
use crate::versions::edit::VersionEdit;
use crate::versions::filename::{ParsedName, parse_file_name};
use crate::versions::files::NewFile;
use crate::versions::level::{Level, NUM_LEVELS};

use std::fmt::Write as _;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn user(n: u64) -> Vec<u8> {
    format!(
        "{}{}",
        char::from(b'a' + u8::try_from(n / 26 % 26).unwrap()),
        char::from(b'a' + u8::try_from(n % 26).unwrap())
    )
    .into_bytes()
}

fn ikey(n: u64, seq: u64) -> InternalKeyBuf {
    InternalKeyBuf::new(&user(n)[..], SequenceNumber::of(seq), ValueType::TypeValue)
}

fn size(rng: &mut Rng) -> usize {
    match rng.below(4) {
        0 => 100,
        1 => 5000,
        2 => (1 << 20) * usize::try_from(rng.below(12) + 1).unwrap(),
        _ => 700 + usize::try_from(rng.below(3000)).unwrap(),
    }
}

fn scenario_files(rng: &mut Rng, next_num: &mut u64) -> Vec<(Level, NewFile)> {
    let mut files = Vec::new();
    for level in Level::all() {
        if level == Level::ZERO {
            for _ in 0..rng.below(7) {
                let low = rng.below(500);
                let high = low + rng.below(120);
                *next_num += 1;
                files.push((
                    level,
                    NewFile {
                        num: FileNum::of(*next_num),
                        size: size(rng),
                        smallest: ikey(low, 100 + rng.below(50)),
                        largest: ikey(high, 20 + rng.below(50)),
                    },
                ));
            }
            continue;
        }
        let mut at = rng.below(30);
        for _ in 0..rng.below(9) {
            let high = at + rng.below(60);
            *next_num += 1;
            let shared = high > at && rng.below(5) == 0;
            files.push((
                level,
                NewFile {
                    num: FileNum::of(*next_num),
                    size: size(rng),
                    smallest: ikey(at, 10),
                    largest: ikey(high, if shared { 50 } else { 5 }),
                },
            ));
            at = if shared {
                high
            } else {
                high + 1 + rng.below(40)
            };
            if shared {
                at = high;
            }
            if at > 670 {
                break;
            }
        }
    }
    files
}

fn describe(c: &Compaction, log: &mut String) {
    let nums = |files: &[crate::versions::files::FileMetaHandle]| {
        files.iter().map(|f| f.num.get()).collect::<Vec<_>>()
    };
    let span = c.input_span().map(|(low, high)| {
        (
            low.as_key().as_bytes().to_vec(),
            high.as_key().as_bytes().to_vec(),
        )
    });
    let _ = writeln!(
        log,
        "pick {}->{} {:?} {:?} trivial={} span={:?}",
        c.level(),
        c.output_level(),
        nums(&c.inputs().level),
        nums(&c.inputs().next),
        c.is_trivial_move(),
        span,
    );
}

fn drive_output(c: &Compaction, rng: &mut Rng, log: &mut String) {
    let mut stop = OutputCursor::default();
    let mut base = OutputCursor::default();
    let mut at = rng.below(100);
    let mut stops = String::new();
    for _ in 0..60 {
        at += rng.below(12);
        let key = ikey(at, 30);
        let _ = write!(
            stops,
            "{}{}",
            u8::from(stop.should_stop_before(c, key.as_key())),
            u8::from(base.is_base_level_for(c, UserKey::from_bytes(&user(at)))),
        );
    }
    let _ = writeln!(log, "out {stops}");
}

fn run_scenario(seed: u64, log: &mut String) {
    let mut rng = Rng(seed);
    let opt: Options = if rng.below(2) == 0 {
        options::for_test().max_file_size(1000)
    } else {
        options::for_test()
    };
    let mut versions = Versions::new(&opt);
    let mut next_num = 10;
    let mut edit = VersionEdit::new();
    for (level, file) in scenario_files(&mut rng, &mut next_num) {
        versions.mark_file_number_used(file.num).unwrap();
        edit.add_file(level, file);
    }
    let staged = versions.stage(edit).unwrap();
    versions.install(staged);
    let version = versions.current().clone();
    log.push_str(&version.debug_string());
    let _ = writeln!(log, "score {:?}", version.size_compaction);

    for _ in 0..12 {
        let level = Level::new(usize::try_from(rng.below(NUM_LEVELS as u64)).unwrap()).unwrap();
        let low = rng.below(700);
        let high = low + rng.below(150);
        let (a, b) = (ikey(low, 5), ikey(high, 1));
        let overlaps = version.overlapping_inputs(level, Some(a.as_key()), Some(b.as_key()));
        let _ = writeln!(
            log,
            "ov {level} {:?} {}",
            overlaps.iter().map(|f| f.num.get()).collect::<Vec<_>>(),
            version.overlap_in_level(
                level,
                Some(UserKey::from_bytes(&user(low))),
                Some(UserKey::from_bytes(&user(high)))
            ),
        );
        let busy = Level::new(usize::try_from(rng.below(4)).unwrap());
        let _ = writeln!(
            log,
            "mem {}",
            version.pick_memtable_output_level(&user(low)[..], &user(high)[..], busy)
        );
        let _ = writeln!(
            log,
            "sample {:?}",
            version
                .sample_read(ikey(low, 40).as_key())
                .map(|(f, l)| (f.num.get(), l.as_usize()))
        );
        match versions.compact_range(level, Some(a.as_key()), Some(b.as_key())) {
            Some(c) => describe(&c, log),
            None => log.push_str("range none\n"),
        }
    }

    for _ in 0..4 {
        let level = Level::new(usize::try_from(rng.below(NUM_LEVELS as u64)).unwrap()).unwrap();
        if let Some(file) = version.files[level].first() {
            for _ in 0..file.allowed_seeks {
                let _ = versions.charge_seek(file, level);
            }
        }
    }

    for _ in 0..4 {
        let Some(mut c) = versions.pick_compaction() else {
            log.push_str("pick none\n");
            break;
        };
        describe(&c, log);
        drive_output(&c, &mut rng, log);
        let mut edit = c.take_edit();
        let _ = writeln!(log, "edit {:?}", edit.encode());
        c.add_input_deletions_to(&mut edit);
        if let Some((low, high)) = c.input_span() {
            next_num += 1;
            versions
                .mark_file_number_used(FileNum::of(next_num))
                .unwrap();
            edit.add_file(
                c.output_level(),
                NewFile {
                    num: FileNum::of(next_num),
                    size: 1234,
                    smallest: InternalKeyBuf::new(
                        low.as_key().as_bytes(),
                        SequenceNumber::MAX,
                        ValueType::TypeValue,
                    ),
                    largest: InternalKeyBuf::new(
                        high.as_key().as_bytes(),
                        SequenceNumber::ZERO,
                        ValueType::TypeValue,
                    ),
                },
            );
        }
        match versions.stage(edit) {
            Ok(staged) => {
                versions.install(staged);
                log.push_str(&versions.current().debug_string());
            }
            Err(e) => {
                let _ = writeln!(log, "stage err {e}");
                break;
            }
        }
    }
}

fn fnv(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[test]
fn test_golden_picking_and_overlap_digest() {
    let mut digests = Vec::new();
    let (mut picks, mut trivial) = (0, 0);
    for seed in 0..300 {
        let mut log = String::new();
        run_scenario(seed, &mut log);
        picks += log.matches("\npick ").count();
        trivial += log.matches("trivial=true").count();
        digests.push(fnv(&log));
    }
    assert!(picks > 1000 && trivial > 100);
    let combined = fnv(&format!("{digests:?}"));
    assert_eq!(combined, GOLDEN_DIGEST, "first digests {:?}", &digests[..5]);
}

const GOLDEN_DIGEST: u64 = 9_357_717_575_977_729_967;

#[test]
fn test_golden_file_names() {
    let cases: &[(ParsedName, &str)] = &[
        (ParsedName::Log(FileNum::of(7)), "000007.log"),
        (ParsedName::Table(FileNum::of(12)), "000012.ldb"),
        (ParsedName::Table(FileNum::of(1_234_567)), "1234567.ldb"),
        (ParsedName::Temp(FileNum::of(3)), "000003.dbtmp"),
        (ParsedName::Descriptor(FileNum::of(2)), "MANIFEST-000002"),
        (
            ParsedName::Descriptor(FileNum::of(9_999_999)),
            "MANIFEST-9999999",
        ),
        (ParsedName::Current, "CURRENT"),
        (ParsedName::Lock, "LOCK"),
        (ParsedName::InfoLog, "LOG"),
    ];
    for (name, text) in cases {
        assert_eq!(name.file_name(), *text);
        assert_eq!(parse_file_name(text).unwrap(), *name);
    }
    assert_eq!(
        ParsedName::Table(FileNum::of(12))
            .legacy_file_name()
            .as_deref(),
        Some("000012.sst")
    );
    assert_eq!(ParsedName::Log(FileNum::of(12)).legacy_file_name(), None);
    assert_eq!(
        parse_file_name("000012.sst").unwrap(),
        ParsedName::Table(FileNum::of(12))
    );
    assert_eq!(parse_file_name("LOG.old").unwrap(), ParsedName::InfoLog);
}

#[test]
fn test_golden_edit_encodings() {
    let mut edit = VersionEdit::new();
    edit.set_log_num(None);
    edit.set_prev_log_num(None);
    assert_eq!(edit.encode(), [2, 0, 9, 0]);

    let mut edit = VersionEdit::new();
    edit.set_compact_pointer(Level::of(6), ikey(3, 1 << 20).as_key());
    edit.delete_file(Level::of(6), FileNum::of(1 << 21));
    edit.add_file(
        Level::of(5),
        NewFile {
            num: FileNum::of(u64::MAX >> 8),
            size: 1 << 33,
            smallest: ikey(0, 1),
            largest: ikey(675, 2),
        },
    );
    #[rustfmt::skip]
    let expected: &[u8] = &[
        5, 6, 10, 97, 100, 1, 0, 0, 16, 0, 0, 0, 0,
        6, 6, 128, 128, 128, 1,
        7, 5, 255, 255, 255, 255, 255, 255, 255, 127, 128, 128, 128, 128, 32,
        10, 97, 97, 1, 1, 0, 0, 0, 0, 0, 0,
        10, 122, 122, 1, 2, 0, 0, 0, 0, 0, 0,
    ];
    assert_eq!(edit.encode().as_slice(), expected);
}
