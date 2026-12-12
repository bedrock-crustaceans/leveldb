use super::*;
use crate::util::error::ErrorKind;

fn num(n: u64) -> FileNum {
    FileNum::of(n)
}

#[test]
fn names_parse_to_their_kind() {
    let cases = [
        ("CURRENT", FileId::Current),
        ("LOCK", FileId::Lock),
        ("LOG", FileId::InfoLog),
        ("LOG.old", FileId::InfoLog),
        ("MANIFEST-01234", FileId::Manifest(num(1234))),
        ("MANIFEST-2", FileId::Manifest(num(2))),
        ("100.log", FileId::Log(num(100))),
        ("001122.sst", FileId::Table(num(1122))),
        ("001122.ldb", FileId::Table(num(1122))),
        ("001122.dbtmp", FileId::Temp(num(1122))),
        ("18446744073709551614.log", FileId::Log(num(u64::MAX - 1))),
    ];
    for (name, expected) in cases {
        assert_eq!(parse_file_name(name).unwrap(), expected, "{name}");
    }
}

#[test]
fn other_names_are_rejected() {
    let rejected = [
        "",
        "foo",
        "foo-dx-100.log",
        ".log",
        "manifest",
        "CURREN",
        "CURRENTX",
        "MANIFES",
        "MANIFEST",
        "MANIFEST-",
        "XMANIFEST-3",
        "MANIFEST-3x",
        "MANIFEST-trolol",
        "MANIFEST-0",
        "MANIFEST-+3",
        "LOC",
        "LOCKx",
        "xyz.LOCK",
        "LO",
        "LOGx",
        "100",
        "100.",
        "100.lop",
        "0.log",
        "0.sst",
        "0.ldb",
        "01a.sst",
        "0011.abc",
        "+7.log",
        "+5.ldb",
        "+5.sst",
        "+1.dbtmp",
        "-1.log",
        "18446744073709551615.log",
        "18446744073709551616.log",
        "184467440737095516150.log",
    ];
    for name in rejected {
        let error = parse_file_name(name).expect_err(name);
        assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{name}");
    }
}

#[cfg(unix)]
#[test]
fn names_that_are_not_utf8_are_rejected() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    for bytes in [&b"caf\xe9.txt"[..], b"00012\xff.log"] {
        assert!(parse_file_name(OsStr::from_bytes(bytes)).is_err());
    }
}

#[test]
fn formatted_names_read_back_and_only_tables_have_a_legacy_name() {
    let names = [
        FileId::Log(num(7)),
        FileId::Table(num(1_234_567)),
        FileId::Temp(num(12)),
        FileId::Manifest(num(3)),
        FileId::Current,
        FileId::Lock,
        FileId::InfoLog,
    ];
    for name in names {
        assert_eq!(parse_file_name(name.file_name()).unwrap(), name);
        assert_eq!(
            name.number().is_some(),
            name != FileId::Current && name != FileId::Lock && name != FileId::InfoLog
        );
        match (name, name.legacy_file_name()) {
            (FileId::Table(_), Some(legacy)) => {
                assert_eq!(parse_file_name(legacy).unwrap(), name);
            }
            (_, legacy) => assert_eq!(legacy, None),
        }
    }
}
