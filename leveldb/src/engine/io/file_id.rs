use crate::util::error::{Error, ErrorKind, Result};
use crate::util::types::FileNum;

use std::path::Path;

const MANIFEST_PREFIX: &str = "MANIFEST-";
const CURRENT_NAME: &str = "CURRENT";
const LOCK_NAME: &str = "LOCK";
const INFO_LOG_NAME: &str = "LOG";
const OLD_INFO_LOG_NAME: &str = "LOG.old";

/// A file of a database directory, as recognised by [`parse_file_name`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum FileId {
    /// A write-ahead log, `NNNNNN.log`.
    Log(FileNum),
    /// A table, `NNNNNN.ldb`.
    Table(FileNum),
    /// A temporary file, `NNNNNN.dbtmp`.
    Temp(FileNum),
    /// A MANIFEST, `MANIFEST-NNNNNN`.
    Manifest(FileNum),
    /// The `CURRENT` file naming the live MANIFEST.
    Current,
    /// The `LOCK` file.
    Lock,
    /// The `LOG` info log or its `LOG.old` predecessor.
    InfoLog,
}

impl FileId {
    /// The file's number, if its name has one.
    #[must_use]
    pub fn number(self) -> Option<FileNum> {
        match self {
            FileId::Log(num) | FileId::Table(num) | FileId::Temp(num) | FileId::Manifest(num) => {
                Some(num)
            }
            FileId::Current | FileId::Lock | FileId::InfoLog => None,
        }
    }

    /// The file's name in a database directory.
    #[must_use]
    pub fn file_name(self) -> String {
        let numbered = |num: FileNum, extension: &str| format!("{num:06}.{extension}");
        match self {
            FileId::Log(num) => numbered(num, "log"),
            FileId::Table(num) => numbered(num, "ldb"),
            FileId::Temp(num) => numbered(num, "dbtmp"),
            FileId::Manifest(num) => format!("{MANIFEST_PREFIX}{num:06}"),
            FileId::Current => CURRENT_NAME.to_owned(),
            FileId::Lock => LOCK_NAME.to_owned(),
            FileId::InfoLog => INFO_LOG_NAME.to_owned(),
        }
    }

    /// The older name a table may have on disk, `NNNNNN.sst`. A host opening a table falls back
    /// to it when [`file_name`](FileId::file_name) does not exist.
    #[must_use]
    pub fn legacy_file_name(self) -> Option<String> {
        match self {
            FileId::Table(num) => Some(format!("{num:06}.sst")),
            _ => None,
        }
    }
}

fn parse_number(digits: &str) -> Option<FileNum> {
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let num = FileNum::new(digits.parse().ok()?)?;
    num.next().ok()?;
    Some(num)
}

fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::InvalidArgument, message)
}

/// Recognises the name of a database file, such as `000012.log` or `MANIFEST-000002`.
///
/// # Errors
///
/// Fails with `InvalidArgument` if the name is not UTF-8 or is not the name of a database file.
pub fn parse_file_name<P: AsRef<Path>>(path: P) -> Result<FileId> {
    let name = path
        .as_ref()
        .to_str()
        .ok_or_else(|| invalid("file name is not valid UTF-8"))?;

    if let Some(digits) = name.strip_prefix(MANIFEST_PREFIX) {
        return parse_number(digits)
            .map(FileId::Manifest)
            .ok_or_else(|| invalid("manifest file number is invalid"));
    }

    let (digits, extension) = match name {
        CURRENT_NAME => return Ok(FileId::Current),
        LOCK_NAME => return Ok(FileId::Lock),
        INFO_LOG_NAME | OLD_INFO_LOG_NAME => return Ok(FileId::InfoLog),
        _ => name
            .split_once('.')
            .ok_or_else(|| invalid("unknown file type"))?,
    };
    let num = parse_number(digits)
        .ok_or_else(|| invalid("invalid file number for table or temp file"))?;
    match extension {
        "log" => Ok(FileId::Log(num)),
        "ldb" | "sst" => Ok(FileId::Table(num)),
        "dbtmp" => Ok(FileId::Temp(num)),
        _ => Err(invalid("unknown numbered file extension")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(n: u64) -> FileNum {
        FileNum::of(n)
    }

    #[test]
    fn test_names_parse_to_their_kind() {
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
    fn test_other_names_are_rejected() {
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
    fn test_names_that_are_not_utf8_are_rejected() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        for bytes in [&b"caf\xe9.txt"[..], b"00012\xff.log"] {
            assert!(parse_file_name(OsStr::from_bytes(bytes)).is_err());
        }
    }

    #[test]
    fn test_formatted_names_read_back_and_only_tables_have_a_legacy_name() {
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
}
