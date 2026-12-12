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
pub enum ParsedName {
    Log(FileNum),
    Table(FileNum),
    Temp(FileNum),
    Descriptor(FileNum),
    Current,
    Lock,
    InfoLog,
}

impl ParsedName {
    /// The file's number, if its name has one.
    pub fn number(self) -> Option<FileNum> {
        match self {
            ParsedName::Log(num)
            | ParsedName::Table(num)
            | ParsedName::Temp(num)
            | ParsedName::Descriptor(num) => Some(num),
            ParsedName::Current | ParsedName::Lock | ParsedName::InfoLog => None,
        }
    }

    /// The file's name in a database directory.
    #[must_use]
    pub fn file_name(self) -> String {
        let numbered = |num: FileNum, extension: &str| format!("{num:06}.{extension}");
        match self {
            ParsedName::Log(num) => numbered(num, "log"),
            ParsedName::Table(num) => numbered(num, "ldb"),
            ParsedName::Temp(num) => numbered(num, "dbtmp"),
            ParsedName::Descriptor(num) => format!("{MANIFEST_PREFIX}{num:06}"),
            ParsedName::Current => CURRENT_NAME.to_owned(),
            ParsedName::Lock => LOCK_NAME.to_owned(),
            ParsedName::InfoLog => INFO_LOG_NAME.to_owned(),
        }
    }

    /// The older name a table may have on disk, `NNNNNN.sst`. A host opening a table falls back
    /// to it when [`file_name`](ParsedName::file_name) does not exist.
    #[must_use]
    pub fn legacy_file_name(self) -> Option<String> {
        match self {
            ParsedName::Table(num) => Some(format!("{num:06}.sst")),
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
pub fn parse_file_name<P: AsRef<Path>>(path: P) -> Result<ParsedName> {
    let name = path
        .as_ref()
        .to_str()
        .ok_or_else(|| invalid("file name is not valid UTF-8"))?;

    if let Some(digits) = name.strip_prefix(MANIFEST_PREFIX) {
        return parse_number(digits)
            .map(ParsedName::Descriptor)
            .ok_or_else(|| invalid("manifest file number is invalid"));
    }

    let (digits, extension) = match name {
        CURRENT_NAME => return Ok(ParsedName::Current),
        LOCK_NAME => return Ok(ParsedName::Lock),
        INFO_LOG_NAME | OLD_INFO_LOG_NAME => return Ok(ParsedName::InfoLog),
        _ => name
            .split_once('.')
            .ok_or_else(|| invalid("unknown file type"))?,
    };
    let num = parse_number(digits)
        .ok_or_else(|| invalid("invalid file number for table or temp file"))?;
    match extension {
        "log" => Ok(ParsedName::Log(num)),
        "ldb" | "sst" => Ok(ParsedName::Table(num)),
        "dbtmp" => Ok(ParsedName::Temp(num)),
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
            ("CURRENT", ParsedName::Current),
            ("LOCK", ParsedName::Lock),
            ("LOG", ParsedName::InfoLog),
            ("LOG.old", ParsedName::InfoLog),
            ("MANIFEST-01234", ParsedName::Descriptor(num(1234))),
            ("MANIFEST-2", ParsedName::Descriptor(num(2))),
            ("100.log", ParsedName::Log(num(100))),
            ("001122.sst", ParsedName::Table(num(1122))),
            ("001122.ldb", ParsedName::Table(num(1122))),
            ("001122.dbtmp", ParsedName::Temp(num(1122))),
            (
                "18446744073709551614.log",
                ParsedName::Log(num(u64::MAX - 1)),
            ),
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
            ParsedName::Log(num(7)),
            ParsedName::Table(num(1_234_567)),
            ParsedName::Temp(num(12)),
            ParsedName::Descriptor(num(3)),
            ParsedName::Current,
            ParsedName::Lock,
            ParsedName::InfoLog,
        ];
        for name in names {
            assert_eq!(parse_file_name(name.file_name()).unwrap(), name);
            assert_eq!(
                name.number().is_some(),
                name != ParsedName::Current
                    && name != ParsedName::Lock
                    && name != ParsedName::InfoLog
            );
            match (name, name.legacy_file_name()) {
                (ParsedName::Table(_), Some(legacy)) => {
                    assert_eq!(parse_file_name(legacy).unwrap(), name);
                }
                (_, legacy) => assert_eq!(legacy, None),
            }
        }
    }
}
