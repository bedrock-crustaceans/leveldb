use crate::util::error::{ErrorKind, Result, err};
use crate::util::types::FileNum;

use std::path::Path;

/// A file of a database directory, as [`parse_file_name`] recognises it from its name.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ParsedName {
    /// A write-ahead log, `NNNNNN.log`.
    Log(FileNum),
    /// A table, `NNNNNN.ldb` or the legacy `NNNNNN.sst`.
    Table(FileNum),
    /// A temporary file, `NNNNNN.dbtmp`.
    Temp(FileNum),
    /// A MANIFEST, `MANIFEST-NNNNNN`.
    Descriptor(FileNum),
    /// `CURRENT`, naming the live MANIFEST.
    Current,
    /// `LOCK`.
    Lock,
    /// The informational log, `LOG` or `LOG.old`.
    InfoLog,
}

impl ParsedName {
    /// The file's number, if its name has one.
    pub fn number(self) -> Option<FileNum> {
        match self {
            ParsedName::Log(n)
            | ParsedName::Table(n)
            | ParsedName::Temp(n)
            | ParsedName::Descriptor(n) => Some(n),
            ParsedName::Current | ParsedName::Lock | ParsedName::InfoLog => None,
        }
    }

    /// The name the file has in a database directory, which [`parse_file_name`] reads back.
    #[must_use]
    pub fn file_name(self) -> String {
        match self {
            ParsedName::Log(n) => format!("{n:06}.log"),
            ParsedName::Table(n) => format!("{n:06}.ldb"),
            ParsedName::Temp(n) => format!("{n:06}.dbtmp"),
            ParsedName::Descriptor(n) => format!("MANIFEST-{n:06}"),
            ParsedName::Current => "CURRENT".to_owned(),
            ParsedName::Lock => "LOCK".to_owned(),
            ParsedName::InfoLog => "LOG".to_owned(),
        }
    }

    /// The older name a table may still have on disk, `NNNNNN.sst`; a host opening a table
    /// falls back to it when [`file_name`](ParsedName::file_name) does not exist.
    #[must_use]
    pub fn legacy_file_name(self) -> Option<String> {
        match self {
            ParsedName::Table(n) => Some(format!("{n:06}.sst")),
            _ => None,
        }
    }
}

/// Parses a file number consisting solely of ASCII digits. Unlike `from_str_radix`, a leading
/// sign is rejected, so a foreign file like `+7.log` is not mistaken for a DB file. 0 is not a
/// file number, and neither is `u64::MAX`: a database never allocates a number it cannot
/// advance past.
fn parse_file_number(s: &str) -> Option<FileNum> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let num = FileNum::new(s.parse().ok()?)?;
    num.next().ok().map(|_| num)
}

/// Recognises the name of a database file, such as `000012.log` or `MANIFEST-000002`.
///
/// # Errors
///
/// Fails with `InvalidArgument` if the name is not UTF-8 or is not the name of a database file.
pub fn parse_file_name<P: AsRef<Path>>(ff: P) -> Result<ParsedName> {
    let Some(f) = ff.as_ref().to_str() else {
        return err(ErrorKind::InvalidArgument, "file name is not valid UTF-8");
    };
    if f == "CURRENT" {
        return Ok(ParsedName::Current);
    } else if f == "LOCK" {
        return Ok(ParsedName::Lock);
    } else if f == "LOG" || f == "LOG.old" {
        return Ok(ParsedName::InfoLog);
    } else if f.starts_with("MANIFEST-") {
        if let Some(ix) = f.find('-') {
            if let Some(num) = parse_file_number(&f[ix + 1..]) {
                return Ok(ParsedName::Descriptor(num));
            }
            return err(
                ErrorKind::InvalidArgument,
                "manifest file number is invalid",
            );
        }
        return err(ErrorKind::InvalidArgument, "manifest file has no dash");
    } else if let Some(ix) = f.find('.') {
        // 00012345.log 00123.sst ...
        if let Some(num) = parse_file_number(&f[0..ix]) {
            return match &f[ix + 1..] {
                "log" => Ok(ParsedName::Log(num)),
                "sst" | "ldb" => Ok(ParsedName::Table(num)),
                "dbtmp" => Ok(ParsedName::Temp(num)),
                _ => err(
                    ErrorKind::InvalidArgument,
                    "unknown numbered file extension",
                ),
            };
        }
        return err(
            ErrorKind::InvalidArgument,
            "invalid file number for table or temp file",
        );
    }
    err(ErrorKind::InvalidArgument, "unknown file type")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_types_parse_file_name() {
        for c in &[
            ("CURRENT", ParsedName::Current),
            ("LOCK", ParsedName::Lock),
            ("LOG", ParsedName::InfoLog),
            ("LOG.old", ParsedName::InfoLog),
            ("MANIFEST-01234", ParsedName::Descriptor(FileNum::of(1234))),
            ("001122.sst", ParsedName::Table(FileNum::of(1122))),
            ("001122.ldb", ParsedName::Table(FileNum::of(1122))),
            ("001122.dbtmp", ParsedName::Temp(FileNum::of(1122))),
        ] {
            assert_eq!(parse_file_name(c.0).unwrap(), c.1);
        }
        assert!(parse_file_name("xyz.LOCK").is_err());
        assert!(parse_file_name("01a.sst").is_err());
        assert!(parse_file_name("0011.abc").is_err());
        assert!(parse_file_name("MANIFEST-trolol").is_err());
    }

    #[test]
    fn test_file_name_reads_back_and_only_tables_have_a_legacy_name() {
        for file in [
            ParsedName::Log(FileNum::of(7)),
            ParsedName::Table(FileNum::of(1_234_567)),
            ParsedName::Temp(FileNum::of(12)),
            ParsedName::Descriptor(FileNum::of(3)),
            ParsedName::Current,
            ParsedName::Lock,
            ParsedName::InfoLog,
        ] {
            assert_eq!(parse_file_name(file.file_name()).unwrap(), file);
            let legacy = file.legacy_file_name();
            assert_eq!(legacy.is_some(), matches!(file, ParsedName::Table(_)));
            if let Some(legacy) = legacy {
                assert_eq!(parse_file_name(legacy).unwrap(), file);
            }
        }
        assert_eq!(ParsedName::Log(FileNum::of(7)).file_name(), "000007.log");
    }

    // Parses a range of well-formed file names, then checks that malformed variants are rejected.
    #[test]
    fn test_cpp_port_filename_parse() {
        // Successful parses.
        let cases: &[(&str, ParsedName)] = &[
            ("100.log", ParsedName::Log(FileNum::of(100))),
            ("CURRENT", ParsedName::Current),
            ("LOCK", ParsedName::Lock),
            ("MANIFEST-2", ParsedName::Descriptor(FileNum::of(2))),
            ("MANIFEST-7", ParsedName::Descriptor(FileNum::of(7))),
            ("LOG", ParsedName::InfoLog),
            ("LOG.old", ParsedName::InfoLog),
            (
                "18446744073709551614.log",
                ParsedName::Log(FileNum::of(u64::MAX - 1)),
            ),
        ];
        for (fname, parsed) in cases {
            let p = parse_file_name(fname).unwrap_or_else(|_| panic!("failed to parse {fname}"));
            assert_eq!(p, *parsed, "mismatch for {fname}");
        }

        // Errors.
        //
        //  - "" (empty) and "100" and "100." are rejected via the generic "unknown file type" /
        //    no-dot-found path.
        //  - "MANIFEST-" (empty number) and "MANIFEST-3x" (trailing garbage) are rejected because
        //    file numbers must be non-empty runs of ASCII digits.
        //  - "0.log" etc. are rejected because file numbers start at 1.
        //  - "18446744073709551615.log" (u64::MAX) is rejected because no number follows it, so a
        //    database never allocates it.
        //  - "18446744073709551616.log" (2^64, one past u64::MAX) and
        //    "184467440737095516150.log" (overflows even more) are rejected because
        //    they do not fit in a u64.
        let errors = [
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
            "LOC",
            "LOCKx",
            "LO",
            "LOGx",
            "18446744073709551615.log",
            "18446744073709551616.log",
            "184467440737095516150.log",
            "100",
            "100.",
            "100.lop",
            // 0 is not a file number.
            "0.log",
            "0.sst",
            "0.ldb",
            "MANIFEST-0",
        ];
        for f in errors {
            assert!(parse_file_name(f).is_err(), "expected error for {f:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_types_parse_file_name_non_utf8() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        assert!(parse_file_name(OsStr::from_bytes(b"caf\xe9.txt")).is_err());
        assert!(parse_file_name(OsStr::from_bytes(b"00012\xff.log")).is_err());
    }

    #[test]
    fn test_types_parse_file_name_rejects_signed_numbers() {
        for f in [
            "+7.log",
            "+5.ldb",
            "+5.sst",
            "+1.dbtmp",
            "MANIFEST-+3",
            "-1.log",
        ] {
            assert!(parse_file_name(f).is_err(), "expected error for {f:?}");
        }
    }
}
