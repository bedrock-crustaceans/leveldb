use crate::util::error::{Error, Result};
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

/// Recognises the name of a database file, such as `000012.log` or `MANIFEST-000002`.
///
/// # Errors
///
/// Fails with `InvalidArgument` if the name is not UTF-8 or is not the name of a database file.
pub fn parse_file_name<P: AsRef<Path>>(path: P) -> Result<FileId> {
    let name = path
        .as_ref()
        .to_str()
        .ok_or_else(|| Error::invalid_argument("file name is not valid UTF-8"))?;

    if let Some(digits) = name.strip_prefix(MANIFEST_PREFIX) {
        return parse_number(digits)
            .map(FileId::Manifest)
            .ok_or_else(|| Error::invalid_argument("manifest file number is invalid"));
    }

    let (digits, extension) = match name {
        CURRENT_NAME => return Ok(FileId::Current),
        LOCK_NAME => return Ok(FileId::Lock),
        INFO_LOG_NAME | OLD_INFO_LOG_NAME => return Ok(FileId::InfoLog),
        _ => name
            .split_once('.')
            .ok_or_else(|| Error::invalid_argument("unknown file type"))?,
    };
    let num = parse_number(digits)
        .ok_or_else(|| Error::invalid_argument("invalid file number for table or temp file"))?;
    match extension {
        "log" => Ok(FileId::Log(num)),
        "ldb" | "sst" => Ok(FileId::Table(num)),
        "dbtmp" => Ok(FileId::Temp(num)),
        _ => Err(Error::invalid_argument("unknown numbered file extension")),
    }
}

#[cfg(test)]
mod tests;
