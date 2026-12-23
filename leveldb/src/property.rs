use crate::{Error, Result};

use std::fmt;
use std::str::FromStr;

/// A readable property of a database, such as through `Request::property`.
///
/// Each property answers with text. Its name is `leveldb.` followed by the name shown on the
/// variant, and it parses from that name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Property {
    /// The number of table files at a level (`num-files-at-level<N>`). A level the database does
    /// not have has no value.
    NumFilesAtLevel(usize),
    /// A table of files, bytes and compaction work per level (`stats`).
    Stats,
    /// The table files of every level (`sstables`).
    SsTables,
    /// Hits, misses and hit rate of the block cache (`block-cache`).
    BlockCache,
    /// Bytes of memory held by memtables and the block cache (`approximate-memory-usage`). A
    /// flushed memtable that only an open iterator still uses is not counted.
    ApproximateMemoryUsage,
    /// The number of open iterators (`num-iterators`).
    NumIterators,
    /// The number of live snapshots (`num-snapshots`).
    NumSnapshots,
    /// The number of memtable pins held by open iterators (`memtable-pins`).
    MemtablePins,
}

impl Property {
    fn named(name: &str) -> Option<Property> {
        let name = name.strip_prefix("leveldb.")?;
        if let Some(level) = name.strip_prefix("num-files-at-level") {
            if level.is_empty() || !level.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            return level.parse().ok().map(Property::NumFilesAtLevel);
        }
        match name {
            "stats" => Some(Property::Stats),
            "sstables" => Some(Property::SsTables),
            "block-cache" => Some(Property::BlockCache),
            "approximate-memory-usage" => Some(Property::ApproximateMemoryUsage),
            "num-iterators" => Some(Property::NumIterators),
            "num-snapshots" => Some(Property::NumSnapshots),
            "memtable-pins" => Some(Property::MemtablePins),
            _ => None,
        }
    }
}

impl FromStr for Property {
    type Err = Error;

    /// Parses a property name such as `leveldb.stats`, and fails with `InvalidArgument` if there is
    /// no such property.
    fn from_str(name: &str) -> Result<Property> {
        Property::named(name)
            .ok_or_else(|| Error::invalid_argument(format!("there is no property {name:?}")))
    }
}

impl fmt::Display for Property {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Property::NumFilesAtLevel(level) => write!(f, "leveldb.num-files-at-level{level}"),
            Property::Stats => f.write_str("leveldb.stats"),
            Property::SsTables => f.write_str("leveldb.sstables"),
            Property::BlockCache => f.write_str("leveldb.block-cache"),
            Property::ApproximateMemoryUsage => f.write_str("leveldb.approximate-memory-usage"),
            Property::NumIterators => f.write_str("leveldb.num-iterators"),
            Property::NumSnapshots => f.write_str("leveldb.num-snapshots"),
            Property::MemtablePins => f.write_str("leveldb.memtable-pins"),
        }
    }
}

#[cfg(test)]
mod tests;
