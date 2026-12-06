use std::fmt;

/// A readable property of a database, such as through `Request::property`.
///
/// Each property answers with text. Its name is `leveldb.` followed by the name shown on the
/// variant. An unknown name is answered with `None`.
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
    /// Bytes of memory held by memtables and the block cache (`approximate-memory-usage`).
    ApproximateMemoryUsage,
    /// The number of open iterators (`num-iterators`).
    NumIterators,
    /// The number of live snapshots (`num-snapshots`).
    NumSnapshots,
    /// The number of memtable pins held by open iterators (`memtable-pins`).
    MemtablePins,
}

impl Property {
    /// The property name, such as `leveldb.stats`.
    #[must_use]
    pub fn name(&self) -> String {
        self.to_string()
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
mod tests {
    use super::*;

    #[test]
    fn test_names_are_the_leveldb_property_names() {
        assert_eq!(
            Property::NumFilesAtLevel(3).name(),
            "leveldb.num-files-at-level3"
        );
        assert_eq!(Property::Stats.name(), "leveldb.stats");
        assert_eq!(Property::SsTables.name(), "leveldb.sstables");
        assert_eq!(Property::BlockCache.name(), "leveldb.block-cache");
        assert_eq!(
            Property::ApproximateMemoryUsage.name(),
            "leveldb.approximate-memory-usage"
        );
    }
}
