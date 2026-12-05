use std::fmt;

/// A property of a database that can be read, such as with `Request::property`.
///
/// Each answers with text. The names that the engine understands are `leveldb.` followed by the
/// name in each variant, and a request with any other name is answered with `None`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Property {
    /// The number of table files at a level, as a decimal number (`num-files-at-level<N>`). A
    /// level the database does not have has no value.
    NumFilesAtLevel(usize),
    /// A table of the files, bytes and compaction work of each level (`stats`).
    Stats,
    /// A listing of the table files of every level (`sstables`).
    SsTables,
    /// The hits, misses and hit rate of the block cache (`block-cache`).
    BlockCache,
    /// The bytes of memory that memtables and the block cache hold
    /// (`approximate-memory-usage`).
    ApproximateMemoryUsage,
    /// The iterators open now (`num-iterators`).
    NumIterators,
    /// The snapshots live now (`num-snapshots`).
    NumSnapshots,
    /// How many times open iterators pin a memtable (`memtable-pins`).
    MemtablePins,
}

impl Property {
    /// The name the engine knows the property by, such as `leveldb.stats`.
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
