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
    /// Parses a property name such as `leveldb.stats`, or `None` if there is no such property.
    #[must_use]
    pub fn parse(name: &str) -> Option<Property> {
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

    const ALL: [Property; 8] = [
        Property::NumFilesAtLevel(3),
        Property::Stats,
        Property::SsTables,
        Property::BlockCache,
        Property::ApproximateMemoryUsage,
        Property::NumIterators,
        Property::NumSnapshots,
        Property::MemtablePins,
    ];

    #[test]
    fn names_are_the_leveldb_property_names() {
        assert_eq!(
            Property::NumFilesAtLevel(3).to_string(),
            "leveldb.num-files-at-level3"
        );
        assert_eq!(Property::Stats.to_string(), "leveldb.stats");
        assert_eq!(Property::SsTables.to_string(), "leveldb.sstables");
        assert_eq!(Property::BlockCache.to_string(), "leveldb.block-cache");
        assert_eq!(
            Property::ApproximateMemoryUsage.to_string(),
            "leveldb.approximate-memory-usage"
        );
    }

    #[test]
    fn parse_inverts_display() {
        for property in ALL {
            assert_eq!(Property::parse(&property.to_string()), Some(property));
        }
    }

    #[test]
    fn parse_rejects_unknown_and_malformed_names() {
        for name in [
            "",
            "stats",
            "leveldb.",
            "leveldb.unknown",
            "leveldb.num-files-at-level",
            "leveldb.num-files-at-level+1",
            "leveldb.num-files-at-level1x",
            "leveldb.stats ",
        ] {
            assert_eq!(Property::parse(name), None, "{name:?}");
        }
    }
}
