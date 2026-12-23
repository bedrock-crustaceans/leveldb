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
        assert_eq!(property.to_string().parse::<Property>().unwrap(), property);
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
        assert_eq!(name.parse::<Property>().ok(), None, "{name:?}");
    }
}
