use crate::support::*;
use bevy_leveldb::{Compressor, LevelDb, MemFiles, Result};
use std::num::NonZeroU8;
use std::time::{Duration, Instant};

struct Unregistered;

impl Compressor for Unregistered {
    fn id(&self) -> NonZeroU8 {
        NonZeroU8::new(42).unwrap()
    }

    fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
        Ok(block
            .chunk_by(|a, b| a == b)
            .flat_map(|run| run.chunks(255))
            .flat_map(|run| [u8::try_from(run.len()).unwrap(), run[0]])
            .collect())
    }

    fn decode(&self, block: &[u8], _: usize) -> Result<Vec<u8>> {
        Ok(block
            .chunks(2)
            .flat_map(|run| vec![run[1]; run[0].into()])
            .collect())
    }
}

#[test]
fn a_failed_compaction_shows_without_attempting_a_write() {
    let files = MemFiles::new();
    let written = small_options().compressor(Unregistered);
    let mut db = open_ready(LevelDb::open_with(files.clone(), written).unwrap());
    for value in [[1; 1000], [2; 1000]] {
        put(&mut db, b"old", &value);
        let flush = db.flush();
        db.wait(flush).unwrap();
    }
    let close = db.close();
    db.wait(close).unwrap();

    let mut db = open_ready(LevelDb::open_with(files, small_options()).unwrap());
    put(&mut db, b"a", b"1");
    assert!(db.is_ready() && db.can_write() && db.error().is_none());
    drop(db.compact_all());
    let deadline = Instant::now() + Duration::from_secs(10);
    while db.error().is_none() {
        assert!(Instant::now() < deadline, "the failure never showed");
        pump(&mut db);
    }
    assert!(!db.is_ready() && !db.can_write());
    assert_eq!(get(&mut db, b"a"), Some(b"1".to_vec()));
    let close = db.close();
    assert!(db.wait(close).is_err());
    assert!(db.error().is_none());
}
