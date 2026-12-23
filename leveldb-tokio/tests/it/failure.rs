use crate::support::common::create;
use leveldb_tokio::{Compressor, Db, MemFiles, Result};
use std::num::NonZeroU8;
use std::time::Duration;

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

#[tokio::test]
async fn a_failed_compaction_shows_without_attempting_a_write() {
    let files = MemFiles::new();
    let written = create().compressor(Unregistered);
    let db = Db::open_with(files.clone(), written).await.unwrap();
    for value in [[1; 1000], [2; 1000]] {
        db.put(b"old", value).await.unwrap();
        db.flush().await.unwrap();
    }
    db.close().await.unwrap();

    let db = Db::open_with(files, create()).await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    assert!(db.error().is_none());
    drop(db.compact_all());
    let failure = async {
        loop {
            if db.error().is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), failure)
        .await
        .expect("the failure never showed");
    assert!(db.put(b"b", b"2").await.is_err());
    assert_eq!(db.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert!(db.close().await.is_err());
    assert!(db.error().is_none());
}
