mod support;

use std::collections::BTreeMap;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options, WriteBatch};
use support::scratch::{ScratchDir, SplitMix};

fn on_disk_opts(buffer: usize) -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(buffer)
}

#[tokio::test]
async fn random_overwrites_survive_background_compactions() {
    const KEYSPACE: usize = 12_000;
    const FILL_BATCH: usize = 1000;
    let dir = ScratchDir::new("overwrite-compactions");
    let payload = [b'x'; 100];
    let name = |n: usize| format!("{n:016}").into_bytes();
    let db = Db::open(dir.path(), on_disk_opts(64 * 1024)).await.unwrap();

    let mut rng = SplitMix::new(11);
    for _ in 0..KEYSPACE / FILL_BATCH {
        let mut wb = WriteBatch::default();
        for _ in 0..FILL_BATCH {
            wb.put(&name(rng.below(KEYSPACE)), &payload);
        }
        db.write(wb).await.unwrap();
    }

    let mut rng = SplitMix::new(9);
    for _ in 0..KEYSPACE {
        db.put(name(rng.below(KEYSPACE)), payload).await.unwrap();
    }

    db.flush().await.unwrap();
    db.wait_idle().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn flushed_memtable_overlapping_older_level0_file_reads_newest() {
    let files = MemFiles::new();
    let reopen = || Db::open_with(files.clone(), on_disk_opts(1024));
    let newest = [2u8; 30];

    let db = reopen().await.unwrap();
    db.put(b"a", b"").await.unwrap();
    db.put(b"j", b"").await.unwrap();
    db.flush().await.unwrap();
    db.close().await.unwrap();

    let db = reopen().await.unwrap();
    db.delete(b"k").await.unwrap();
    db.flush().await.unwrap();
    db.close().await.unwrap();

    let db = reopen().await.unwrap();
    db.delete(b"b").await.unwrap();
    db.put(b"b", b"").await.unwrap();
    db.put(b"b", b"").await.unwrap();
    db.put(b"b", [0u8; 16]).await.unwrap();
    db.put(b"b", [0u8; 31]).await.unwrap();
    db.put(b"f", [1u8; 23]).await.unwrap();
    db.put(b"j", newest).await.unwrap();
    assert_eq!(db.get(b"j").await.unwrap().as_deref(), Some(&newest[..]));

    db.compact_range(Some(b"\x00"), Some(b"\xff"))
        .await
        .unwrap();
    assert_eq!(db.get(b"j").await.unwrap().as_deref(), Some(&newest[..]));

    let cursor = db.cursor().await.unwrap();
    let mut seen_j = 0;
    let mut at = cursor.seek_to_first().await.unwrap();
    while let Some((k, v)) = at {
        if k == b"j"[..] {
            assert_eq!(v, &newest[..], "cursor returned a stale version of j");
            seen_j += 1;
        }
        at = cursor.advance().await.unwrap();
    }
    assert_eq!(seen_j, 1);
}

#[tokio::test]
async fn open_cursor_keeps_its_snapshot_through_repeated_compaction() {
    const COUNT: usize = 4_000;
    let dir = ScratchDir::new("cursor-pinned-version");
    let name = |n: usize| format!("key{n:012}").into_bytes();
    let opts = on_disk_opts(32 * 1024).max_file_size(16 * 1024);
    let db = Db::open(dir.path(), opts).await.unwrap();

    let original = [b'a'; 100];
    for n in 0..COUNT {
        db.put(name(n), original).await.unwrap();
    }
    let (first, last) = (name(0), name(COUNT));
    db.compact_range(Some(&first), Some(&last)).await.unwrap();

    let expected: BTreeMap<Vec<u8>, Vec<u8>> =
        (0..COUNT).map(|n| (name(n), original.to_vec())).collect();

    let cursor = db.cursor().await.unwrap();
    let mut got = BTreeMap::new();
    let mut at = cursor.seek_to_first().await.unwrap();
    while got.len() < COUNT / 4 {
        let Some((k, v)) = at else { break };
        got.insert(k.to_vec(), v.to_vec());
        at = cursor.advance().await.unwrap();
    }
    assert!(!got.is_empty());

    let replacement = [b'b'; 100];
    for round in 0..3 {
        for n in 0..COUNT {
            db.put(name(n), replacement).await.unwrap();
        }
        db.compact_range(Some(&first), Some(&last))
            .await
            .unwrap_or_else(|e| panic!("compaction round {round}: {e}"));
    }

    while let Some((k, v)) = at {
        got.insert(k.to_vec(), v.to_vec());
        at = cursor.advance().await.unwrap();
    }
    assert_eq!(got.len(), expected.len(), "cursor lost entries");
    assert_eq!(got, expected, "cursor saw values from after its snapshot");
}
