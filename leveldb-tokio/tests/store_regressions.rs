use std::collections::BTreeMap;
use std::path::PathBuf;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options, WriteBatch};

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let path = std::env::temp_dir().join(format!(
            "leveldb-tokio-regress-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Random {
    seed: u32,
}

impl Random {
    fn new(s: u32) -> Self {
        let mut seed = s & 0x7fff_ffff;
        if seed == 0 || seed == 2_147_483_647 {
            seed = 1;
        }
        Random { seed }
    }

    fn next(&mut self) -> u32 {
        const M: u32 = 2_147_483_647;
        let product = u64::from(self.seed) * 16807;
        let mut seed = u32::try_from((product >> 31) + (product & u64::from(M))).unwrap();
        if seed > M {
            seed -= M;
        }
        self.seed = seed;
        seed
    }

    fn uniform(&mut self, n: u32) -> u32 {
        self.next() % n
    }
}

#[tokio::test]
async fn overwrite_with_compactions_interleaved_with_flushes() {
    let dir = Dir::new("pending-outputs");
    let num = 12_000usize;
    let value = vec![b'x'; 100];
    let key_for = |k: usize| format!("{k:016}").into_bytes();

    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(64 * 1024);
    let store = Db::open(&dir.0, options).await.expect("open store");

    let mut rnd = Random::new(11);
    let mut i = 0usize;
    while i < num {
        let end = (i + 1000).min(num);
        let mut batch = WriteBatch::default();
        for _ in i..end {
            let k = rnd.uniform(u32::try_from(num).unwrap()) as usize;
            batch.put(&key_for(k), &value);
        }
        store.write(batch).await.expect("fill write");
        i = end;
    }

    let mut rnd = Random::new(9);
    for _ in 0..num {
        let k = rnd.uniform(u32::try_from(num).unwrap()) as usize;
        store.put(key_for(k), &value).await.expect("overwrite put");
    }

    store.flush().await.expect("flush");
    store.wait_idle().await.expect("background work");
    store.close().await.unwrap();
}

#[tokio::test]
async fn memtable_flush_below_older_l0_version() {
    let io = MemFiles::new();
    let options = || {
        Options::default()
            .create_if_missing(true)
            .write_buffer_size(1024)
    };

    let store = Db::open_with(io.clone(), options()).await.unwrap();
    store.put(b"a", b"").await.unwrap();
    store.put(b"j", b"").await.unwrap();
    store.flush().await.unwrap();
    store.close().await.unwrap();

    let store = Db::open_with(io.clone(), options()).await.unwrap();
    store.delete(b"k").await.unwrap();
    store.flush().await.unwrap();
    store.close().await.unwrap();

    let store = Db::open_with(io, options()).await.unwrap();
    store.delete(b"b").await.unwrap();
    store.put(b"b", b"").await.unwrap();
    store.put(b"b", b"").await.unwrap();
    store.put(b"b", [0u8; 16]).await.unwrap();
    store.put(b"b", [0u8; 31]).await.unwrap();
    store.put(b"f", [1u8; 23]).await.unwrap();
    store.put(b"j", [2u8; 30]).await.unwrap();

    assert_eq!(
        store.get(b"j").await.unwrap().as_deref(),
        Some(&[2u8; 30][..]),
        "pre-compaction get(j) must see the newest value"
    );

    store
        .compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]))
        .await
        .unwrap();

    assert_eq!(
        store.get(b"j").await.unwrap().as_deref(),
        Some(&[2u8; 30][..]),
        "post-compaction get(j) must still see the newest value"
    );

    let iter = store.cursor().await.unwrap();
    let mut found = false;
    let mut entry = iter.seek_to_first().await.unwrap();
    while let Some((k, v)) = entry {
        if k == b"j"[..] {
            assert_eq!(v, &[2u8; 30][..], "iterator sees a stale version of j");
            found = true;
        }
        entry = iter.advance().await.unwrap();
    }
    assert!(found, "iterator must find key j");
}

#[tokio::test]
async fn iterator_pinned_version_survives_compaction() {
    let dir = Dir::new("reader-pinned");
    let num = 4_000usize;
    let v1 = vec![b'a'; 100];
    let key_for = |k: usize| format!("key{k:012}").into_bytes();

    let options = Options::default()
        .create_if_missing(true)
        .write_buffer_size(32 * 1024)
        .max_file_size(16 * 1024);
    let store = Db::open(&dir.0, options).await.expect("open store");

    for i in 0..num {
        store.put(key_for(i), &v1).await.expect("put v1");
    }
    store
        .compact_range(Some(&key_for(0)), Some(&key_for(num)))
        .await
        .expect("initial compact");

    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for i in 0..num {
        expected.insert(key_for(i), v1.clone());
    }

    let iter = store.cursor().await.expect("new_iter");
    let mut collected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut entry = iter.seek_to_first().await.unwrap();
    for _ in 0..(num / 4) {
        let Some((k, v)) = entry else { break };
        collected.insert(k.to_vec(), v.to_vec());
        entry = iter.advance().await.unwrap();
    }
    assert!(
        !collected.is_empty(),
        "iterator should have yielded entries"
    );

    let v2 = vec![b'b'; 100];
    for round in 0..3 {
        for i in 0..num {
            store.put(key_for(i), &v2).await.expect("put v2");
        }
        store
            .compact_range(Some(&key_for(0)), Some(&key_for(num)))
            .await
            .unwrap_or_else(|e| panic!("compact round {round} failed: {e}"));
    }

    while let Some((k, v)) = entry {
        collected.insert(k.to_vec(), v.to_vec());
        entry = iter
            .advance()
            .await
            .expect("iterator read after compaction");
    }

    assert_eq!(
        collected.len(),
        expected.len(),
        "iterator lost entries after its pinned version's files were compacted away"
    );
    assert_eq!(
        collected, expected,
        "iterator returned wrong values after compaction of its pinned version"
    );
}
