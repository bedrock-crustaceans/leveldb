//! Port of the get/put, snapshot, iterator and recovery cases of upstream C++ LevelDB
//! `db/db_test.cc` to `Db`. The fixture lives in `support/store_db.rs`.

mod support;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Snapshot};
use support::store_db::{Harness, Rnd, dkey};

#[tokio::test]
async fn empty() {
    let h = Harness::new().await;
    assert_eq!(h.get(b"foo").await, "NOT_FOUND");
}

#[tokio::test]
async fn empty_key() {
    let h = Harness::new().await;
    h.put(b"", b"v1").await;
    assert_eq!(h.get(b"").await, "v1");
    h.put(b"", b"v2").await;
    assert_eq!(h.get(b"").await, "v2");
}

#[tokio::test]
async fn empty_value() {
    let h = Harness::new().await;
    h.put(b"key", b"v1").await;
    assert_eq!(h.get(b"key").await, "v1");
    h.put(b"key", b"").await;
    assert_eq!(h.get(b"key").await, "");
    h.put(b"key", b"v2").await;
    assert_eq!(h.get(b"key").await, "v2");
}

#[tokio::test]
async fn read_write() {
    let h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    assert_eq!(h.get(b"foo").await, "v1");
    h.put(b"bar", b"v2").await;
    h.put(b"foo", b"v3").await;
    assert_eq!(h.get(b"foo").await, "v3");
    assert_eq!(h.get(b"bar").await, "v2");
}

#[tokio::test]
async fn put_delete_get() {
    let h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    assert_eq!(h.get(b"foo").await, "v1");
    h.put(b"foo", b"v2").await;
    assert_eq!(h.get(b"foo").await, "v2");
    h.delete(b"foo").await;
    assert_eq!(h.get(b"foo").await, "NOT_FOUND");
}

#[tokio::test]
async fn get_found_and_missing() {
    let h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    assert_eq!(h.store().get(b"foo").await.unwrap(), Some(b"v1".to_vec()));
    assert_eq!(h.store().get(b"missing").await.unwrap(), None);
    h.delete(b"foo").await;
    assert_eq!(h.store().get(b"foo").await.unwrap(), None);
}

#[tokio::test]
async fn get_from_immutable_layer() {
    let h = Harness::with_opts(|o| o.write_buffer_size(100_000)).await;
    h.put(b"foo", b"v1").await;
    assert_eq!(h.get(b"foo").await, "v1");
    h.put(b"k1", &vec![b'x'; 100_000]).await;
    h.put(b"k2", &vec![b'y'; 100_000]).await;
    assert_eq!(h.get(b"foo").await, "v1");
}

#[tokio::test]
async fn get_from_versions() {
    let h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    h.compact_mem().await;
    assert_eq!(h.get(b"foo").await, "v1");
}

fn key_variants() -> [Vec<u8>; 2] {
    [b"foo".to_vec(), vec![b'x'; 200]]
}

async fn get_at(_: &Harness, snapshot: &Snapshot, key: &[u8]) -> Option<Vec<u8>> {
    snapshot.get(key).await.unwrap()
}

#[tokio::test]
async fn get_snapshot() {
    let h = Harness::new().await;
    for key in key_variants() {
        h.put(&key, b"v1").await;
        let s1 = h.store().snapshot().await.unwrap();
        h.put(&key, b"v2").await;
        assert_eq!(h.get(&key).await, "v2");
        assert_eq!(get_at(&h, &s1, &key).await.as_deref(), Some(&b"v1"[..]));
        h.compact_mem().await;
        assert_eq!(h.get(&key).await, "v2");
        assert_eq!(get_at(&h, &s1, &key).await.as_deref(), Some(&b"v1"[..]));
    }
}

#[tokio::test]
async fn get_identical_snapshots() {
    let h = Harness::new().await;
    for key in key_variants() {
        h.put(&key, b"v1").await;
        let s1 = h.store().snapshot().await.unwrap();
        let s2 = h.store().snapshot().await.unwrap();
        let s3 = h.store().snapshot().await.unwrap();
        h.put(&key, b"v2").await;
        assert_eq!(h.get(&key).await, "v2");
        for s in [&s1, &s2, &s3] {
            assert_eq!(get_at(&h, s, &key).await.as_deref(), Some(&b"v1"[..]));
        }
        drop(s1);
        h.compact_mem().await;
        assert_eq!(h.get(&key).await, "v2");
        assert_eq!(get_at(&h, &s2, &key).await.as_deref(), Some(&b"v1"[..]));
        assert_eq!(get_at(&h, &s3, &key).await.as_deref(), Some(&b"v1"[..]));
    }
}

#[tokio::test]
async fn snapshot() {
    let h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    let s1 = h.store().snapshot().await.unwrap();
    h.put(b"foo", b"v2").await;
    let s2 = h.store().snapshot().await.unwrap();
    h.put(b"foo", b"v3").await;
    let s3 = h.store().snapshot().await.unwrap();
    h.put(b"foo", b"v4").await;
    assert_eq!(get_at(&h, &s1, b"foo").await.as_deref(), Some(&b"v1"[..]));
    assert_eq!(get_at(&h, &s2, b"foo").await.as_deref(), Some(&b"v2"[..]));
    assert_eq!(get_at(&h, &s3, b"foo").await.as_deref(), Some(&b"v3"[..]));
    assert_eq!(h.get(b"foo").await, "v4");

    drop(s3);
    assert_eq!(get_at(&h, &s1, b"foo").await.as_deref(), Some(&b"v1"[..]));
    assert_eq!(get_at(&h, &s2, b"foo").await.as_deref(), Some(&b"v2"[..]));
    assert_eq!(h.get(b"foo").await, "v4");

    drop(s1);
    assert_eq!(get_at(&h, &s2, b"foo").await.as_deref(), Some(&b"v2"[..]));
    assert_eq!(h.get(b"foo").await, "v4");

    drop(s2);
    assert_eq!(h.get(b"foo").await, "v4");
}

#[tokio::test]
async fn iterate_over_empty_snapshot() {
    let h = Harness::new().await;
    let snapshot = h.store().snapshot().await.unwrap();
    h.put(b"foo", b"v1").await;
    h.put(b"foo", b"v2").await;

    let it1 = snapshot.cursor().await.unwrap();
    assert_eq!(it1.seek_to_first().await.unwrap(), None);
    drop(it1);

    h.compact_mem().await;

    let it2 = snapshot.cursor().await.unwrap();
    assert_eq!(it2.seek_to_first().await.unwrap(), None);
}

#[tokio::test]
async fn get_level0_ordering() {
    let h = Harness::new().await;
    h.put(b"bar", b"b").await;
    h.put(b"foo", b"v1").await;
    h.compact_mem().await;
    h.put(b"foo", b"v2").await;
    h.compact_mem().await;
    assert_eq!(h.get(b"foo").await, "v2");
}

#[tokio::test]
async fn get_ordered_by_levels() {
    let h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    h.compact(b"a", b"z").await;
    assert_eq!(h.get(b"foo").await, "v1");
    h.put(b"foo", b"v2").await;
    assert_eq!(h.get(b"foo").await, "v2");
    h.compact_mem().await;
    assert_eq!(h.get(b"foo").await, "v2");
}

#[tokio::test]
async fn get_picks_correct_file() {
    let h = Harness::new().await;
    h.put(b"a", b"va").await;
    h.compact(b"a", b"b").await;
    h.put(b"x", b"vx").await;
    h.compact(b"x", b"y").await;
    h.put(b"f", b"vf").await;
    h.compact(b"f", b"g").await;
    assert_eq!(h.get(b"a").await, "va");
    assert_eq!(h.get(b"f").await, "vf");
    assert_eq!(h.get(b"x").await, "vx");
}

#[tokio::test]
async fn iter_empty() {
    let h = Harness::new().await;
    let mut iter = h.new_iter().await;
    iter.seek_to_first().await;
    assert_eq!(iter.status(), "(invalid)");
    iter.seek_to_last().await;
    assert_eq!(iter.status(), "(invalid)");
    iter.seek(b"foo").await;
    assert_eq!(iter.status(), "(invalid)");
}

#[tokio::test]
async fn iter_single() {
    let h = Harness::new().await;
    h.put(b"a", b"va").await;
    let mut iter = h.new_iter().await;

    iter.seek_to_first().await;
    assert_eq!(iter.status(), "a->va");
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");
    iter.seek_to_first().await;
    assert_eq!(iter.status(), "a->va");
    iter.prev().await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek_to_last().await;
    assert_eq!(iter.status(), "a->va");
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");
    iter.seek_to_last().await;
    assert_eq!(iter.status(), "a->va");
    iter.prev().await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek(b"").await;
    assert_eq!(iter.status(), "a->va");
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek(b"a").await;
    assert_eq!(iter.status(), "a->va");
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek(b"b").await;
    assert_eq!(iter.status(), "(invalid)");
}

#[tokio::test]
async fn iter_multi() {
    let h = Harness::new().await;
    h.put(b"a", b"va").await;
    h.put(b"b", b"vb").await;
    h.put(b"c", b"vc").await;
    let mut iter = h.new_iter().await;

    iter.seek_to_first().await;
    assert_eq!(iter.status(), "a->va");
    iter.next().await;
    assert_eq!(iter.status(), "b->vb");
    iter.next().await;
    assert_eq!(iter.status(), "c->vc");
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");
    iter.seek_to_first().await;
    assert_eq!(iter.status(), "a->va");
    iter.prev().await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek_to_last().await;
    assert_eq!(iter.status(), "c->vc");
    iter.prev().await;
    assert_eq!(iter.status(), "b->vb");
    iter.prev().await;
    assert_eq!(iter.status(), "a->va");
    iter.prev().await;
    assert_eq!(iter.status(), "(invalid)");
    iter.seek_to_last().await;
    assert_eq!(iter.status(), "c->vc");
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek(b"").await;
    assert_eq!(iter.status(), "a->va");
    iter.seek(b"a").await;
    assert_eq!(iter.status(), "a->va");
    iter.seek(b"ax").await;
    assert_eq!(iter.status(), "b->vb");
    iter.seek(b"b").await;
    assert_eq!(iter.status(), "b->vb");
    iter.seek(b"z").await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek_to_last().await;
    iter.prev().await;
    iter.prev().await;
    iter.next().await;
    assert_eq!(iter.status(), "b->vb");

    iter.seek_to_first().await;
    iter.next().await;
    iter.next().await;
    iter.prev().await;
    assert_eq!(iter.status(), "b->vb");

    h.put(b"a", b"va2").await;
    h.put(b"a2", b"va3").await;
    h.put(b"b", b"vb2").await;
    h.put(b"c", b"vc2").await;
    h.delete(b"b").await;
    iter.seek_to_first().await;
    assert_eq!(iter.status(), "a->va");
    iter.next().await;
    assert_eq!(iter.status(), "b->vb");
    iter.next().await;
    assert_eq!(iter.status(), "c->vc");
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");
    iter.seek_to_last().await;
    assert_eq!(iter.status(), "c->vc");
    iter.prev().await;
    assert_eq!(iter.status(), "b->vb");
    iter.prev().await;
    assert_eq!(iter.status(), "a->va");
    iter.prev().await;
    assert_eq!(iter.status(), "(invalid)");
}

/// A seek target that sorts between a data block's last key and the block's index separator
/// must land on the first key of the next block.
#[tokio::test]
async fn iter_seek_between_blocks() {
    let h = Harness::with_opts(|o| o.block_size(1)).await;
    h.put(b"abc", b"v1").await;
    h.put(b"abz", b"v2").await;
    h.put(b"zzz", b"v3").await;
    h.compact_mem().await;

    let mut iter = h.new_iter().await;
    iter.seek(b"abzz").await;
    assert_eq!(iter.status(), "zzz->v3");
}

/// A block size smaller than an empty block's size estimate once made the table builder write an
/// empty first data block, whose empty index key made the table unreadable from either end.
#[tokio::test]
async fn iter_with_tiny_block_size() {
    let h = Harness::with_opts(|o| o.block_size(1)).await;
    h.put(b"b", b"vb").await;
    h.put(b"f", b"vf").await;
    h.compact_mem().await;
    h.put(b"c", b"vc").await;

    let mut iter = h.new_iter().await;
    iter.seek_to_last().await;
    assert_eq!(iter.status(), "f->vf");
    iter.prev().await;
    assert_eq!(iter.status(), "c->vc");
    iter.next().await;
    assert_eq!(iter.status(), "f->vf");

    iter.seek_to_first().await;
    assert_eq!(iter.status(), "b->vb");
    iter.next().await;
    assert_eq!(iter.status(), "c->vc");
    iter.prev().await;
    assert_eq!(iter.status(), "b->vb");
}

/// Block sizes around an empty block's size estimate (8 bytes) must not lose keys on flush.
#[tokio::test]
async fn read_after_flush_with_tiny_block_sizes() {
    const N: usize = 10;
    for block_size in [0, 1, 7, 8, 9] {
        let h = Harness::with_opts(|o| o.block_size(block_size)).await;
        for i in 0..N {
            h.put(&dkey(i), b"v").await;
        }
        h.compact_mem().await;

        for i in 0..N {
            assert_eq!(
                h.get(&dkey(i)).await,
                "v",
                "block_size {block_size} key {i}"
            );
        }
        let mut iter = h.new_iter().await;
        let mut scanned = 0;
        iter.seek_to_first().await;
        while iter.valid() {
            scanned += 1;
            iter.next().await;
        }
        assert_eq!(scanned, N, "block_size {block_size}");
        iter.seek_to_last().await;
        assert_eq!(
            iter.current().map(|(k, _)| k.clone()),
            Some(dkey(N - 1)),
            "block_size {block_size}"
        );
    }
}

#[tokio::test]
async fn iter_small_and_large_mix() {
    let h = Harness::new().await;
    h.put(b"a", b"va").await;
    h.put(b"b", &vec![b'b'; 100_000]).await;
    h.put(b"c", b"vc").await;
    h.put(b"d", &vec![b'd'; 100_000]).await;
    h.put(b"e", &vec![b'e'; 100_000]).await;

    let big = |c: u8| {
        format!(
            "{}->{}",
            (c as char),
            String::from_utf8(vec![c; 100_000]).unwrap()
        )
    };

    let mut iter = h.new_iter().await;
    iter.seek_to_first().await;
    assert_eq!(iter.status(), "a->va");
    iter.next().await;
    assert_eq!(iter.status(), big(b'b'));
    iter.next().await;
    assert_eq!(iter.status(), "c->vc");
    iter.next().await;
    assert_eq!(iter.status(), big(b'd'));
    iter.next().await;
    assert_eq!(iter.status(), big(b'e'));
    iter.next().await;
    assert_eq!(iter.status(), "(invalid)");

    iter.seek_to_last().await;
    assert_eq!(iter.status(), big(b'e'));
    iter.prev().await;
    assert_eq!(iter.status(), big(b'd'));
    iter.prev().await;
    assert_eq!(iter.status(), "c->vc");
    iter.prev().await;
    assert_eq!(iter.status(), big(b'b'));
    iter.prev().await;
    assert_eq!(iter.status(), "a->va");
    iter.prev().await;
    assert_eq!(iter.status(), "(invalid)");
}

#[tokio::test]
async fn iter_multi_with_delete() {
    let h = Harness::new().await;
    h.put(b"a", b"va").await;
    h.put(b"b", b"vb").await;
    h.put(b"c", b"vc").await;
    h.delete(b"b").await;
    assert_eq!(h.get(b"b").await, "NOT_FOUND");

    let mut iter = h.new_iter().await;
    iter.seek(b"c").await;
    assert_eq!(iter.status(), "c->vc");
    iter.prev().await;
    assert_eq!(iter.status(), "a->va");
}

/// With keys a,b,c in a table and a tombstone for b in the memtable, `prev` after a forward seek
/// must skip the deleted entry rather than lose a child iterator.
#[tokio::test]
async fn iter_multi_with_delete_and_compaction() {
    let h = Harness::new().await;
    h.put(b"b", b"vb").await;
    h.put(b"c", b"vc").await;
    h.put(b"a", b"va").await;
    h.compact_mem().await;
    h.delete(b"b").await;
    assert_eq!(h.get(b"b").await, "NOT_FOUND");

    let mut iter = h.new_iter().await;
    iter.seek(b"c").await;
    assert_eq!(iter.status(), "c->vc");
    iter.prev().await;
    assert_eq!(iter.status(), "a->va");
    iter.seek(b"b").await;
    assert_eq!(iter.status(), "c->vc");
}

#[tokio::test]
async fn iterator_pins_ref() {
    let h = Harness::new().await;
    h.put(b"foo", b"hello").await;
    let mut iter = h.new_iter().await;

    h.put(b"foo", b"newvalue1").await;
    for i in 0..100 {
        let mut v = dkey(i);
        v.extend_from_slice(&vec![b'v'; 100_000]);
        h.put(&dkey(i), &v).await;
    }
    h.put(b"foo", b"newvalue2").await;

    iter.seek_to_first().await;
    assert!(iter.valid());
    let (k, v) = iter.current().unwrap();
    assert_eq!(k, b"foo");
    assert_eq!(v, b"hello");
    iter.next().await;
    assert!(!iter.valid());
}

#[tokio::test]
async fn recover() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    h.put(b"baz", b"v5").await;

    h.reopen().await;
    assert_eq!(h.get(b"foo").await, "v1");
    assert_eq!(h.get(b"baz").await, "v5");
    h.put(b"bar", b"v2").await;
    h.put(b"foo", b"v3").await;

    h.reopen().await;
    assert_eq!(h.get(b"foo").await, "v3");
    h.put(b"foo", b"v4").await;
    assert_eq!(h.get(b"foo").await, "v4");
    assert_eq!(h.get(b"bar").await, "v2");
    assert_eq!(h.get(b"baz").await, "v5");
}

#[tokio::test]
async fn recovery_with_empty_log() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    h.put(b"foo", b"v2").await;
    h.reopen().await;
    h.reopen().await;
    h.put(b"foo", b"v3").await;
    h.reopen().await;
    assert_eq!(h.get(b"foo").await, "v3");
}

#[tokio::test]
async fn recover_during_memtable_compaction() {
    let mut h = Harness::with_opts(|o| o.write_buffer_size(1_000_000)).await;
    h.put(b"foo", b"v1").await;
    h.put(b"big1", &vec![b'x'; 10_000_000]).await;
    h.put(b"big2", &vec![b'y'; 1000]).await;
    h.put(b"bar", b"v2").await;

    h.reopen().await;
    assert_eq!(h.get(b"foo").await, "v1");
    assert_eq!(h.get(b"bar").await, "v2");
    assert_eq!(
        h.store().get(b"big1").await.unwrap().unwrap(),
        vec![b'x'; 10_000_000]
    );
    assert_eq!(
        h.store().get(b"big2").await.unwrap().unwrap(),
        vec![b'y'; 1000]
    );
}

#[tokio::test]
async fn minor_compactions_happen() {
    const N: usize = 500;
    let mut h = Harness::with_opts(|o| o.write_buffer_size(10000)).await;
    let starting = h.total_table_files().await;
    let value = |i: usize| {
        let mut v = dkey(i);
        v.extend_from_slice(&vec![b'v'; 1000]);
        v
    };
    for i in 0..N {
        h.put(&dkey(i), &value(i)).await;
    }
    h.store().wait_idle().await.unwrap();
    let ending = h.total_table_files().await;
    assert!(ending > starting, "minor compactions should create tables");

    for i in 0..N {
        assert_eq!(h.store().get(dkey(i)).await.unwrap().unwrap(), value(i));
    }
    h.reopen().await;
    for i in 0..N {
        assert_eq!(h.store().get(dkey(i)).await.unwrap().unwrap(), value(i));
    }
}

#[tokio::test]
async fn flushed_values_survive_a_crash_image() {
    let h = Harness::new().await;
    let mut rnd = Rnd::new(301);
    let values: Vec<Vec<u8>> = (0..20).map(|_| rnd.string(500)).collect();
    for (i, v) in values.iter().enumerate() {
        h.put(&dkey(i), v).await;
    }
    h.compact_mem().await;
    h.put(b"tail", b"t").await;

    let crashed = MemFiles::from_files(h.io.files());
    let store = Db::open_with(crashed, support::store_db::default_opts())
        .await
        .unwrap();
    for (i, v) in values.iter().enumerate() {
        assert_eq!(store.get(dkey(i)).await.unwrap().as_deref(), Some(&v[..]));
    }
    assert_eq!(
        store.get(b"tail").await.unwrap().as_deref(),
        Some(&b"t"[..])
    );
}

#[tokio::test]
async fn recovered_writes_survive_a_second_reopen() {
    let mut h = Harness::new().await;
    h.put(b"foo", b"v1").await;
    h.reopen().await;
    assert_eq!(h.get(b"foo").await, "v1");
    h.reopen().await;
    assert_eq!(h.get(b"foo").await, "v1");
}

fn between(x: u64, lo: u64, hi: u64) -> bool {
    lo <= x && x <= hi
}

#[tokio::test]
async fn approximate_offset_past_unshortened_separator() {
    let h = Harness::with_opts(|o| o.block_size(1)).await;
    let mut rnd = Rnd::new(301);
    h.put(b"b", &rnd.string(1000)).await;
    h.put(b"f", &rnd.string(1000)).await;
    h.compact_mem().await;

    let size = h.size(b"", b"c").await;
    assert!(between(size, 1000, 1100), "{size}");
}

#[tokio::test]
async fn approximate_sizes_mix_of_small_and_large() {
    let mut h = Harness::new().await;
    let mut rnd = Rnd::new(301);
    let big1 = rnd.string(100_000);
    h.put(&dkey(0), &rnd.string(10000)).await;
    h.put(&dkey(1), &rnd.string(10000)).await;
    h.put(&dkey(2), &big1).await;
    h.put(&dkey(3), &rnd.string(10000)).await;
    h.put(&dkey(4), &big1).await;
    h.put(&dkey(5), &rnd.string(10000)).await;
    h.put(&dkey(6), &rnd.string(300_000)).await;
    h.put(&dkey(7), &rnd.string(10000)).await;

    for _ in 0..3 {
        h.reopen().await;
        assert!(between(h.size(b"", &dkey(0)).await, 0, 0));
        assert!(between(h.size(b"", &dkey(1)).await, 10000, 11000));
        assert!(between(h.size(b"", &dkey(2)).await, 20000, 21000));
        assert!(between(h.size(b"", &dkey(3)).await, 120_000, 121_000));
        assert!(between(h.size(b"", &dkey(4)).await, 130_000, 131_000));
        assert!(between(h.size(b"", &dkey(5)).await, 230_000, 231_000));
        assert!(between(h.size(b"", &dkey(6)).await, 240_000, 241_000));
        assert!(between(h.size(b"", &dkey(7)).await, 540_000, 541_000));
        assert!(between(h.size(b"", &dkey(8)).await, 550_000, 560_000));
        assert!(between(h.size(&dkey(3), &dkey(5)).await, 110_000, 111_000));
        h.compact_all().await;
    }
}
