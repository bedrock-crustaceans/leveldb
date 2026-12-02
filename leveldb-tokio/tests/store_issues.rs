//! Ports of the upstream C++ LevelDB `issues/*_test.cc` regression tests.
//!
//!   * issue178: a manual compaction must not resurrect deleted data.
//!   * issue200: an iterator switching from backward to forward must not yield a mutation added
//!     after the iterator was created.
//!   * issue320: randomized put/delete/overwrite churn with live snapshots must always return the
//!     last-written value.
//!
//! The C++ tests use iteration counts meant for a disk-backed database; these run on `MemFiles` with
//! a small write buffer so the same level-crossing behavior shows up with far fewer keys.

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options, Snapshot, WriteBatch};

async fn open() -> Db {
    let options = Options::default()
        .write_buffer_size(10 * 1024)
        .create_if_missing(true);
    Db::open_with(MemFiles::new(), options).await.unwrap()
}

fn key1(i: usize) -> Vec<u8> {
    format!("my_key_{i}").into_bytes()
}

fn key2(i: usize) -> Vec<u8> {
    let mut k = key1(i);
    k.extend_from_slice(b"_xxx");
    k
}

#[tokio::test]
async fn issue178_manual_compaction_keeps_deletes() {
    const NUM_KEYS: usize = 6000;

    let store = open().await;

    let mut batch = WriteBatch::default();
    for i in 0..NUM_KEYS {
        batch.put(&key1(i), b"value for range 1 key");
    }
    store.write(batch).await.unwrap();

    let mut batch = WriteBatch::default();
    for i in 0..NUM_KEYS {
        batch.put(&key2(i), b"value for range 2 key");
    }
    store.write(batch).await.unwrap();

    let mut batch = WriteBatch::default();
    for i in 0..NUM_KEYS {
        batch.delete(&key2(i));
    }
    store.write(batch).await.unwrap();

    let start_key = key1(0);
    let end_key = key1(NUM_KEYS - 1);
    store
        .compact_range(Some(&start_key), Some(&end_key))
        .await
        .unwrap();

    let mut num_keys = 0;
    let iter = store.cursor().await.unwrap();
    let mut entry = iter.seek_to_first().await.unwrap();
    while entry.is_some() {
        num_keys += 1;
        entry = iter.advance().await.unwrap();
    }
    assert_eq!(NUM_KEYS, num_keys, "Bad number of keys");
}

#[tokio::test]
async fn issue200_iterator_direction_switch() {
    let store = open().await;

    store.put(b"1", b"b").await.unwrap();
    store.put(b"2", b"c").await.unwrap();
    store.put(b"3", b"d").await.unwrap();
    store.put(b"4", b"e").await.unwrap();
    store.put(b"5", b"f").await.unwrap();

    let iter = store.cursor().await.unwrap();

    store.put(b"25", b"cd").await.unwrap();

    let key = |entry: Option<(Vec<u8>, Vec<u8>)>| entry.unwrap().0;

    assert_eq!(key(iter.seek(b"5").await.unwrap()), b"5");
    assert_eq!(key(iter.retreat().await.unwrap()), b"4");
    assert_eq!(key(iter.retreat().await.unwrap()), b"3");
    assert_eq!(key(iter.advance().await.unwrap()), b"4");
    assert_eq!(key(iter.advance().await.unwrap()), b"5");
}

struct Lcg(u64);

impl Lcg {
    fn next_u32(&mut self) -> u32 {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        u32::try_from((self.0 >> 16) & 0xffff_ffff).unwrap()
    }

    fn below(&mut self, max: u32) -> u32 {
        self.next_u32() % max
    }
}

fn create_random_string(index: u32, rng: &mut Lcg) -> Vec<u8> {
    const LEN: usize = 200;
    let mut bytes = vec![0u8; LEN];
    for (i, b) in bytes.iter_mut().enumerate() {
        if i < 8 {
            *b = b'a' + u8::try_from((index >> (4 * i)) & 0xf).unwrap();
        } else {
            *b = b'a' + u8::try_from(rng.below(26)).unwrap();
        }
    }
    bytes
}

#[tokio::test]
async fn issue320_random_churn_with_snapshots() {
    const MAP_SIZE: usize = 800;
    const ITERS: u32 = 5000;
    const TARGET_SIZE: u32 = 800;
    const NUM_SNAPSHOTS: usize = 100;

    let mut rng = Lcg(0);
    let mut test_map: Vec<Option<(Vec<u8>, Vec<u8>)>> = vec![None; MAP_SIZE];
    let mut snapshots: Vec<Option<Snapshot>> = (0..NUM_SNAPSHOTS).map(|_| None).collect();

    let store = open().await;

    let mut num_items: u32 = 0;
    let mut count: u32 = 0;

    while count < ITERS {
        count += 1;
        let index = rng.below(u32::try_from(MAP_SIZE).unwrap()) as usize;
        let mut batch = WriteBatch::default();

        if test_map[index].is_none() {
            num_items += 1;
            let key = create_random_string(u32::try_from(index).unwrap(), &mut rng);
            let value = create_random_string(u32::try_from(index).unwrap(), &mut rng);
            batch.put(&key, &value);
            test_map[index] = Some((key, value));
        } else {
            let (key, expected) = test_map[index].clone().unwrap();
            let got = store.get(&key).await.unwrap();
            assert_eq!(
                got.as_deref(),
                Some(expected.as_slice()),
                "incorrect value returned by Get at count={count} index={index}"
            );

            if num_items >= TARGET_SIZE && rng.below(100) > 30 {
                batch.delete(&key);
                test_map[index] = None;
                num_items -= 1;
            } else {
                let new_value = create_random_string(u32::try_from(index).unwrap(), &mut rng);
                batch.put(&key, &new_value);
                test_map[index] = Some((key, new_value));
            }
        }

        store.write(batch).await.unwrap();

        if rng.below(10) == 0 {
            let i = rng.below(u32::try_from(NUM_SNAPSHOTS).unwrap()) as usize;
            snapshots[i] = Some(store.snapshot().await.unwrap());
        }
    }
}
