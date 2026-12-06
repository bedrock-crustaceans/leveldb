use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Cursor, Db, ErrorKind, Options};
use proptest::prelude::*;

const KEY_POOL: &[&[u8]] = &[
    b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j", b"k", b"l", b"m", b"n", b"o", b"p",
];

#[derive(Debug, Clone)]
enum Op {
    Put(usize, Vec<u8>),
    Delete(usize),
    Get(usize),
    Flush,
    CompactRange,
    Reopen,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        40 => (0..KEY_POOL.len(), prop::collection::vec(any::<u8>(), 0..32))
            .prop_map(|(k, v)| Op::Put(k, v)),
        20 => (0..KEY_POOL.len()).prop_map(Op::Delete),
        20 => (0..KEY_POOL.len()).prop_map(Op::Get),
        8 => Just(Op::Flush),
        8 => Just(Op::CompactRange),
        4 => Just(Op::Reopen),
    ]
}

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(1024)
}

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

async fn reopen(io: &MemFiles) -> Db {
    loop {
        match Db::open_with(io.clone(), options()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => return other.unwrap(),
        }
    }
}

async fn scan(iter: &Cursor) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut entry = iter.seek_to_first().await.unwrap();
    while let Some((k, v)) = entry {
        out.insert(k.to_vec(), v.to_vec());
        entry = iter.advance().await.unwrap();
    }
    out
}

async fn run_model(ops: &[Op]) -> Result<(), TestCaseError> {
    let io = MemFiles::new();
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut store = Db::open_with(io.clone(), options()).await.unwrap();

    for (i, op) in ops.iter().enumerate() {
        match op {
            Op::Put(ki, val) => {
                let key = KEY_POOL[*ki];
                store.put(key, val).await.unwrap();
                oracle.insert(key.to_vec(), val.clone());
            }
            Op::Delete(ki) => {
                let key = KEY_POOL[*ki];
                store.delete(key).await.unwrap();
                oracle.remove(key);
            }
            Op::Get(ki) => {
                let key = KEY_POOL[*ki];
                let got = store.get(key).await.unwrap();
                let expected = oracle.get(key).cloned();
                prop_assert_eq!(
                    &got,
                    &expected,
                    "GET mismatch at op #{} for key {:?}: store={:?}, oracle={:?}",
                    i,
                    key,
                    got,
                    expected
                );
            }
            Op::Flush => {
                store.flush().await.unwrap();
                store
                    .compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]))
                    .await
                    .unwrap();
            }
            Op::CompactRange => {
                store
                    .compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]))
                    .await
                    .unwrap();
            }
            Op::Reopen => {
                store.close().await.unwrap();
                drop(store);
                store = reopen(&io).await;
            }
        }
    }

    for (key, expected) in &oracle {
        let actual = store.get(key).await.unwrap();
        prop_assert_eq!(
            actual.as_ref(),
            Some(expected),
            "FINAL GET mismatch for key {:?}: store={:?}, oracle={:?}",
            key,
            actual,
            Some(expected)
        );
    }

    let scanned = scan(&store.cursor().await.unwrap()).await;
    prop_assert_eq!(
        &scanned,
        &oracle,
        "FULL SCAN mismatch: store has {} entries, oracle has {}",
        scanned.len(),
        oracle.len()
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn store_model_oracle(ops in prop::collection::vec(op_strategy(), 1..100)) {
        block_on(run_model(&ops))?;
    }
}

async fn run_snapshot_visibility(
    pre_ops: &[(usize, Vec<u8>)],
    post_ops: &[(usize, Option<Vec<u8>>)],
) -> Result<(), TestCaseError> {
    let store = Db::open_with(MemFiles::new(), options()).await.unwrap();
    let mut oracle_at_snapshot: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

    for (ki, val) in pre_ops {
        let key = KEY_POOL[*ki];
        store.put(key, val).await.unwrap();
        oracle_at_snapshot.insert(key.to_vec(), val.clone());
    }

    let snap = store.snapshot().await.unwrap();

    for (ki, maybe_val) in post_ops {
        let key = KEY_POOL[*ki];
        match maybe_val {
            Some(val) => store.put(key, val).await.unwrap(),
            None => store.delete(key).await.unwrap(),
        }
    }

    for key_bytes in KEY_POOL {
        let key = key_bytes.to_vec();
        let snap_val = snap.get(&key).await.unwrap();
        let oracle_val = oracle_at_snapshot.get(&key).cloned();
        prop_assert_eq!(
            &snap_val,
            &oracle_val,
            "SNAPSHOT mismatch for key {:?}: store_at_snap={:?}, oracle_at_snap={:?}",
            key,
            snap_val,
            oracle_val
        );
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn store_snapshot_visibility(
        pre_ops in prop::collection::vec(
            (0..KEY_POOL.len(), prop::collection::vec(any::<u8>(), 0..16)),
            1..30
        ),
        post_ops in prop::collection::vec(
            prop_oneof![
                70 => (0..KEY_POOL.len(), prop::collection::vec(any::<u8>(), 0..16))
                        .prop_map(|x| (x.0, Some(x.1))),
                30 => (0..KEY_POOL.len()).prop_map(|k| (k, None)),
            ],
            1..30
        ),
    ) {
        block_on(run_snapshot_visibility(&pre_ops, &post_ops))?;
    }
}

#[tokio::test]
async fn regression_get_deletion_key_mismatch() {
    let store = Db::open_with(MemFiles::new(), options()).await.unwrap();

    let keys = KEY_POOL;
    store.put(keys[11], b"val").await.unwrap();
    store.flush().await.unwrap();
    store
        .compact_range(Some(&b"\x00"[..]), Some(&b"\xff"[..]))
        .await
        .unwrap();
    store.put(keys[0], b"").await.unwrap();
    store.put(keys[5], b"").await.unwrap();
    store.put(keys[0], [0u8; 27]).await.unwrap();
    store.put(keys[0], b"").await.unwrap();
    store.put(keys[0], [0u8; 11]).await.unwrap();
    store.delete(keys[12]).await.unwrap();
    store.delete(keys[13]).await.unwrap();

    assert_eq!(
        store.get(keys[11]).await.unwrap().as_deref(),
        Some(b"val".as_ref()),
        "get('l') must find the value; a deletion of a different key must not shadow it"
    );

    let scanned = scan(&store.cursor().await.unwrap()).await;
    assert!(
        scanned.contains_key(&b"l"[..]),
        "iterator must find key 'l'"
    );
}
