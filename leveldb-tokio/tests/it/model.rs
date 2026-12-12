use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Cursor, Db, ErrorKind, Options};
use proptest::prelude::*;

const POOL_SIZE: usize = 16;

fn pool(slot: usize) -> Vec<u8> {
    vec![b'a' + u8::try_from(slot).unwrap()]
}

const FULL_RANGE: (Option<&[u8]>, Option<&[u8]>) = (Some(b"\x00"), Some(b"\xff"));

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Debug, Clone)]
enum Step {
    Put(usize, Vec<u8>),
    Delete(usize),
    Get(usize),
    Flush,
    CompactAll,
    Reopen,
}

fn payload(max_len: usize) -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..max_len)
}

fn steps() -> impl Strategy<Value = Step> {
    let slot = 0..POOL_SIZE;
    prop_oneof![
        40 => (slot.clone(), payload(32)).prop_map(|(k, v)| Step::Put(k, v)),
        20 => slot.clone().prop_map(Step::Delete),
        20 => slot.prop_map(Step::Get),
        8 => Just(Step::Flush),
        8 => Just(Step::CompactAll),
        4 => Just(Step::Reopen),
    ]
}

fn tiny_buffer() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(1024)
}

fn run<F: Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fut)
}

async fn open_waiting_for_lock(files: &MemFiles) -> Db {
    loop {
        match Db::open_with(files.clone(), tiny_buffer()).await {
            Err(e) if e.kind() == ErrorKind::Locked => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            res => return res.unwrap(),
        }
    }
}

async fn dump(cursor: &Cursor) -> Model {
    let mut all = Model::new();
    let mut at = cursor.seek_to_first().await.unwrap();
    while let Some((k, v)) = at {
        all.insert(k.to_vec(), v.to_vec());
        at = cursor.advance().await.unwrap();
    }
    all
}

async fn compact_everything(db: &Db) {
    db.compact_range(FULL_RANGE.0, FULL_RANGE.1).await.unwrap();
}

async fn replay_against_model(script: &[Step]) -> Result<(), TestCaseError> {
    let files = MemFiles::new();
    let mut model = Model::new();
    let mut db = Db::open_with(files.clone(), tiny_buffer()).await.unwrap();

    for (pos, step) in script.iter().enumerate() {
        match step {
            Step::Put(slot, value) => {
                db.put(pool(*slot), value).await.unwrap();
                model.insert(pool(*slot), value.clone());
            }
            Step::Delete(slot) => {
                db.delete(pool(*slot)).await.unwrap();
                model.remove(&pool(*slot));
            }
            Step::Get(slot) => {
                let actual = db.get(pool(*slot)).await.unwrap();
                let wanted = model.get(&pool(*slot)).cloned();
                prop_assert_eq!(actual, wanted, "step {} get {:?}", pos, &pool(*slot));
            }
            Step::Flush => {
                db.flush().await.expect("flush");
                compact_everything(&db).await;
            }
            Step::CompactAll => compact_everything(&db).await,
            Step::Reopen => {
                db.close().await.expect("close");
                drop(db);
                db = open_waiting_for_lock(&files).await;
            }
        }
    }

    for (k, wanted) in &model {
        let actual = db.get(k).await.unwrap();
        prop_assert_eq!(actual.as_ref(), Some(wanted), "final get {:?}", k);
    }
    let everything = dump(&db.cursor().await.unwrap()).await;
    prop_assert_eq!(&everything, &model, "full scan diverged from the model");
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn random_operations_match_btreemap_model(script in prop::collection::vec(steps(), 1..100)) {
        run(replay_against_model(&script))?;
    }
}

async fn check_snapshot_isolation(
    before: &[(usize, Vec<u8>)],
    after: &[(usize, Option<Vec<u8>>)],
) -> Result<(), TestCaseError> {
    let db = Db::open_with(MemFiles::new(), tiny_buffer()).await.unwrap();
    let mut frozen = Model::new();
    for (slot, value) in before {
        db.put(pool(*slot), value).await.unwrap();
        frozen.insert(pool(*slot), value.clone());
    }

    let view = db.snapshot().await.unwrap();

    for (slot, change) in after {
        match change {
            Some(value) => db.put(pool(*slot), value).await.unwrap(),
            None => db.delete(pool(*slot)).await.unwrap(),
        }
    }

    for slot in 0..POOL_SIZE {
        let key = pool(slot);
        let seen = view.get(&key).await.unwrap();
        prop_assert_eq!(
            seen,
            frozen.get(&key).cloned(),
            "snapshot read of {:?}",
            key
        );
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn snapshots_ignore_later_writes(
        before in prop::collection::vec((0..POOL_SIZE, payload(16)), 1..30),
        after in prop::collection::vec(
            prop_oneof![
                70 => (0..POOL_SIZE, payload(16)).prop_map(|(k, v)| (k, Some(v))),
                30 => (0..POOL_SIZE).prop_map(|k| (k, None)),
            ],
            1..30
        ),
    ) {
        run(check_snapshot_isolation(&before, &after))?;
    }
}

#[tokio::test]
async fn unrelated_tombstones_do_not_shadow_compacted_key() {
    let db = Db::open_with(MemFiles::new(), tiny_buffer()).await.unwrap();

    db.put(pool(11), b"val").await.unwrap();
    db.flush().await.expect("flush");
    compact_everything(&db).await;

    db.put(pool(0), b"").await.unwrap();
    db.put(pool(5), b"").await.unwrap();
    db.put(pool(0), [0u8; 27]).await.unwrap();
    db.put(pool(0), b"").await.unwrap();
    db.put(pool(0), [0u8; 11]).await.unwrap();
    db.delete(pool(12)).await.unwrap();
    db.delete(pool(13)).await.unwrap();

    assert_eq!(
        db.get(pool(11)).await.unwrap().as_deref(),
        Some(&b"val"[..])
    );
    let everything = dump(&db.cursor().await.unwrap()).await;
    assert_eq!(
        everything.get(&b"l"[..]).map(Vec::as_slice),
        Some(&b"val"[..])
    );
}
