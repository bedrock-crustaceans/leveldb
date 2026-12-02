mod support;

use bevy_leveldb::{LevelDb, Options};
use proptest::prelude::*;
use std::collections::BTreeMap;
use support::*;

const KEY_POOL: &[&[u8]] = &[
    b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j", b"k", b"l", b"m", b"n", b"o", b"p",
];

#[derive(Debug, Clone)]
enum Op {
    Put(usize, Vec<u8>),
    Delete(usize),
    Get(usize),
    GetMany(Vec<usize>),
    Flush,
    CompactRange,
    Snapshot,
    Reopen,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        40 => (0..KEY_POOL.len(), prop::collection::vec(any::<u8>(), 0..32))
            .prop_map(|(k, v)| Op::Put(k, v)),
        20 => (0..KEY_POOL.len()).prop_map(Op::Delete),
        20 => (0..KEY_POOL.len()).prop_map(Op::Get),
        6 => prop::collection::vec(0..KEY_POOL.len(), 0..6).prop_map(Op::GetMany),
        8 => Just(Op::Flush),
        8 => Just(Op::CompactRange),
        4 => Just(Op::Snapshot),
        4 => Just(Op::Reopen),
    ]
}

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(1024)
}

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn scan(db: &mut LevelDb, snapshot: Option<&bevy_leveldb::Snapshot>) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let iter = match snapshot {
        Some(snapshot) => db.at(snapshot).cursor(),
        None => db.cursor(),
    };
    let iter = wait(db, &iter).unwrap();
    let out = forward(db, &iter).into_iter().collect();
    let closed = db.close_iter(iter);
    wait(db, &closed).unwrap();
    out
}

fn run_model(ops: &[Op]) -> Result<(), TestCaseError> {
    let dir = TempDir::new("model");
    let mut db = open_ready(LevelDb::open(dir.path(), options()).unwrap());
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut snapshot: Option<(bevy_leveldb::Snapshot, Model)> = None;
    for op in ops {
        match op {
            Op::Put(k, v) => {
                put(&mut db, KEY_POOL[*k], v);
                model.insert(KEY_POOL[*k].to_vec(), v.clone());
            }
            Op::Delete(k) => {
                let ticket = db.delete(KEY_POOL[*k]);
                wait(&mut db, &ticket).unwrap();
                model.remove(KEY_POOL[*k]);
            }
            Op::Get(k) => {
                prop_assert_eq!(get(&mut db, KEY_POOL[*k]), model.get(KEY_POOL[*k]).cloned());
            }
            Op::GetMany(ks) => {
                let keys: Vec<&[u8]> = ks.iter().map(|k| KEY_POOL[*k]).collect();
                let ticket = db.get_many(&keys);
                let got = wait(&mut db, &ticket).unwrap();
                let expected: Vec<_> = keys.iter().map(|k| model.get(*k).cloned()).collect();
                prop_assert_eq!(got, expected);
            }
            Op::Flush => {
                let ticket = db.flush();
                wait(&mut db, &ticket).unwrap();
            }
            Op::CompactRange => {
                let ticket = db.compact_range(None, None);
                wait(&mut db, &ticket).unwrap();
            }
            Op::Snapshot => {
                let ticket = db.snapshot();
                snapshot = Some((wait(&mut db, &ticket).unwrap(), model.clone()));
            }
            Op::Reopen => {
                snapshot = None;
                let close = db.close();
                wait(&mut db, &close).unwrap();
                db = open_ready(LevelDb::open(dir.path(), options()).unwrap());
            }
        }
    }
    prop_assert_eq!(scan(&mut db, None), model);
    if let Some((snapshot, expected)) = &snapshot {
        prop_assert_eq!(&scan(&mut db, Some(snapshot)), expected);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn test_operations_match_a_btree_map(ops in prop::collection::vec(op_strategy(), 1..60)) {
        run_model(&ops)?;
    }
}
