use super::*;
use crate::options;
use crate::table::table_builder::TableBuilder;
use crate::util::key_types::{InternalKeyBuf, UserKey, ValueType};
use crate::util::types::SequenceNumber;

fn table() -> Vec<u8> {
    let opt = options::for_test().block_size(256).no_compression();
    let mut out = Vec::new();
    let mut builder = TableBuilder::new(opt.internal_table_options(), &mut out);
    for i in 0..100u32 {
        let user_key = format!("key{i:04}");
        let key = InternalKeyBuf::new(
            UserKey::from(user_key.as_bytes()),
            SequenceNumber::of(u64::from(i)),
            ValueType::Value,
        );
        builder.add(key.as_key().as_bytes(), &[b'v'; 20]).unwrap();
    }
    builder.finish().unwrap();
    out
}

fn open(file: &[u8]) -> BlockWalk {
    let opt = options::for_test().internal_table_options();
    BlockWalk::open(Bytes::copy_from_slice(file), opt).unwrap()
}

fn entries(file: &[u8]) -> Vec<Vec<u8>> {
    let mut walk = open(file);
    let mut found = Vec::new();
    loop {
        match walk.step().unwrap() {
            Step::Entry => {
                let (key, value) = walk.entry().unwrap();
                assert_eq!(value, [b'v'; 20]);
                found.push(key.to_vec());
            }
            Step::Working => {}
            Step::End => return found,
        }
    }
}

#[test]
fn a_truncated_table_gives_every_block_that_is_whole() {
    let table = table();
    let all = entries(&table);
    let mut walk = open(&table);
    let blocks = std::mem::take(&mut walk.blocks);
    assert!(blocks.len() > 5);
    let mut whole = 0;
    for len in 0..=table.len() {
        if let Some(&block) = blocks.iter().find(|&&block| end_of(block) == len) {
            let mut block = walk.read(block).unwrap().iter();
            while block.step_forward() {
                whole += 1;
            }
        }
        assert_eq!(entries(&table[..len]), all[..whole], "{len}");
    }
}

#[test]
fn a_damaged_magic_number_and_block_lose_only_that_block() {
    let mut table = table();
    let all = entries(&table);
    *table.last_mut().unwrap() ^= 1;
    assert_eq!(entries(&table), all);
    table[10] ^= 1;
    let found = entries(&table);
    assert!(found.len() + 20 > all.len() && found.len() < all.len());
    assert!(all.ends_with(&found));
}
