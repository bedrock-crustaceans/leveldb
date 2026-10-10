use std::cmp::Ordering;

use crate::options::Options;
use crate::table::block::BlockContents;
use crate::util::error::{Result, StatusCode, err};

use integer_encoding::{FixedIntWriter, VarIntWriter};
use std::sync::Arc;

/// `BlockBuilder` contains functionality for building a block consisting of consecutive key-value
/// entries.
pub struct BlockBuilder {
    opt: Options,
    buffer: Vec<u8>,
    /// Offsets of the restart points in `buffer`; `finish` encodes them as u32s.
    restarts: Vec<usize>,

    last_key: Vec<u8>,
    restart_counter: usize,
    counter: usize,
}

impl BlockBuilder {
    pub fn new(o: Options) -> BlockBuilder {
        let mut restarts = vec![0];
        restarts.reserve(1023);

        BlockBuilder {
            buffer: Vec::with_capacity(o.block_size),
            opt: o,
            restarts,
            last_key: Vec::new(),
            restart_counter: 0,
            counter: 0,
        }
    }

    pub fn entries(&self) -> usize {
        self.counter
    }

    pub fn last_key(&self) -> &[u8] {
        &self.last_key
    }

    pub fn size_estimate(&self) -> usize {
        self.buffer.len() + 4 * self.restarts.len() + 4
    }

    #[cfg(test)]
    pub fn reset(&mut self) {
        self.buffer.clear();
        self.restarts.clear();
        self.restarts.push(0);
        self.last_key.clear();
        self.restart_counter = 0;
        self.counter = 0;
    }

    pub fn add(&mut self, key: &[u8], val: &[u8]) {
        assert!(self.restart_counter <= self.opt.block_restart_interval);
        // Keys must be added in strictly increasing order. This is an internal invariant (the DB
        // always feeds keys in sorted order); an out-of-order key is a programming bug, not corrupt
        // external data, so a debug_assert! catches misuse in debug/test builds without panicking
        // in release.
        debug_assert!(
            self.buffer.is_empty()
                || self.opt.cmp.cmp(self.last_key.as_slice(), key) == Ordering::Less,
            "keys must be added in strictly increasing order"
        );

        let mut shared = 0;

        if self.restart_counter < self.opt.block_restart_interval {
            let smallest = if self.last_key.len() < key.len() {
                self.last_key.len()
            } else {
                key.len()
            };

            while shared < smallest && self.last_key[shared] == key[shared] {
                shared += 1;
            }
        } else {
            self.restarts.push(self.buffer.len());
            self.last_key.clear();
            self.restart_counter = 0;
        }

        let non_shared = key.len() - shared;

        self.buffer
            .write_varint(shared)
            .expect("write to buffer failed");
        self.buffer
            .write_varint(non_shared)
            .expect("write to buffer failed");
        self.buffer
            .write_varint(val.len())
            .expect("write to buffer failed");
        self.buffer.extend_from_slice(&key[shared..]);
        self.buffer.extend_from_slice(val);

        // Update key
        self.last_key.resize(shared, 0);
        self.last_key.extend_from_slice(&key[shared..]);

        self.restart_counter += 1;
        self.counter += 1;
    }

    /// Appends the restart array to the entries and returns the finished block.
    ///
    /// Fails with `InvalidArgument` if a restart point lies 4 GiB or more into the block, which
    /// the block format's u32 restart offsets cannot address.
    pub fn finish(mut self) -> Result<BlockContents> {
        let too_large = || {
            err(
                StatusCode::InvalidArgument,
                "block too large: its restart points must lie within its first 4 GiB",
            )
        };
        self.buffer.reserve(self.restarts.len() * 4 + 4);

        // 1. Append RESTARTS
        for &r in &self.restarts {
            let Ok(r) = u32::try_from(r) else {
                return too_large();
            };
            self.buffer
                .write_fixedint(r)
                .expect("write to buffer failed");
        }

        // 2. Append N_RESTARTS. Each entry takes at least 3 bytes, so with every restart offset
        // below 4 GiB, their count is, too.
        let Ok(num_restarts) = u32::try_from(self.restarts.len()) else {
            return too_large();
        };
        self.buffer
            .write_fixedint(num_restarts)
            .expect("write to buffer failed");

        // done
        Ok(Arc::new(self.buffer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use crate::table::block::Block;
    use crate::util::types::LdbIterator;

    fn get_data() -> Vec<(&'static [u8], &'static [u8])> {
        vec![
            ("key1".as_bytes(), "value1".as_bytes()),
            (
                "loooooooooooooooooooooooooooooooooongerkey1".as_bytes(),
                "shrtvl1".as_bytes(),
            ),
            ("medium length key 1".as_bytes(), "some value 2".as_bytes()),
            ("prefix_key1".as_bytes(), "value".as_bytes()),
            ("prefix_key2".as_bytes(), "value".as_bytes()),
            ("prefix_key3".as_bytes(), "value".as_bytes()),
        ]
    }

    #[test]
    fn test_block_builder_sanity() {
        let mut o = options::for_test();
        o.block_restart_interval = 3;
        let mut builder = BlockBuilder::new(o);
        let d = get_data();

        for &(k, v) in &d {
            builder.add(k, v);
            assert!(builder.restart_counter <= 3);
            assert_eq!(builder.last_key(), k);
        }

        assert_eq!(149, builder.size_estimate());
        assert_eq!(d.len(), builder.entries());

        let block = builder.finish().unwrap();
        assert_eq!(block.len(), 149);
    }

    #[test]
    fn test_block_builder_reset() {
        let mut o = options::for_test();
        o.block_restart_interval = 3;
        let mut builder = BlockBuilder::new(o);
        let d = get_data();

        for &(k, v) in &d {
            builder.add(k, v);
            assert!(builder.restart_counter <= 3);
            assert_eq!(builder.last_key(), k);
        }

        assert_eq!(d.len(), builder.entries());
        builder.reset();
        assert_eq!(0, builder.entries());
        // An empty builder holds restart point 0 plus the restart count.
        assert_eq!(8, builder.size_estimate());
    }

    #[test]
    fn test_block_builder_reuse_after_reset() {
        let o = options::for_test();
        let mut builder = BlockBuilder::new(o.clone());
        builder.add(b"a", b"1");
        builder.reset();
        builder.add(b"x", b"1");
        builder.add(b"y", b"2");

        // Without restart point 0 the block's restart array is wrong and the block unreadable.
        let block = Block::new(o.cmp, builder.finish().unwrap()).unwrap();
        let mut it = block.iter();
        it.seek(b"y");
        assert_eq!(it.current(), Some((b"y".to_vec(), b"2".to_vec())));
        it.seek_to_last();
        assert_eq!(it.current(), Some((b"y".to_vec(), b"2".to_vec())));
    }

    #[test]
    #[should_panic(expected = "keys must be added in strictly increasing order")]
    #[cfg(debug_assertions)]
    fn test_block_builder_panics() {
        let mut d = get_data();
        // Identical key as d[3].
        d[4].0 = b"prefix_key1";

        let mut builder = BlockBuilder::new(options::for_test());
        for &(k, v) in &d {
            builder.add(k, v);
            assert_eq!(k, builder.last_key());
        }
    }
    // Additional test coverage is provided by tests in block.rs.
}
