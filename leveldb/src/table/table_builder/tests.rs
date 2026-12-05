use super::*;
use crate::options;
use crate::table::blockhandle::BlockHandle;
use crate::util::compressor;
use std::fmt::Write as _;

#[test]
fn test_footer() {
    let f = Footer::new(BlockHandle::new(44, 4), BlockHandle::new(55, 5));
    let buf = f.encode();

    let f2 = Footer::decode(&buf).unwrap();
    assert_eq!(f2.meta_index.offset(), 44);
    assert_eq!(f2.meta_index.size(), 4);
    assert_eq!(f2.index.offset(), 55);
    assert_eq!(f2.index.size(), 5);
}

#[test]
fn test_footer_decode_corrupt() {
    assert!(Footer::decode(&[]).is_none());
    assert!(Footer::decode(&[0u8; FULL_FOOTER_LENGTH - 1]).is_none());

    let f = Footer::new(BlockHandle::new(44, 4), BlockHandle::new(55, 5));
    let mut buf = f.encode();
    buf[FULL_FOOTER_LENGTH - 1] ^= 0xff;
    assert!(Footer::decode(&buf).is_none());
}

#[test]
fn test_table_builder() {
    let mut d = Vec::with_capacity(512);
    let mut opt = options::for_test();
    opt.block_restart_interval = 3;
    opt.compressor = Some(compressor::SnappyCompressor::ID);
    let mut b = TableBuilder::new_raw(opt, &mut d);

    let data = [
        ("abc", "def"),
        ("abe", "dee"),
        ("bcd", "asa"),
        ("dcc", "a00"),
    ];
    let data2 = [
        ("abd", "def"),
        ("abf", "dee"),
        ("ccd", "asa"),
        ("dcd", "a00"),
    ];

    for i in 0..data.len() {
        b.add(data[i].0.as_bytes(), data[i].1.as_bytes()).unwrap();
        b.add(data2[i].0.as_bytes(), data2[i].1.as_bytes()).unwrap();
    }

    let estimate = b.size_estimate();

    assert_eq!(143, estimate);

    let actual = b.finish().unwrap();
    assert_eq!(219, actual);
}

fn flushed_blocks<W: Write>(b: &TableBuilder<W>) -> usize {
    b.index_block.entries()
}

#[test]
fn test_table_builder_flushes_at_block_size() {
    let mut opt = options::for_test();
    opt.compressor = None;
    opt.block_size = 12;
    let mut d = Vec::new();
    let mut b = TableBuilder::new_raw(opt, &mut d);
    for k in [b"a", b"b", b"c"] {
        b.add(k, b"").unwrap();
    }
    assert_eq!(flushed_blocks(&b), 2);
}

#[test]
fn test_table_builder_never_flushes_an_empty_block() {
    let mut opt = options::for_test();
    opt.block_size = 1;
    let mut d = Vec::new();
    let mut b = TableBuilder::new_raw(opt, &mut d);
    for k in [b"a", b"b", b"c"] {
        b.add(k, b"").unwrap();
    }
    assert_eq!(flushed_blocks(&b), 2);
    assert_eq!(b.data_block.entries(), 1);
}

struct ShortWriter(Vec<u8>);
impl Write for ShortWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = buf.len().min(7);
        self.0.extend_from_slice(&buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn test_table_builder_writes_whole_footer_on_short_writes() {
    let mut w = ShortWriter(Vec::new());
    let mut b = TableBuilder::new_raw(options::for_test(), &mut w);
    b.add(b"abc", b"def").unwrap();
    let size = b.finish().unwrap();

    assert_eq!(size, w.0.len());
    assert!(Footer::decode(&w.0[size - FULL_FOOTER_LENGTH..]).is_some());
}

struct FailOnceWriter {
    failed: bool,
    written: Vec<u8>,
}
impl Write for FailOnceWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if !self.failed {
            self.failed = true;
            return Err(std::io::Error::other("injected write failure"));
        }
        self.written.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn test_table_builder_reports_write_error_on_later_calls() {
    let mut opt = options::for_test();
    opt.block_size = 1;
    let mut w = FailOnceWriter {
        failed: false,
        written: Vec::new(),
    };
    let mut b = TableBuilder::new_raw(opt, &mut w);
    b.add(b"a", b"").unwrap();
    let first = b.add(b"b", b"").unwrap_err();
    assert_eq!(first.kind(), ErrorKind::Io);

    assert_eq!(b.add(b"c", b"").unwrap_err(), first);
    let _ = b.size_estimate();
    assert_eq!(b.finish().unwrap_err(), first);
    assert_eq!(w.written.len(), 0);
}

#[test]
fn test_table_builder_golden_bytes() {
    let mut opt = options::for_test();
    opt.block_size = 64;
    opt.block_restart_interval = 2;
    opt.compressor = Some(compressor::SnappyCompressor::ID);
    let mut d = Vec::new();
    let mut b = TableBuilder::new_raw(opt, &mut d);
    let mut state = 1u32;
    let mut next_byte = move || {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        state.to_le_bytes()[2]
    };
    for i in 0..12u8 {
        let key = format!("key{:03}", i * 7);
        let val: Vec<u8> = if i % 4 < 2 {
            vec![b'a' + i; 40]
        } else {
            (0..40).map(|_| next_byte()).collect()
        };
        b.add(key.as_bytes(), &val).unwrap();
    }
    let size = b.finish().unwrap();
    assert_eq!(size, d.len());

    let hex = d.iter().fold(String::new(), |mut hex, b| {
        write!(hex, "{b:02x}").unwrap();
        hex
    });
    assert_eq!(hex, GOLDEN_TABLE_HEX);
}

const GOLDEN_TABLE_HEX: &str = "\
    65240006286b6579303030619a01001005012837629a01001c000000000100000001b17801920006\
    286b6579303134c67e816b4bfbe2fb54f6bddf7c1ce18701bf31de56720f4767668759aa883c59ea\
    56137bd285a1d804022832313c54552f37ae655bda027998cce31a768e5fd9998f1f3f36ee43784d\
    0dfabea6dae4868edc296d4e000000000100000000a90a4bbb66240006286b6579303238659a0100\
    140402283335669a01001c000000000100000001f162ffa90006286b6579303432ff56e17020fb8f\
    b1580590c509dc53cdaa3b489952d3529d069feab5c206139849b2011eac328831050128399c5246\
    9571368f57f6391d16fa8874f5987c175c41bb6d718e0f7059c7011b2f333d91c01da50d0d000000\
    000100000000e366e6c766240006286b6579303536699a01001404022836336a9a01001c00000000\
    0100000001188c88810006286b6579303730ab338d7e5e8f3ee66874a63ab1c39311a864c7dbcae0\
    60e1f3bf090067a2e325a0213187d562c5a8050128374f7e2e096b949fb06da99e5a0b467080b6cf\
    470ca6a52ad8acfba0ebb779247223924880c5a6a785000000000100000000e19f131320aa22db52\
    3d5d07204cf8f72854250600000000100000000b009a557a9e00220366696c7465722e6c6576656c\
    64622e4275696c74696e426c6f6f6d46696c74657232b3031900000000010000000052a0db380006\
    026b657930303700210006026b657930323226660006036b65793033359101220006036b65793034\
    39b801650006036b6579303633a202220001036cc90265000000000b00000016000000220000002e\
    0000003a0000000600000000ab030360d1033086045d000000000000000000000000000000000000\
    0000000000000000000000000000000057fb808b247547db";

#[test]
fn test_bad_input() {
    let mut d = Vec::with_capacity(512);
    let mut opt = options::for_test();
    opt.block_restart_interval = 3;
    let mut b = TableBuilder::new_raw(opt, &mut d);

    b.add(b"abc", b"def").unwrap();
    let result = b.add(b"abc", b"dee");
    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err().kind(),
        crate::util::error::ErrorKind::InvalidArgument
    );
}
