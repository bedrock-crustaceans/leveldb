use super::*;
use crate::table::blockhandle::BlockHandle;
use crate::util::error::ErrorKind as Kind;
use crate::{options, util::compressor};
use std::fmt::Write as _;
use std::io;

fn sample_footer() -> Footer {
    Footer::new(BlockHandle::new(301, 17), BlockHandle::new(902, 33))
}

fn closed_blocks<W: Write>(builder: &TableBuilder<W>) -> usize {
    builder.index_block.entries()
}

#[test]
fn footer_roundtrips_both_handles() {
    let decoded = Footer::decode(&sample_footer().encode()).expect("footer should decode");
    let seen = [
        (decoded.meta_index.offset(), decoded.meta_index.size()),
        (decoded.index.offset(), decoded.index.size()),
    ];
    assert_eq!(seen, [(301, 17), (902, 33)]);
}

#[test]
fn footer_decode_rejects_bad_input() {
    let mut last_byte_flipped = sample_footer().encode();
    last_byte_flipped[FULL_FOOTER_LENGTH - 1] ^= 0xff;
    let short = [0u8; FULL_FOOTER_LENGTH - 1];

    let inputs: [(&str, &[u8]); 3] = [
        ("empty", &[]),
        ("one byte short", &short),
        ("bad magic", &last_byte_flipped),
    ];
    for (label, input) in inputs {
        assert!(Footer::decode(input).is_none(), "{label}");
    }
}

#[test]
fn estimate_and_final_size_with_snappy() {
    let mut sink = Vec::with_capacity(512);
    let mut cfg = options::for_test();
    cfg.block_restart_interval = 3;
    cfg.compressor = Some(compressor::SnappyCompressor::ID);
    let mut builder = TableBuilder::new_raw(cfg, &mut sink);

    let low = [
        ("mno", "uvw"),
        ("mpq", "rst"),
        ("nop", "xyz"),
        ("qrs", "123"),
    ];
    let high = [
        ("mnp", "uvw"),
        ("mpr", "rst"),
        ("noq", "xyz"),
        ("qrt", "123"),
    ];
    for (a, b) in low.iter().zip(high.iter()) {
        for (k, v) in [a, b] {
            builder.add(k.as_bytes(), v.as_bytes()).unwrap();
        }
    }

    assert_eq!(builder.size_estimate(), 142);
    assert_eq!(builder.finish().unwrap(), 230);
}

#[test]
fn block_boundaries_follow_block_size() {
    let cases = [
        ("twelve byte blocks", 12, None, 2, None),
        (
            "one byte blocks",
            1,
            options::for_test().compressor,
            2,
            Some(1),
        ),
    ];
    for (label, block_size, compressor, flushed, pending) in cases {
        let mut cfg = options::for_test();
        cfg.block_size = block_size;
        cfg.compressor = compressor;
        let mut sink = Vec::new();
        let mut builder = TableBuilder::new_raw(cfg, &mut sink);
        for key in [b"p", b"q", b"r"] {
            builder.add(key, b"").unwrap();
        }
        assert_eq!(closed_blocks(&builder), flushed, "{label}");
        if let Some(open_entries) = pending {
            assert_eq!(builder.data_block.entries(), open_entries, "{label}");
        }
    }
}

struct Dribble(Vec<u8>);

impl Write for Dribble {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let take = data.len().min(5);
        self.0.extend_from_slice(&data[..take]);
        Ok(take)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn partial_writes_still_produce_a_complete_footer() {
    let mut sink = Dribble(Vec::new());
    let mut builder = TableBuilder::new_raw(options::for_test(), &mut sink);
    builder.add(b"key", b"value").unwrap();
    let total = builder.finish().unwrap();

    assert_eq!(sink.0.len(), total);
    assert!(Footer::decode(&sink.0[total - FULL_FOOTER_LENGTH..]).is_some());
}

struct BrokenFirstWrite {
    tripped: bool,
    accepted: Vec<u8>,
}

impl Write for BrokenFirstWrite {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if !self.tripped {
            self.tripped = true;
            return Err(io::Error::other("injected write failure"));
        }
        self.accepted.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn first_io_error_is_sticky() {
    let mut cfg = options::for_test();
    cfg.block_size = 1;
    let mut sink = BrokenFirstWrite {
        tripped: false,
        accepted: Vec::new(),
    };
    let mut builder = TableBuilder::new_raw(cfg, &mut sink);
    builder.add(b"x", b"").unwrap();
    let original = builder.add(b"y", b"").unwrap_err();
    assert_eq!(original.kind(), Kind::Io);

    assert_eq!(builder.add(b"z", b"").unwrap_err(), original);
    builder.size_estimate();
    assert_eq!(builder.finish().unwrap_err(), original);
    assert_eq!(sink.accepted.len(), 0);
}

fn golden_entries() -> Vec<(String, Vec<u8>)> {
    let mut lcg = 1u32;
    let mut noise = move || {
        lcg = lcg.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        lcg.to_le_bytes()[2]
    };
    (0..12u8)
        .map(|i| {
            let value = if i % 4 < 2 {
                vec![b'a'.wrapping_add(i); 40]
            } else {
                (0..40).map(|_| noise()).collect()
            };
            (format!("key{:03}", i * 7), value)
        })
        .collect()
}

#[test]
fn golden_bytes_are_stable() {
    let mut cfg = options::for_test();
    cfg.block_size = 64;
    cfg.block_restart_interval = 2;
    cfg.compressor = Some(compressor::SnappyCompressor::ID);
    let mut out = Vec::new();
    let mut builder = TableBuilder::new_raw(cfg, &mut out);
    for (k, v) in golden_entries() {
        builder.add(k.as_bytes(), &v).unwrap();
    }
    let total = builder.finish().unwrap();
    assert_eq!(total, out.len());

    let mut rendered = String::with_capacity(out.len() * 2);
    for byte in &out {
        write!(rendered, "{byte:02x}").unwrap();
    }
    assert_eq!(rendered, GOLDEN_TABLE_HEX);
}

const GOLDEN_TABLE_HEX: &str = concat!(
    "65240006286b6579303030619a01001005012837629a01001c00000000010000",
    "0001b17801920006286b6579303134c67e816b4bfbe2fb54f6bddf7c1ce18701",
    "bf31de56720f4767668759aa883c59ea56137bd285a1d804022832313c54552f",
    "37ae655bda027998cce31a768e5fd9998f1f3f36ee43784d0dfabea6dae4868e",
    "dc296d4e000000000100000000a90a4bbb66240006286b6579303238659a0100",
    "140402283335669a01001c000000000100000001f162ffa90006286b65793034",
    "32ff56e17020fb8fb1580590c509dc53cdaa3b489952d3529d069feab5c20613",
    "9849b2011eac328831050128399c52469571368f57f6391d16fa8874f5987c17",
    "5c41bb6d718e0f7059c7011b2f333d91c01da50d0d000000000100000000e366",
    "e6c766240006286b6579303536699a01001404022836336a9a01001c00000000",
    "0100000001188c88810006286b6579303730ab338d7e5e8f3ee66874a63ab1c3",
    "9311a864c7dbcae060e1f3bf090067a2e325a0213187d562c5a8050128374f7e",
    "2e096b949fb06da99e5a0b467080b6cf470ca6a52ad8acfba0ebb77924722392",
    "4880c5a6a785000000000100000000e19f131320aa22db523d5d07204cf8f728",
    "54250600000000100000000b009a557a9e00220366696c7465722e6c6576656c",
    "64622e4275696c74696e426c6f6f6d46696c74657232b3031900000000010000",
    "000052a0db380006026b657930303700210006026b657930323226660006036b",
    "65793033359101220006036b6579303439b801650006036b6579303633a20222",
    "0001036cc90265000000000b00000016000000220000002e0000003a00000006",
    "00000000ab030360d1033086045d000000000000000000000000000000000000",
    "0000000000000000000000000000000057fb808b247547db",
);

#[test]
fn duplicate_key_is_an_invalid_argument() {
    let mut sink = Vec::new();
    let mut cfg = options::for_test();
    cfg.block_restart_interval = 3;
    let mut builder = TableBuilder::new_raw(cfg, &mut sink);

    builder.add(b"dup", b"one").unwrap();
    let err = builder.add(b"dup", b"two").unwrap_err();
    assert_eq!(err.kind(), Kind::InvalidArgument);
}
