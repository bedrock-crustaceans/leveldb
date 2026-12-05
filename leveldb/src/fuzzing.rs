use crate::WriteBatch;
use crate::compressor::{RawDeflateCompressor, SnappyCompressor, ZlibCompressor, ZstdCompressor};
use crate::log::{LogDecoder, LogWriter, Next};
use crate::options::Options;
use crate::table::table_builder::TableBuilder;
use crate::table::table_reader::Table;
use crate::util::iterator::LdbIterator;
use crate::util::key_types::LookupKey;
use crate::util::types::{FileNum, SequenceNumber};
use crate::versions::edit::VersionEdit;

pub fn table_options(mode: u8) -> Options {
    let mut o = Options::default().no_compression();
    if mode & 1 == 0 {
        o = o.register_compressor(ZstdCompressor);
    } else {
        o = o.register_compressor(ZlibCompressor::new(6));
    }
    o = o.register_compressor(RawDeflateCompressor::new(6));
    o = o.register_compressor(SnappyCompressor);
    o = o.verify_checksums(mode & 2 != 0);
    if mode & 4 != 0 {
        o = o.bloom_filter(10);
    } else {
        o = o.no_filter();
    }
    o
}

pub fn build_table(compressor: u8, entries: usize) -> Vec<u8> {
    let mut o = table_options(if compressor == 2 { 0 } else { 1 }).bloom_filter(10);
    o = o.block_size(256).block_restart_interval(4);
    o = match compressor {
        1 => o.compressor(SnappyCompressor),
        2 => o.compressor(ZstdCompressor),
        3 => o.compressor(ZlibCompressor::new(6)),
        4 => o.compressor(RawDeflateCompressor::new(6)),
        _ => o.no_compression(),
    };
    let mut d = Vec::new();
    let mut b = TableBuilder::new(o, &mut d);
    for i in 0..entries as u64 {
        let k = format!("key{i:05}");
        let ik = LookupKey::new(k.as_bytes(), SequenceNumber::new(i + 1).unwrap())
            .internal_key()
            .as_bytes()
            .to_vec();
        b.add(
            &ik,
            format!("value-{i}-{}", "x".repeat((i % 7) as usize * 9)).as_bytes(),
        )
        .unwrap();
    }
    b.finish_with_dst().unwrap();
    d
}

pub fn table(data: &[u8]) {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    let o = table_options(mode);
    let size = rest.len();
    let Ok(t) = Table::new(
        FileNum::new(1).unwrap(),
        o,
        bytes::Bytes::copy_from_slice(rest),
        size,
    ) else {
        return;
    };
    let mut it = t.iter();
    let mut n = 0usize;
    while it.advance() {
        n += 1;
        assert!(n < 10_000_000, "forward iteration does not end");
    }
    let _ = it.status();
    let mut it = t.verifying_iter();
    while it.advance() {}
    let _ = it.status();
    let mut it = t.salvage_iter();
    while it.advance() {}
    let _ = it.status();
    let mut it = t.iter();
    it.seek_to_last();
    let mut n = 0usize;
    while it.valid() {
        if !it.prev() {
            break;
        }
        n += 1;
        assert!(n < 10_000_000, "backward iteration does not end");
    }
    for i in [0u64, 1, 7, 33, 100, 199, 5000] {
        let k = format!("key{i:05}");
        let ik = LookupKey::new(k.as_bytes(), SequenceNumber::new(1000).unwrap())
            .internal_key()
            .as_bytes()
            .to_vec();
        let mut it = t.iter();
        it.seek(&ik);
        it.prev();
        it.advance();
        let _ = it.status();
        let _ = t.approx_offset_of(&ik);
        if let Ok(Some(h)) = t.locate_block(&ik, &mut Vec::new()) {
            if let Ok(req) = t.plan_block(&h) {
                if let Ok(block) = t.load_block(req, mode & 2 != 0) {
                    let _ = t.get_in_block(&block, &ik, &mut Vec::new(), |k, v| {
                        Some((k.len(), v.len()))
                    });
                }
            }
        }
    }
}

pub fn log(data: &[u8]) {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    let mut dec = LogDecoder::new(mode & 1 != 0);
    let chunk = [1usize, 7, 4096, 32768, 100_000][(mode >> 1) as usize % 5];
    let mut total = 0usize;
    for part in rest.chunks(chunk) {
        dec.feed(part);
        loop {
            match dec.next_record() {
                Next::Record(r) => {
                    total += r.len();
                    assert!(
                        total <= rest.len() * 2 + 64,
                        "decoder produced more bytes than it was fed"
                    );
                }
                Next::NeedMore => break,
                Next::Eof => break,
            }
        }
    }
    dec.finish();
    let mut guard = 0;
    loop {
        guard += 1;
        assert!(guard < 10_000_000, "log decoder does not end");
        match dec.next_record() {
            Next::Record(_) => {}
            Next::NeedMore | Next::Eof => break,
        }
    }
    let _ = dec.take_dropped();
}

pub fn edit(data: &[u8]) {
    if let Ok(e) = VersionEdit::decode_from(data) {
        let enc = e.encode();
        let _ = VersionEdit::decode_from(&enc);
    }
}

pub fn batch(data: &[u8]) {
    if let Ok(b) = WriteBatch::from_bytes(data) {
        let mut n = 0u32;
        for _ in b.iter() {
            n += 1;
        }
        assert_eq!(n, b.count());
    }
}

pub fn seed_log() -> Vec<u8> {
    let mut w = LogWriter::new();
    for i in 0..40usize {
        w.add_record(&vec![i as u8; i * 997]);
    }
    w.take_buffered()
}

pub fn seed_edit() -> Vec<u8> {
    let mut e = VersionEdit::new();
    e.set_comparator_name("leveldb.BytewiseComparator");
    e.set_log_num(FileNum::new(9));
    e.set_next_file(FileNum::new(12).unwrap());
    e.set_last_seq(SequenceNumber::new(77).unwrap());
    e.encode()
}

pub fn seed_batch() -> Vec<u8> {
    let mut b = WriteBatch::new();
    b.put(b"alpha", b"one");
    b.put(b"beta", &[7u8; 300]);
    b.delete(b"alpha");
    b.as_bytes().to_vec()
}

fn raw_block(out: &mut Vec<u8>, payload: &[u8], ctype: u8) -> (u64, u64) {
    let off = out.len() as u64;
    let mut digest = crate::util::crc::digest();
    digest.update(payload);
    digest.update(&[ctype]);
    out.extend_from_slice(payload);
    out.push(ctype);
    out.extend_from_slice(&crate::util::crc::mask_crc(digest.finalize()).to_le_bytes());
    (off, payload.len() as u64)
}

#[derive(Debug)]
pub struct Forge {
    pub data_payload: Vec<u8>,
    pub data_type: u8,
    pub index_handle_override: Option<(u64, u64)>,
    pub footer_index: Option<(u64, u64)>,
    pub footer_meta: Option<(u64, u64)>,
}

pub fn forge_table(f: &Forge) -> Vec<u8> {
    use crate::table::block_builder::BlockBuilder;
    use crate::table::blockhandle::BlockHandle;
    use crate::table::format::Footer;
    let mut out = Vec::new();
    let (doff, dsize) = raw_block(&mut out, &f.data_payload, f.data_type);
    let (ho, hs) = f.index_handle_override.unwrap_or((doff, dsize));
    let mut ib = BlockBuilder::new(
        Options::default()
            .no_compression()
            .block_restart_interval(1),
    );
    let key = LookupKey::new(b"zzzzzzzz", SequenceNumber::new(1).unwrap())
        .internal_key()
        .as_bytes()
        .to_vec();
    let mut enc = [0u8; BlockHandle::MAX_ENCODED_LEN];
    let encoded = BlockHandle::new(ho, hs).encode_to(&mut enc);
    ib.add(&key, encoded);
    let index = ib.finish().unwrap();
    let (ioff, isize_) = raw_block(&mut out, &index, 0);
    let meta = BlockBuilder::new(Options::default().no_compression())
        .finish()
        .unwrap();
    let (moff, msize) = raw_block(&mut out, &meta, 0);
    let (ioff, isize_) = f.footer_index.unwrap_or((ioff, isize_));
    let (moff, msize) = f.footer_meta.unwrap_or((moff, msize));
    let foot = Footer::new(
        BlockHandle::new(moff, msize),
        BlockHandle::new(ioff, isize_),
    )
    .encode();
    out.extend_from_slice(&foot);
    out
}

pub fn forged_block_contents_one_entry() -> Vec<u8> {
    use crate::table::block_builder::BlockBuilder;
    let mut b = BlockBuilder::new(Options::default().no_compression());
    let key = LookupKey::new(b"key00001", SequenceNumber::new(1).unwrap())
        .internal_key()
        .as_bytes()
        .to_vec();
    b.add(&key, b"v");
    b.finish().unwrap().to_vec()
}

pub fn forge_manifest(table: u64, size: usize, log: u64, next_file: u64) -> Vec<u8> {
    forge_manifest_extra(table, size, log, next_file, &[])
}

pub fn forge_manifest_extra(
    table: u64,
    size: usize,
    log: u64,
    next_file: u64,
    extra: &[(u64, usize)],
) -> Vec<u8> {
    use crate::util::key_types::{InternalKeyBuf, ValueType};
    use crate::versions::files::NewFile;
    use crate::versions::level::Level;
    let mut e = VersionEdit::new();
    e.set_comparator_name("leveldb.BytewiseComparator");
    e.set_log_num(FileNum::new(log));
    e.set_next_file(FileNum::new(next_file).unwrap());
    e.set_last_seq(SequenceNumber::new(1000).unwrap());
    e.add_file(
        Level::ZERO,
        NewFile {
            num: FileNum::new(table).unwrap(),
            size,
            smallest: InternalKeyBuf::new(
                &b"key00000"[..],
                SequenceNumber::new(1).unwrap(),
                ValueType::TypeValue,
            ),
            largest: InternalKeyBuf::new(
                &b"zzzzzzzz"[..],
                SequenceNumber::new(1).unwrap(),
                ValueType::TypeValue,
            ),
        },
    );
    for (n, s) in extra {
        e.add_file(
            Level::ZERO,
            NewFile {
                num: FileNum::new(*n).unwrap(),
                size: *s,
                smallest: InternalKeyBuf::new(
                    &b"a"[..],
                    SequenceNumber::new(1).unwrap(),
                    ValueType::TypeValue,
                ),
                largest: InternalKeyBuf::new(
                    &b"b"[..],
                    SequenceNumber::new(1).unwrap(),
                    ValueType::TypeValue,
                ),
            },
        );
    }
    let mut w = LogWriter::new();
    w.add_record(&e.encode());
    w.take_buffered()
}

pub fn log_speed(total: usize, chunk: usize, record: usize) -> (usize, std::time::Duration) {
    let mut w = LogWriter::new();
    let rec = vec![7u8; record];
    for _ in 0..total / record {
        w.add_record(&rec);
    }
    let data = w.take_buffered();
    let start = std::time::Instant::now();
    let mut dec = LogDecoder::new(true);
    let mut n = 0;
    for part in data.chunks(chunk) {
        dec.feed(part);
        while let Next::Record(r) = dec.next_record() {
            n += r.len();
        }
    }
    dec.finish();
    while let Next::Record(r) = dec.next_record() {
        n += r.len();
    }
    (n, start.elapsed())
}

pub fn fixup_log(data: &[u8]) -> Vec<u8> {
    let mut d = LogDecoder::new(false);
    d.feed(data);
    d.finish();
    let mut w = LogWriter::new();
    while let Next::Record(r) = d.next_record() {
        w.add_record(r);
    }
    w.take_buffered()
}
