use leveldb::engine::FileId as F;
use leveldb::engine::Request;
use leveldb::{Options, ReadOptions, WriteBatch};
use leveldb_fuzz::{Host, Mem, Order, pack};
use std::fs;

fn main() {
    let out = std::env::args().nth(1).unwrap();
    for d in ["table", "log", "edit_batch", "engine", "repair"] {
        fs::create_dir_all(format!("{out}/{d}")).unwrap();
    }
    for (i, c) in [0u8, 1, 2, 3, 4].into_iter().enumerate() {
        for (j, mode) in [0u8, 2, 4, 6].into_iter().enumerate() {
            let mut t = leveldb::fuzzing::build_table(c, 200);
            let mode = if c == 3 { mode | 1 } else { mode };
            t.insert(0, mode);
            fs::write(format!("{out}/table/c{c}_m{j}_{i}"), &t).unwrap();
        }
    }
    let small: &[usize] = &[0, 1, 20, 300];
    let two_blocks: &[usize] = &[100, 40_000, 0, 300];
    for (name, records, chunk) in [("small", small, 0u8), ("two_blocks", two_blocks, 4)] {
        for checked in [0, 1] {
            let mut log = leveldb::fuzzing::seed_log(records);
            log.insert(0, chunk | checked);
            fs::write(format!("{out}/log/{name}_{checked}"), &log).unwrap();
        }
    }
    let mut e = leveldb::fuzzing::seed_edit();
    e.insert(0, 0);
    fs::write(format!("{out}/edit_batch/edit"), &e).unwrap();
    let mut b = leveldb::fuzzing::seed_batch();
    b.insert(0, 1);
    fs::write(format!("{out}/edit_batch/batch"), &b).unwrap();

    for (name, comp, bloom) in [
        ("snappy", 1u8, true),
        ("zstd", 2, false),
        ("raw", 4, true),
        ("none", 0, false),
    ] {
        let mut o = Options::default()
            .create_if_missing(true)
            .write_buffer_size(64 * 1024)
            .block_size(512);
        o = match comp {
            1 => o.compressor(leveldb::compressor::SnappyCompressor),
            2 => o.compressor(leveldb::compressor::ZstdCompressor),
            4 => o.compressor(leveldb::compressor::RawDeflateCompressor::new(6)),
            _ => o.no_compression(),
        };
        if bloom {
            o = o.bloom_filter(10);
        }
        let mut host = Host::start(Mem::strict(), o, Order::Forward);
        let mut b = WriteBatch::new();
        for i in 0..300 {
            b.put(
                format!("key{i:05}").as_bytes(),
                format!("value-{i}-{}", "y".repeat(i % 40)).as_bytes(),
            );
        }
        host.try_call(Request::Write {
            batch: b,
            sync: true,
        })
        .unwrap()
        .unwrap();
        host.try_call(Request::Flush).unwrap().unwrap();
        let mut b = WriteBatch::new();
        for i in 300..320 {
            b.put(format!("key{i:05}").as_bytes(), b"tail");
        }
        b.delete(b"key00003");
        host.try_call(Request::Write {
            batch: b,
            sync: true,
        })
        .unwrap()
        .unwrap();
        let _ = host.try_call(Request::get(b"key00001", None, ReadOptions::default()));
        let files = host.mem.files.clone();
        let mut manifest = (0, vec![]);
        let mut log = (0, vec![]);
        let mut table = (0, vec![]);
        let mut current = vec![];
        for (id, bytes) in files {
            match id {
                F::Manifest(n) if n.get() >= manifest.0 => manifest = (n.get(), bytes),
                F::Log(n) if n.get() >= log.0 => log = (n.get(), bytes),
                F::Table(n) if n.get() >= table.0 => table = (n.get(), bytes),
                F::Current => current = bytes,
                _ => {}
            }
        }
        let flags = if bloom { 8 } else { 0 };
        let img = pack(
            flags,
            [manifest.0 as u8, log.0 as u8, table.0 as u8],
            &manifest.1,
            &current,
            &log.1,
            &table.1,
        );
        fs::write(format!("{out}/engine/{name}"), &img).unwrap();
        for extra in [0x24u8, 0x3d, 0x3a, 0x2b] {
            let mut variant = img.clone();
            variant.push(extra);
            fs::write(format!("{out}/engine/{name}_x{extra:02x}"), &variant).unwrap();
        }
        fs::write(format!("{out}/repair/{name}"), &img).unwrap();
        let bare = pack(
            flags,
            [manifest.0 as u8, log.0 as u8, table.0 as u8],
            &[],
            &[],
            &log.1,
            &table.1,
        );
        fs::write(format!("{out}/repair/{name}_no_manifest"), &bare).unwrap();
        let mut damaged = table.1.clone();
        let middle = damaged.len() / 2;
        damaged.truncate(middle);
        let torn = pack(
            flags,
            [manifest.0 as u8, log.0 as u8, table.0 as u8],
            &manifest.1,
            &[],
            &log.1,
            &damaged,
        );
        fs::write(format!("{out}/repair/{name}_torn_table"), &torn).unwrap();
        eprintln!(
            "{name}: m={} l={} t={} sizes {} {} {} {}",
            manifest.0,
            log.0,
            table.0,
            manifest.1.len(),
            current.len(),
            log.1.len(),
            table.1.len()
        );
    }
}
