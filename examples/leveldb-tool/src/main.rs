extern crate rusty_leveldb;

use rusty_leveldb::{compressor, CompressorId, Options, DB};

use std::env::args;
use std::io::{self, Write};
use std::iter::FromIterator;

fn get(db: &mut DB, k: &str) {
    match db.get(k.as_bytes()) {
        Some(v) => match String::from_utf8(v) {
            Ok(s) => eprintln!("{k} => {s}"),
            Err(e) => eprintln!("{k} => {:?}", e.into_bytes()),
        },
        None => eprintln!("{k} => <not found>"),
    }
}

fn put(db: &mut DB, k: &str, v: &str) {
    db.put(k.as_bytes(), v.as_bytes()).unwrap();
    db.flush().unwrap();
}

fn delete(db: &mut DB, k: &str) {
    db.delete(k.as_bytes()).unwrap();
    db.flush().unwrap();
}

fn iter(db: &mut DB) {
    let mut it = db.new_iter().unwrap();
    let mut out = io::BufWriter::new(io::stdout());
    while it.next() {
        out.write_all(it.key().unwrap()).unwrap();
        out.write_all(b" => ").unwrap();
        out.write_all(it.value().unwrap()).unwrap();
        out.write_all(b"\n").unwrap();
    }
}

/// Compacts [from; to]; an empty bound leaves that end of the range unbounded.
fn compact(db: &mut DB, from: &str, to: &str) {
    fn bound(k: &str) -> Option<&[u8]> {
        (!k.is_empty()).then_some(k.as_bytes())
    }
    db.compact_range(bound(from), bound(to)).unwrap();
}

fn main() {
    let args = Vec::from_iter(args());

    assert!(
        args.len() >= 2,
        "Usage: {} [get|put/set|delete|iter|compact] [key|from] [val|to]",
        args[0]
    );

    let opt = Options {
        reuse_logs: false,
        reuse_manifest: false,
        compressor: Some(compressor::SnappyCompressor::ID),
        ..Default::default()
    };
    let mut db = DB::open("tooldb", opt).unwrap();

    match args[1].as_str() {
        "get" => {
            assert!(args.len() >= 3, "Usage: {} get key", args[0]);
            get(&mut db, &args[2]);
        }
        "put" | "set" => {
            assert!(args.len() >= 4, "Usage: {} put key val", args[0]);
            put(&mut db, &args[2], &args[3]);
        }
        "delete" => {
            assert!(args.len() >= 3, "Usage: {} delete key", args[0]);
            delete(&mut db, &args[2]);
        }
        "iter" => iter(&mut db),
        "compact" => {
            assert!(args.len() >= 4, "Usage: {} compact from to", args[0]);
            compact(&mut db, &args[2], &args[3]);
        }
        _ => unimplemented!(),
    }
}
