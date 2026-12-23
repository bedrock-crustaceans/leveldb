//! A command line tool for inspecting and maintaining a database, in the spirit of RocksDB's
//! `ldb`.
//!
//! ```text
//! ldb <db> get <key>
//! ldb <db> put <key> <value>
//! ldb <db> delete <key>
//! ldb <db> scan [--prefix P] [--from K] [--to K] [--reverse] [--limit N]
//! ldb <db> dump
//! ldb <db> compact [--from K] [--to K]
//! ldb <db> repair
//! ldb <db> properties
//! ```
//!
//! Tables compressed with Snappy, zstd, zlib or raw deflate can be read and repaired. New tables
//! are written with Snappy.
//!
//! Keys and values are text. Bytes outside printable ASCII are shown as `\xNN`, and the same
//! escape is accepted in arguments. `dump` writes every entry as a hex key and hex value.
//!
//! Try it with `cargo run -p ldb -- /tmp/demo put hello world` and then
//! `cargo run -p ldb -- /tmp/demo scan`.

use leveldb_tokio::compressor::{RawDeflateCompressor, ZlibCompressor, ZstdCompressor};
use leveldb_tokio::{Compressor, Db, Options, Property, Result, repair};
use std::fmt::Write as _;
use std::num::NonZeroU8;
use std::ops::Bound;
use std::process::ExitCode;

const USAGE: &str = "usage: ldb <db> <command> [args]

commands:
  get <key>
  put <key> <value>
  delete <key>
  scan [--prefix P] [--from K] [--to K] [--reverse] [--limit N]
  dump
  compact [--from K] [--to K]
  repair
  properties";

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: &[String]) -> std::result::Result<(), String> {
    let [path, command, rest @ ..] = args else {
        return Err(USAGE.to_owned());
    };
    let outcome = match command.as_str() {
        "get" => get(path, rest).await,
        "put" => put(path, rest).await,
        "delete" => delete(path, rest).await,
        "scan" => scan(path, rest).await,
        "dump" => dump(path, rest).await,
        "compact" => compact(path, rest).await,
        "repair" => repair_db(path, rest).await,
        "properties" => properties(path, rest).await,
        other => return Err(format!("unknown command {other}\n\n{USAGE}")),
    };
    outcome.map_err(|e| e.to_string())
}

/// Zstd and zlib share id 2, so this tells them apart by the magic number of a zstd frame.
struct ZstdOrZlib;

impl Compressor for ZstdOrZlib {
    fn id(&self) -> NonZeroU8 {
        ZstdCompressor.id()
    }

    fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
        ZstdCompressor.encode(block)
    }

    fn decode(&self, block: &[u8], limit: usize) -> Result<Vec<u8>> {
        if block.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            ZstdCompressor.decode(block, limit)
        } else {
            ZlibCompressor::default().decode(block, limit)
        }
    }
}

fn options() -> Options {
    Options::default()
        .register_compressor(ZstdOrZlib)
        .register_compressor(RawDeflateCompressor::default())
}

async fn open(path: &str, create: bool) -> Result<Db> {
    Db::open(path, options().create_if_missing(create)).await
}

fn usage(line: &str) -> leveldb_tokio::Error {
    leveldb_tokio::Error::new(leveldb_tokio::ErrorKind::InvalidArgument, line)
}

async fn get(path: &str, args: &[String]) -> Result<()> {
    let [key] = args else {
        return Err(usage("usage: get <key>"));
    };
    let db = open(path, false).await?;
    match db.get(unescape(key)).await? {
        Some(value) => println!("{}", escape(&value)),
        None => println!("not found"),
    }
    db.close().await
}

async fn put(path: &str, args: &[String]) -> Result<()> {
    let [key, value] = args else {
        return Err(usage("usage: put <key> <value>"));
    };
    let db = open(path, true).await?;
    db.put(unescape(key), unescape(value)).await?;
    db.close().await
}

async fn delete(path: &str, args: &[String]) -> Result<()> {
    let [key] = args else {
        return Err(usage("usage: delete <key>"));
    };
    let db = open(path, false).await?;
    db.delete(unescape(key)).await?;
    db.close().await
}

#[derive(Default)]
struct ScanArgs {
    prefix: Option<Vec<u8>>,
    from: Option<Vec<u8>>,
    to: Option<Vec<u8>>,
    reverse: bool,
    limit: Option<usize>,
}

fn parse_scan(args: &[String]) -> Result<ScanArgs> {
    let mut parsed = ScanArgs::default();
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .ok_or_else(|| usage(&format!("{name} needs a value")))
        };
        match flag.as_str() {
            "--prefix" => parsed.prefix = Some(unescape(value("--prefix")?)),
            "--from" => parsed.from = Some(unescape(value("--from")?)),
            "--to" => parsed.to = Some(unescape(value("--to")?)),
            "--limit" => {
                let limit = value("--limit")?
                    .parse()
                    .map_err(|_| usage("--limit needs a number"))?;
                parsed.limit = Some(limit);
            }
            "--reverse" => parsed.reverse = true,
            other => return Err(usage(&format!("unknown flag {other}"))),
        }
    }
    if parsed.prefix.is_some() && (parsed.from.is_some() || parsed.to.is_some()) {
        return Err(usage("--prefix cannot be combined with --from or --to"));
    }
    Ok(parsed)
}

async fn scan(path: &str, args: &[String]) -> Result<()> {
    let parsed = parse_scan(args)?;
    let db = open(path, false).await?;
    let mut entries = match (&parsed.prefix, parsed.from, parsed.to) {
        (Some(prefix), _, _) => db.prefix(prefix),
        (None, from, to) => db.range((
            from.map_or(Bound::Unbounded, Bound::Included),
            to.map_or(Bound::Unbounded, Bound::Excluded),
        )),
    };
    if parsed.reverse {
        entries = entries.rev();
    }
    let mut shown = 0;
    while parsed.limit.is_none_or(|limit| shown < limit) {
        let Some(entry) = entries.next().await else {
            break;
        };
        let (key, value) = entry?;
        println!("{} ==> {}", escape(&key), escape(&value));
        shown += 1;
    }
    drop(entries);
    db.close().await
}

async fn dump(path: &str, args: &[String]) -> Result<()> {
    if !args.is_empty() {
        return Err(usage("usage: dump"));
    }
    let db = open(path, false).await?;
    let mut entries = db.iter();
    let mut count = 0_u64;
    while let Some(entry) = entries.next().await {
        let (key, value) = entry?;
        println!("{} {}", hex(&key), hex(&value));
        count += 1;
    }
    eprintln!("{count} entries");
    drop(entries);
    db.close().await
}

async fn compact(path: &str, args: &[String]) -> Result<()> {
    let parsed = parse_scan(args)?;
    let db = open(path, false).await?;
    let before = db.property(Property::Stats).await?;
    let from = parsed.from.map_or(Bound::Unbounded, Bound::Included);
    let to = parsed.to.map_or(Bound::Unbounded, Bound::Included);
    db.compact_range((from, to)).await?;
    println!("before:\n{}", before.unwrap_or_default());
    println!(
        "after:\n{}",
        db.property(Property::Stats).await?.unwrap_or_default()
    );
    db.close().await
}

async fn repair_db(path: &str, args: &[String]) -> Result<()> {
    if !args.is_empty() {
        return Err(usage("usage: repair"));
    }
    repair(path, options()).await?;
    println!("repaired {path}");
    Ok(())
}

async fn properties(path: &str, args: &[String]) -> Result<()> {
    if !args.is_empty() {
        return Err(usage("usage: properties"));
    }
    let db = open(path, false).await?;
    for level in 0..7 {
        if let Some(count) = db.property(Property::NumFilesAtLevel(level)).await? {
            println!("leveldb.num-files-at-level{level} = {count}");
        }
    }
    for property in [
        Property::ApproximateMemoryUsage,
        Property::NumSnapshots,
        Property::NumIterators,
        Property::BlockCache,
        Property::Stats,
        Property::SsTables,
    ] {
        let value = db.property(property).await?.unwrap_or_default();
        let value = value.trim_end();
        let separator = if value.contains('\n') { "\n" } else { " " };
        println!("{property} ={separator}{value}");
    }
    db.close().await
}

fn escape(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for &byte in bytes {
        match byte {
            b'\\' => out.push_str("\\\\"),
            0x20..=0x7e => out.push(char::from(byte)),
            _ => {
                let _ = write!(out, "\\x{byte:02x}");
            }
        }
    }
    out
}

fn unescape(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let escaped = (byte == b'\\')
            .then(|| bytes.get(at + 1..at + 4))
            .flatten()
            .filter(|rest| rest.first() == Some(&b'x'))
            .and_then(|rest| rest.get(1..3))
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 16).ok());
        match escaped {
            Some(value) => {
                out.push(value);
                at += 4;
            }
            None if byte == b'\\' && bytes.get(at + 1) == Some(&b'\\') => {
                out.push(b'\\');
                at += 2;
            }
            None => {
                out.push(byte);
                at += 1;
            }
        }
    }
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}
