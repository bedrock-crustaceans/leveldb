mod support;

use leveldb::cursor::Bounds;
use leveldb::engine::{FileId, parse_file_name};
use leveldb::{Options, Result};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use support::{Host, Mem, Order, scan};

type Model = BTreeMap<Vec<u8>, (usize, u64)>;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("cpp")
        .join(name)
}

fn load_dir(name: &str) -> Mem {
    let mut files: HashMap<FileId, Vec<u8>> = HashMap::new();
    for entry in std::fs::read_dir(fixture(name)).unwrap() {
        let entry = entry.unwrap();
        let file_name = entry.file_name();
        let name = file_name.to_str().unwrap();
        let parsed =
            parse_file_name(name).unwrap_or_else(|_| panic!("unexpected fixture file {name}"));
        files.insert(parsed, std::fs::read(entry.path()).unwrap());
    }
    Mem::from_files(files)
}

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn load_model(name: &str) -> Model {
    let text = std::fs::read_to_string(fixture(&format!("{name}.model"))).unwrap();
    text.lines()
        .map(|line| {
            let mut parts = line.split(' ');
            let key = unhex(parts.next().unwrap());
            let len = parts.next().unwrap().parse().unwrap();
            let hash = parts.next().unwrap().parse().unwrap();
            (key, (len, hash))
        })
        .collect()
}

fn fnv(value: &[u8]) -> u64 {
    value.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn options() -> Options {
    let options = Options::default()
        .paranoid_checks(true)
        .verify_checksums(true);
    #[cfg(feature = "zstd")]
    let options = options.register_compressor(leveldb::compressor::ZstdCompressor);
    options
}

fn summarize(entries: Result<Vec<leveldb::cursor::Entry>>) -> Model {
    entries
        .unwrap()
        .into_iter()
        .map(|(key, value)| (key.to_vec(), (value.len(), fnv(&value))))
        .collect()
}

fn check(host: &mut Host, model: &Model) {
    assert_eq!(&summarize(scan(host, &Bounds::all(), None, false)), model);
    assert_eq!(&summarize(scan(host, &Bounds::all(), None, true)), model);
    for (key, (len, hash)) in model.iter().step_by(7) {
        let value = host.get(key).expect("a key of the model");
        assert_eq!((value.len(), fnv(&value)), (*len, *hash));
    }
    assert_eq!(host.get(b"\xff\xff not in the model"), None);
}

fn round_trip(name: &str) {
    let mut model = load_model(name);
    let mut host = Host::open(load_dir(name), options(), Order::Forward);
    check(&mut host, &model);

    for i in 0..300_u32 {
        let key = format!("rust-{i:05}").into_bytes();
        let value = vec![u8::try_from(i % 251).unwrap(); usize::try_from(i).unwrap() * 3];
        host.put(&key, &value).unwrap();
        model.insert(key, (value.len(), fnv(&value)));
    }
    host.close(true).unwrap();
    let mem = host.mem.unlocked();
    let mut host = Host::open(mem, options(), Order::Reverse);
    check(&mut host, &model);
}

#[test]
fn test_reads_and_extends_a_cpp_snappy_database() {
    round_trip("snappy");
}

#[test]
fn test_reads_and_extends_a_cpp_uncompressed_database_with_a_bloom_filter() {
    round_trip("none");
}

#[cfg(feature = "zstd")]
#[test]
fn test_reads_and_extends_a_cpp_zstd_database() {
    round_trip("zstd");
}

#[test]
fn test_recovers_the_logs_of_a_cpp_process_that_exited_without_closing() {
    round_trip("crash");
}
