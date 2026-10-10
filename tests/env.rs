//! Ports of upstream C++ LevelDB `util/env_test.cc` and `helpers/memenv/memenv_test.cc`.
//!
//! Where a case only uses the `Env` interface it runs against both `MemEnv` and `PosixDiskEnv`
//! (in a fresh temporary directory), so the two backends are held to the same contract.
//!
//! Not ported:
//!   * `env_test.cc` `RunImmediately`, `RunMany` and `StartThread` exercise `Env::Schedule` and
//!     `Env::StartThread`, which our `Env` does not have.
//!   * `memenv_test.cc` Locks, Misc, `LargeWrite` and `OverwriteOpenFile` are ported in
//!     `src/env/mem_env.rs` (`test_memenv_all`, `test_memenv_sync_noop`,
//!     `test_cpp_port_memenv_large_write`, `test_cpp_port_memenv_overwrite_open_file`).
//!
//! One deliberate difference: reading a `RandomAccess` file past its end returns `Ok(0)` from
//! both backends, where the C++ memenv returns an error (`read_at_end_of_file`). The final
//! `RemoveDir` of memenv Basics is split out as `rmdir_after_mkdir`, ignored until `MemEnv`
//! supports it.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

#[cfg(feature = "fs")]
use rusty_leveldb::PosixDiskEnv;
use rusty_leveldb::env::Env;
use rusty_leveldb::{DB, MemEnv, Options, StatusCode};

/// Runs `f` against a fresh `MemEnv` and, with the `fs` feature, a `PosixDiskEnv`, each with an
/// empty directory to work in. `f` gets a label for assertion messages.
// `test` only names the disk directory.
#[cfg_attr(not(feature = "fs"), allow(unused_variables))]
fn for_each_env(test: &str, f: impl Fn(&str, &dyn Env, &Path)) {
    f("mem", &MemEnv::new(), Path::new("/dir"));

    #[cfg(feature = "fs")]
    disk_env_run(test, &f);
}

/// The `PosixDiskEnv` half of [`for_each_env`], in a fresh temporary directory.
#[cfg(feature = "fs")]
fn disk_env_run(test: &str, f: &impl Fn(&str, &dyn Env, &Path)) {
    let dir =
        std::env::temp_dir().join(format!("rusty-leveldb-env-{}-{}", test, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    f("disk", &PosixDiskEnv::new(), &dir);
    let _ = std::fs::remove_dir_all(&dir);
}

fn write_file(env: &dyn Env, path: &Path, contents: &[u8]) {
    let mut f = env.open_writable_file(path).unwrap();
    f.write_all(contents).unwrap();
    f.flush().unwrap();
}

fn read_file(env: &dyn Env, path: &Path) -> Vec<u8> {
    let mut contents = vec![];
    env.open_sequential_file(path)
        .unwrap()
        .read_to_end(&mut contents)
        .unwrap();
    contents
}

/// A small deterministic PRNG with the C++ `Random::Skewed` distribution.
struct Rnd(u64);

impl Rnd {
    fn uniform(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) as usize) % n
    }

    /// A length in `[0, 2^max_log)`, exponentially biased towards small values.
    fn skewed(&mut self, max_log: usize) -> usize {
        let bits = self.uniform(max_log + 1);
        self.uniform(1 << bits)
    }
}

// --- env_test.cc ------------------------------------------------------------------------------

/// Scaled down from 10 MiB to 1 MiB.
#[test]
fn read_write() {
    const DATA_SIZE: usize = 1 << 20;
    for_each_env("read_write", |label, env, dir| {
        let mut rnd = Rnd(301);
        let path = dir.join("open_on_read.txt");

        // Fill a file with data generated via a sequence of randomly sized writes.
        let mut data = vec![];
        let mut f = env.open_writable_file(&path).unwrap();
        while data.len() < DATA_SIZE {
            let len = rnd.skewed(18);
            let chunk: Vec<u8> = (0..len)
                .map(|_| u8::try_from(rnd.uniform(256)).unwrap())
                .collect();
            f.write_all(&chunk).unwrap();
            data.extend_from_slice(&chunk);
            if rnd.uniform(10) == 0 {
                f.flush().unwrap();
            }
        }
        f.sync().unwrap();
        drop(f);

        // Read all data using a sequence of randomly sized reads.
        let mut seq = env.open_sequential_file(&path).unwrap();
        let mut read_result = vec![];
        while read_result.len() < data.len() {
            let len = rnd.skewed(18).min(data.len() - read_result.len());
            let mut scratch = vec![0; len];
            let n = seq.read(&mut scratch).unwrap();
            if len > 0 {
                assert!(n > 0, "{label}");
            }
            read_result.extend_from_slice(&scratch[..n]);
        }
        assert!(read_result == data, "{label}");
    });
}

#[test]
fn open_non_existent_file() {
    for_each_env("open_non_existent", |label, env, dir| {
        let path = dir.join("non_existent_file");
        assert!(!env.exists(&path).unwrap(), "{label}");
        let e = env.open_random_access_file(&path).err().unwrap();
        assert_eq!(e.code, StatusCode::NotFound, "{label}");
        let e = env.open_sequential_file(&path).err().unwrap();
        assert_eq!(e.code, StatusCode::NotFound, "{label}");
    });
}

#[test]
fn reopen_writable_file() {
    for_each_env("reopen_writable", |label, env, dir| {
        let path = dir.join("reopen_writable_file.txt");
        write_file(env, &path, b"hello world!");
        write_file(env, &path, b"42");
        assert_eq!(read_file(env, &path), b"42", "{label}");
    });
}

#[test]
fn reopen_appendable_file() {
    for_each_env("reopen_appendable", |label, env, dir| {
        let path = dir.join("reopen_appendable_file.txt");
        let mut f = env.open_appendable_file(&path).unwrap();
        f.write_all(b"hello world!").unwrap();
        drop(f);
        let mut f = env.open_appendable_file(&path).unwrap();
        f.write_all(b"42").unwrap();
        drop(f);
        assert_eq!(read_file(env, &path), b"hello world!42", "{label}");
    });
}

// --- memenv_test.cc ---------------------------------------------------------------------------

#[test]
fn basics() {
    for_each_env("basics", |label, env, dir| {
        let _ = env.mkdir(dir);
        let (f, g) = (dir.join("f"), dir.join("g"));
        let non_existent = dir.join("non_existent");

        // Check that the directory is empty.
        assert!(!env.exists(&non_existent).unwrap(), "{label}");
        assert!(env.size_of(&non_existent).is_err(), "{label}");
        assert!(env.children(dir).unwrap().is_empty(), "{label}");

        // Create a file.
        let w = env.open_writable_file(&f).unwrap();
        assert_eq!(env.size_of(&f).unwrap(), 0, "{label}");
        drop(w);

        // Check that the file exists.
        assert!(env.exists(&f).unwrap(), "{label}");
        assert_eq!(env.size_of(&f).unwrap(), 0, "{label}");
        assert_eq!(env.children(dir).unwrap(), [PathBuf::from("f")], "{label}");

        // Write to the file.
        write_file(env, &f, b"abc");

        // Check that append works.
        let mut w = env.open_appendable_file(&f).unwrap();
        assert_eq!(env.size_of(&f).unwrap(), 3, "{label}");
        w.write_all(b"hello").unwrap();
        w.flush().unwrap();
        drop(w);

        // Check for expected size.
        assert_eq!(env.size_of(&f).unwrap(), 8, "{label}");

        // Check that renaming works.
        assert!(env.rename(&non_existent, &g).is_err(), "{label}");
        env.rename(&f, &g).unwrap();
        assert!(!env.exists(&f).unwrap(), "{label}");
        assert!(env.exists(&g).unwrap(), "{label}");
        assert_eq!(env.size_of(&g).unwrap(), 8, "{label}");

        // Check that opening non-existent file fails.
        assert!(env.open_sequential_file(&non_existent).is_err(), "{label}");
        assert!(
            env.open_random_access_file(&non_existent).is_err(),
            "{label}"
        );

        // Check that deleting works.
        assert!(env.delete(&non_existent).is_err(), "{label}");
        env.delete(&g).unwrap();
        assert!(!env.exists(&g).unwrap(), "{label}");
        assert!(env.children(dir).unwrap().is_empty(), "{label}");
        // The final RemoveDir is `rmdir_after_mkdir`.
    });
}

/// The end of `memenv_test.cc` Basics: removing the directory it created and emptied.
#[test]
fn rmdir_after_mkdir() {
    for_each_env("rmdir_after_mkdir", |label, env, dir| {
        let _ = env.mkdir(dir);
        let f = dir.join("f");
        write_file(env, &f, b"x");
        env.delete(&f).unwrap();
        env.rmdir(dir)
            .unwrap_or_else(|e| panic!("{label}: rmdir of an empty dir failed: {e:?}"));
    });
}

#[test]
fn memenv_read_write() {
    for_each_env("memenv_read_write", |label, env, dir| {
        let path = dir.join("f");
        let mut w = env.open_writable_file(&path).unwrap();
        w.write_all(b"hello ").unwrap();
        w.write_all(b"world").unwrap();
        w.flush().unwrap();
        drop(w);

        // Read sequentially.
        let mut seq = env.open_sequential_file(&path).unwrap();
        let mut scratch = [0u8; 100];
        assert_eq!(seq.read(&mut scratch[..5]).unwrap(), 5, "{label}");
        assert_eq!(&scratch[..5], b"hello", "{label}");
        seq.read_exact(&mut [0u8; 1]).unwrap(); // Skip(1).
        let n = seq.read(&mut scratch).unwrap();
        assert_eq!(&scratch[..n], b"world", "{label}");
        // Try reading past EOF.
        assert_eq!(seq.read(&mut scratch).unwrap(), 0, "{label}");
        drop(seq);

        // Random reads.
        let ra = env.open_random_access_file(&path).unwrap();
        assert_eq!(ra.read_at(6, &mut scratch[..5]).unwrap(), 5, "{label}");
        assert_eq!(&scratch[..5], b"world", "{label}");
        assert_eq!(ra.read_at(0, &mut scratch[..5]).unwrap(), 5, "{label}");
        assert_eq!(&scratch[..5], b"hello", "{label}");
        assert_eq!(ra.read_at(10, &mut scratch).unwrap(), 1, "{label}");
        assert_eq!(&scratch[..1], b"d", "{label}");
    });
}

#[test]
fn memenv_db_test() {
    let opts = Options {
        env: std::sync::Arc::new(MemEnv::new()),
        create_if_missing: true,
        ..Options::default()
    };
    let keys: [&[u8]; 3] = [b"aaa", b"bbb", b"ccc"];
    let vals: [&[u8]; 3] = [b"foo", b"bar", b"baz"];

    let db = DB::open("/dir/db", opts).unwrap();
    for (k, v) in keys.iter().zip(vals) {
        db.put(k, v).unwrap();
    }
    for (k, v) in keys.iter().zip(vals) {
        assert_eq!(db.get(k).as_deref(), Some(v));
    }

    let mut iter = db.new_iter().unwrap();
    iter.seek_to_first();
    for (k, v) in keys.iter().zip(vals) {
        assert!(iter.valid());
        assert_eq!(iter.current(), Some((k.to_vec(), v.to_vec())));
        iter.next();
    }
    assert!(!iter.valid());
    drop(iter);

    db.flush().unwrap();
    for (k, v) in keys.iter().zip(vals) {
        assert_eq!(db.get(k).as_deref(), Some(v));
    }
}

// --- not in C++: contracts both backends share --------------------------------------------------

#[test]
fn read_at_end_of_file() {
    for_each_env("read_at_eof", |label, env, dir| {
        let path = dir.join("f");
        write_file(env, &path, b"hello world");
        let ra = env.open_random_access_file(&path).unwrap();
        let mut buf = [0u8; 20];
        assert_eq!(ra.read_at(6, &mut buf).unwrap(), 5, "{label}: short read");
        assert_eq!(ra.read_at(11, &mut buf).unwrap(), 0, "{label}: at EOF");
        assert_eq!(ra.read_at(1000, &mut buf).unwrap(), 0, "{label}: past EOF");
        assert_eq!(ra.read_at(0, &mut buf[..0]).unwrap(), 0, "{label}: empty");
    });
}

#[test]
fn delete_missing_file_is_not_found() {
    for_each_env("delete_missing", |label, env, dir| {
        let e = env.delete(&dir.join("missing")).unwrap_err();
        assert_eq!(e.code, StatusCode::NotFound, "{label}");
    });
}

#[test]
fn mkdir_over_existing_file_is_already_exists() {
    for_each_env("mkdir_over_file", |label, env, dir| {
        let path = dir.join("f");
        write_file(env, &path, b"x");
        let e = env.mkdir(&path).unwrap_err();
        assert_eq!(e.code, StatusCode::AlreadyExists, "{label}: {e}");
    });
}

#[test]
fn rename_replaces_existing_target() {
    for_each_env("rename_replaces", |label, env, dir| {
        let (x, y) = (dir.join("x"), dir.join("y"));
        write_file(env, &x, b"new");
        write_file(env, &y, b"old and longer");
        env.rename(&x, &y).unwrap();
        assert!(!env.exists(&x).unwrap(), "{label}");
        assert_eq!(read_file(env, &y), b"new", "{label}");
    });
}

/// An open reader keeps the file it opened, whatever later happens to the name.
#[test]
fn open_reader_survives_delete_and_rename() {
    for_each_env("reader_survives", |label, env, dir| {
        let (f, g) = (dir.join("f"), dir.join("g"));
        let mut buf = [0u8; 8];

        write_file(env, &f, b"OLD-DATA");
        let ra = env.open_random_access_file(&f).unwrap();
        env.delete(&f).unwrap();
        write_file(env, &f, b"NEW");
        let n = ra.read_at(0, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"OLD-DATA", "{label}: delete and recreate");

        let ra = env.open_random_access_file(&f).unwrap();
        env.rename(&f, &g).unwrap();
        let n = ra.read_at(0, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"NEW", "{label}: rename");
    });
}

#[test]
fn children_are_names_relative_to_dir() {
    for_each_env("children", |label, env, dir| {
        write_file(env, &dir.join("a"), b"");
        write_file(env, &dir.join("b"), b"");
        let mut children = env.children(dir).unwrap();
        children.sort();
        assert_eq!(
            children,
            [PathBuf::from("a"), PathBuf::from("b")],
            "{label}"
        );
    });
}

#[test]
fn logger_writes_lines_and_clock_advances() {
    for_each_env("logger", |label, env, dir| {
        let path = dir.join("LOG");
        let logger = env.new_logger(&path).unwrap();
        logger.log("hello");
        logger.log("world");
        drop(logger);
        let text = String::from_utf8(read_file(env, &path)).unwrap();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{label}: {text}");
        assert!(lines[0].ends_with(" hello"), "{label}: {text}");
        assert!(lines[1].ends_with(" world"), "{label}: {text}");

        let start = env.micros();
        env.sleep_for(std::time::Duration::from_millis(2));
        assert!(env.micros() >= start + 1000, "{label}");
    });
}
