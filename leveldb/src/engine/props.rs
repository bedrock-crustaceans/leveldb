use crate::engine::core::Core;
use crate::versions::level::Level;

use std::fmt::Write as _;

fn parse_level(digits: &str) -> Option<Level> {
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().and_then(Level::new)
}

#[allow(clippy::cast_precision_loss)]
fn megabytes(bytes: usize) -> f64 {
    bytes as f64 / 1_048_576.0
}

#[allow(clippy::cast_precision_loss)]
fn seconds(micros: u64) -> f64 {
    micros as f64 / 1e6
}

impl Core {
    pub(super) fn property(&self, name: &str) -> Option<String> {
        let name = name.strip_prefix("leveldb.")?;
        if let Some(level) = name.strip_prefix("num-files-at-level") {
            let level = parse_level(level)?;
            return Some(self.versions.current().num_level_files(level).to_string());
        }
        match name {
            "sstables" => Some(self.versions.current().debug_string()),
            "stats" => {
                let version = self.versions.current();
                let mut out = String::from(
                    "                               Compactions\n\
                     Level  Files Size(MB) Time(sec) Read(MB) Write(MB)\n\
                     --------------------------------------------------\n",
                );
                for (level, stats) in self.stats.iter_levels() {
                    let files = version.num_level_files(level);
                    if stats.micros > 0 || files > 0 {
                        let _ = writeln!(
                            out,
                            "{:3} {:8} {:8.0} {:9.0} {:8.0} {:9.0}",
                            level,
                            files,
                            megabytes(version.num_level_bytes(level)),
                            seconds(stats.micros),
                            megabytes(stats.read),
                            megabytes(stats.written),
                        );
                    }
                }
                Some(out)
            }
            "approximate-memory-usage" => {
                let memtables = self.memtables.active.approx_mem_usage()
                    + self
                        .memtables
                        .immutable()
                        .map_or(0, |imm| imm.approx_mem_usage());
                Some((memtables + self.reads.block_usage()).to_string())
            }
            "block-cache" => {
                let stats = self.reads.block_stats;
                let lookups = stats.hits + stats.misses;
                #[allow(clippy::cast_precision_loss)]
                let rate = if lookups == 0 {
                    0.0
                } else {
                    stats.hits as f64 * 100.0 / lookups as f64
                };
                Some(format!(
                    "hits {} misses {} hit-rate {:.1}% hit-bytes {} miss-bytes {} usage {} capacity {}",
                    stats.hits,
                    stats.misses,
                    rate,
                    stats.hit_bytes,
                    stats.miss_bytes,
                    self.reads.block_usage(),
                    self.reads.block_capacity(),
                ))
            }
            "num-iterators" => Some(self.reads.iters.len().to_string()),
            "num-snapshots" => Some(self.snapshots.len().to_string()),
            "memtable-pins" => Some(self.memtables.pin_count().to_string()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::core::{Engine, Request, Response};
    use crate::engine::driver::{MemHost, call, open, opts, put};

    fn property(driver: &mut MemHost, engine: &mut Engine, name: &str) -> Option<String> {
        match call(driver, engine, 1 << 20, Request::Property(name.into())).unwrap() {
            Response::Property(value) => value,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn flushed(driver: &mut MemHost, engine: &mut Engine) {
        call(driver, engine, 1, put(b"key", &[b'v'; 300])).unwrap();
        call(driver, engine, 2, Request::Flush).unwrap();
    }

    fn number(driver: &mut MemHost, engine: &mut Engine, name: &str) -> usize {
        property(driver, engine, name).unwrap().parse().unwrap()
    }

    #[test]
    fn test_unknown_names_and_names_without_the_prefix_are_none() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        for name in ["", "stats", "leveldb.", "leveldb.nothing", "rocksdb.stats"] {
            assert_eq!(property(&mut driver, &mut engine, name), None, "{name:?}");
        }
    }

    #[test]
    fn test_the_file_count_of_a_level_is_a_number_and_bad_levels_are_none() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        flushed(&mut driver, &mut engine);
        let total: usize = (0..7)
            .map(|level| {
                let name = format!("leveldb.num-files-at-level{level}");
                number(&mut driver, &mut engine, &name)
            })
            .sum();
        assert_eq!(total, 1);
        for bad in ["7", "", "-1", "+1", "x", "01x", "99999999999999999999"] {
            let name = format!("leveldb.num-files-at-level{bad}");
            assert_eq!(property(&mut driver, &mut engine, &name), None, "{name}");
        }
    }

    #[test]
    fn test_sstables_lists_every_level_and_the_files_in_it() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        let empty = property(&mut driver, &mut engine, "leveldb.sstables").unwrap();
        assert_eq!(empty.matches("--- level").count(), 7);
        flushed(&mut driver, &mut engine);
        let listed = property(&mut driver, &mut engine, "leveldb.sstables").unwrap();
        assert!(listed.lines().any(|line| line.starts_with(' ')), "{listed}");
    }

    #[test]
    fn test_stats_have_a_header_and_a_row_for_each_level_with_files() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        let empty = property(&mut driver, &mut engine, "leveldb.stats").unwrap();
        assert!(empty.contains("Compactions"));
        assert_eq!(empty.lines().count(), 3);
        flushed(&mut driver, &mut engine);
        let stats = property(&mut driver, &mut engine, "leveldb.stats").unwrap();
        assert_eq!(stats.lines().count(), 4, "{stats}");
    }

    #[test]
    fn test_memory_usage_grows_with_the_memtable() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        let name = "leveldb.approximate-memory-usage";
        let before = number(&mut driver, &mut engine, name);
        call(&mut driver, &mut engine, 1, put(b"key", &[b'v'; 4000])).unwrap();
        let after = number(&mut driver, &mut engine, name);
        assert!(after >= before + 4000, "{before} {after}");
    }

    #[test]
    fn test_the_block_cache_reports_hits_misses_and_capacity() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts());
        let report = property(&mut driver, &mut engine, "leveldb.block-cache").unwrap();
        for field in ["hits 0", "misses 0", "hit-rate 0.0%", "usage 0", "capacity"] {
            assert!(report.contains(field), "{field} in {report}");
        }
    }

    #[test]
    fn test_iterators_and_snapshots_are_counted_and_capped() {
        let mut driver = MemHost::new();
        let mut engine = open(&mut driver, opts().max_iterators(2).max_snapshots(1));
        call(&mut driver, &mut engine, 1, put(b"k", b"v")).unwrap();
        let count = |driver: &mut MemHost, engine: &mut Engine| {
            (
                number(driver, engine, "leveldb.num-iterators"),
                number(driver, engine, "leveldb.num-snapshots"),
                number(driver, engine, "leveldb.memtable-pins"),
            )
        };
        assert_eq!(count(&mut driver, &mut engine), (0, 0, 0));
        let mut iters = Vec::new();
        for op in 10..12 {
            match call(&mut driver, &mut engine, op, Request::new_iterator(None)).unwrap() {
                Response::Iterator(id) => iters.push(id),
                other => panic!("{other:?}"),
            }
        }
        let refused = call(&mut driver, &mut engine, 12, Request::new_iterator(None));
        assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Busy);
        let snapshot = || Request::snapshot(crate::ReadOptions::default());
        let Response::Snapshot(snap) = call(&mut driver, &mut engine, 13, snapshot()).unwrap()
        else {
            panic!("a snapshot was expected");
        };
        let refused = call(&mut driver, &mut engine, 14, snapshot());
        assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Busy);
        assert_eq!(count(&mut driver, &mut engine), (2, 1, 2));
        for (op, id) in (20..).zip(iters) {
            call(&mut driver, &mut engine, op, Request::CloseIterator(id)).unwrap();
        }
        call(&mut driver, &mut engine, 30, Request::ReleaseSnapshot(snap)).unwrap();
        assert_eq!(count(&mut driver, &mut engine), (0, 0, 0));
    }
}
