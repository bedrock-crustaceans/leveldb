//! table_cache implements a cache providing access to the immutable SSTables on disk. It's a
//! read-through cache, meaning that non-present tables are read from disk and cached before being
//! returned.

use crate::options::{Options, SanitizedOptions};
use crate::table::table_reader::{BlockCache, Table};
use crate::util::cache::Cache;
use crate::util::error::{err, Result, StatusCode};
use crate::util::types::FileNum;

use std::convert::AsRef;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub fn table_file_name<P: AsRef<Path>>(name: P, num: FileNum) -> PathBuf {
    name.as_ref().join(format!("{:06}.ldb", num))
}

/// Returns the legacy (`.sst`) table file name. Newer databases use `.ldb` (see
/// `table_file_name`), but very old LevelDB databases used `.sst`. This is only consulted on the
/// read path when the `.ldb` file is absent.
pub fn sst_table_file_name<P: AsRef<Path>>(name: P, num: FileNum) -> PathBuf {
    name.as_ref().join(format!("{:06}.sst", num))
}

/// TableCache is shared by every reader and the compaction path. Its cache locks itself only to
/// look a table up or insert it, never while a table is opened or read.
pub struct TableCache {
    dbname: PathBuf,
    cache: Cache<FileNum, Arc<Table>>,
    block_cache: Arc<BlockCache>,
    opts: SanitizedOptions,
}

impl TableCache {
    /// Create a new TableCache for the database named `db`, caching up to `entries` tables.
    ///
    /// opt.cmp should be the user-supplied comparator.
    pub fn new<P: AsRef<Path>>(
        db: P,
        opt: SanitizedOptions,
        block_cache: Arc<BlockCache>,
        entries: usize,
    ) -> TableCache {
        TableCache {
            dbname: db.as_ref().to_owned(),
            cache: Cache::new(entries),
            block_cache,
            opts: opt,
        }
    }

    /// Return a table from cache, or open the backing file, then cache and return it.
    pub fn get_table(&self, file_num: FileNum) -> Result<Arc<Table>> {
        if let Some(t) = self.cache.get(&file_num) {
            return Ok(t);
        }
        // Opened without the lock, so a slow open delays only the readers of this table. Threads
        // racing to open the same table all succeed; the first insert wins.
        let table = self.open_table(file_num)?;
        // The table cache bounds the number of open table files, so each table is charged 1 and the
        // cache capacity (`entries`) acts as a max entry count.
        Ok(self.cache.get_or_insert(&file_num, table, 1))
    }

    /// Open a table on the file system and read it.
    fn open_table(&self, file_num: FileNum) -> Result<Arc<Table>> {
        let mut name = table_file_name(&self.dbname, file_num);
        // Newer databases name table files `.ldb`; fall back to the legacy `.sst` name (used by
        // very old LevelDB databases) when the `.ldb` file is absent. New files are always written
        // as `.ldb`.
        if !self.opts.env.exists(Path::new(&name)).unwrap_or(false) {
            let legacy = sst_table_file_name(&self.dbname, file_num);
            if self.opts.env.exists(Path::new(&legacy)).unwrap_or(false) {
                name = legacy;
            }
        }
        let path = Path::new(&name);
        let file_size = self.opts.env.size_of(path)?;
        if file_size == 0 {
            return err(StatusCode::InvalidData, "file is empty");
        }
        let file: Arc<dyn crate::env::RandomAccess + Send + Sync> =
            Arc::from(self.opts.env.open_random_access_file(path)?);
        Table::new(
            Options::clone(&self.opts),
            self.block_cache.clone(),
            file,
            file_size,
        )
    }

    /// Drops table `file_num` from the cache. Returns whether it was cached.
    pub fn evict(&self, file_num: FileNum) -> bool {
        self.cache.remove(&file_num).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::mem_env::MemEnv;
    use crate::options::{self, sanitize_options};
    use crate::table::table_builder::TableBuilder;
    use crate::util::test_util::LdbIteratorIter;

    #[test]
    fn test_table_file_name() {
        assert_eq!(
            Path::new("abc/000122.ldb"),
            table_file_name("abc", FileNum::of(122))
        );
        assert_eq!(
            Path::new("abc/1234567.ldb"),
            table_file_name("abc", FileNum::of(1234567))
        );
    }

    fn write_table_to(o: Options, p: &Path) {
        let w = o.env.open_writable_file(p).unwrap();
        let mut b = TableBuilder::new_raw(o, w);

        let data = [
            ("abc", "def"),
            ("abd", "dee"),
            ("bcd", "asa"),
            ("bsr", "a00"),
        ];

        for &(k, v) in data.iter() {
            b.add(k.as_bytes(), v.as_bytes()).unwrap();
        }
        b.finish().unwrap();
    }

    #[test]
    fn test_table_cache() {
        // Tests that a table can be written to a MemFS file, read back by the table cache and
        // parsed/iterated by the table reader.
        let mut opt = options::for_test();
        opt.env = Arc::new(MemEnv::new());
        let bc = Arc::new(Cache::new(128));
        let dbname = Path::new("testdb1");
        let tablename = table_file_name(dbname, FileNum::of(123));
        let tblpath = Path::new(&tablename);

        write_table_to(opt.clone(), tblpath);
        assert!(opt.env.exists(tblpath).unwrap());
        assert!(opt.env.size_of(tblpath).unwrap() > 20);

        let cache = TableCache::new(dbname, sanitize_options(opt.clone()).unwrap(), bc, 10);
        assert!(cache.cache.get(&FileNum::of(123)).is_none());
        assert_eq!(
            LdbIteratorIter::wrap(&mut cache.get_table(FileNum::of(123)).unwrap().iter()).count(),
            4
        );
        // Test cached table.
        assert_eq!(
            LdbIteratorIter::wrap(&mut cache.get_table(FileNum::of(123)).unwrap().iter()).count(),
            4
        );

        assert!(cache.cache.get(&FileNum::of(123)).is_some());
        // Lookups share the cached table rather than reopening it.
        assert!(Arc::ptr_eq(
            &cache.get_table(FileNum::of(123)).unwrap(),
            &cache.get_table(FileNum::of(123)).unwrap()
        ));
        assert!(cache.evict(FileNum::of(123)));
        assert!(!cache.evict(FileNum::of(123)));
        assert!(cache.cache.get(&FileNum::of(123)).is_none());
    }

    #[test]
    fn test_table_cache_legacy_sst_fallback() {
        // Tests that a table file written under the legacy `.sst` name (used by very old LevelDB
        // databases) is still found and read when no `.ldb` file is present.
        let mut opt = options::for_test();
        opt.env = Arc::new(MemEnv::new());
        let bc = Arc::new(Cache::new(128));
        let dbname = Path::new("testdb_legacy");

        // Write the table only under the legacy `.sst` name.
        let legacyname = sst_table_file_name(dbname, FileNum::of(321));
        let legacypath = Path::new(&legacyname);
        write_table_to(opt.clone(), legacypath);
        assert!(opt.env.exists(legacypath).unwrap());
        // Ensure no `.ldb` file exists, so the fallback path is exercised.
        assert!(!opt
            .env
            .exists(Path::new(&table_file_name(dbname, FileNum::of(321))))
            .unwrap());

        let cache = TableCache::new(dbname, sanitize_options(opt.clone()).unwrap(), bc, 10);
        assert_eq!(
            LdbIteratorIter::wrap(&mut cache.get_table(FileNum::of(321)).unwrap().iter()).count(),
            4
        );
    }
}
