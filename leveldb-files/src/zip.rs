use crate::mem::{MemFiles, database_file};
use leveldb::{Error, ErrorKind, Result};

/// Limits on how much [`MemFiles::from_zip_with`] inflates, counted in bytes actually inflated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ZipLimits {
    max_entry: usize,
    max_total: usize,
}

impl ZipLimits {
    /// At most `max_entry` bytes for one database file and `max_total` for all of them.
    #[must_use]
    pub fn new(max_entry: usize, max_total: usize) -> ZipLimits {
        ZipLimits {
            max_entry,
            max_total,
        }
    }
}

impl Default for ZipLimits {
    fn default() -> ZipLimits {
        ZipLimits::new(256 << 20, 4 << 30)
    }
}

impl MemFiles {
    /// Reads the database stored in the directory `prefix` of the zip archive `bytes`, such as
    /// `"db"` or `"worlds/db/"`; an empty prefix means the archive root. Only files directly in that
    /// directory whose names are database files are read, within [`ZipLimits::default`].
    ///
    /// ```ignore
    /// let files = MemFiles::from_zip(include_bytes!("archive.zip"), "db")?;
    /// ```
    ///
    /// # Errors
    ///
    /// Fails with `Corruption` if `bytes` is not a readable zip archive, with `NotFound` if there
    /// is no database file under `prefix`, and with `InvalidArgument` if the files inflate past
    /// the limits.
    pub fn from_zip(bytes: &[u8], prefix: &str) -> Result<MemFiles> {
        MemFiles::from_zip_with(bytes, prefix, ZipLimits::default())
    }

    /// Like [`from_zip`](MemFiles::from_zip), within `limits`.
    ///
    /// # Errors
    ///
    /// Fails as [`from_zip`](MemFiles::from_zip) does, with `limits` as the limits.
    pub fn from_zip_with(bytes: &[u8], prefix: &str, limits: ZipLimits) -> Result<MemFiles> {
        use std::io::Read;
        let corrupt =
            |e: rawzip::Error| Error::new(ErrorKind::Corruption, format!("bad zip archive: {e}"));
        let unreadable =
            |e: std::io::Error| Error::new(ErrorKind::Corruption, format!("bad zip archive: {e}"));
        let prefix = prefix.trim_matches('/');
        let archive = rawzip::ZipArchive::from_slice(bytes).map_err(corrupt)?;
        let mut listing = archive.entries();
        let mut entries = Vec::new();
        let mut total = 0_usize;
        while let Some(record) = listing.next_entry().map_err(corrupt)? {
            if record.is_dir() {
                continue;
            }
            let Ok(path) = record.file_path().try_normalize() else {
                continue;
            };
            let full = path.as_ref().to_owned();
            let (directory, name) = full.rsplit_once('/').unwrap_or(("", &full));
            if directory != prefix || database_file(name).is_none() {
                continue;
            }
            let budget = limits.max_entry.min(limits.max_total.saturating_sub(total));
            let local = archive.get_entry(record.wayfinder()).map_err(corrupt)?;
            let mut contents = Vec::new();
            let cap = u64::try_from(budget).unwrap_or(u64::MAX).saturating_add(1);
            match record.compression_method() {
                rawzip::CompressionMethod::STORE => local
                    .verifying_reader(local.data())
                    .take(cap)
                    .read_to_end(&mut contents)
                    .map_err(unreadable)?,
                rawzip::CompressionMethod::DEFLATE => local
                    .verifying_reader(flate2::bufread::DeflateDecoder::new(local.data()))
                    .take(cap)
                    .read_to_end(&mut contents)
                    .map_err(unreadable)?,
                other => {
                    return Err(Error::new(
                        ErrorKind::Corruption,
                        format!("{full} uses unsupported zip compression {other:?}"),
                    ));
                }
            };
            if contents.len() > budget {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!("{full} inflates past the zip limits"),
                ));
            }
            total += contents.len();
            entries.push((name.to_owned(), contents));
        }
        MemFiles::from_found(entries, || format!("{prefix:?} in the zip archive"))
    }
}
