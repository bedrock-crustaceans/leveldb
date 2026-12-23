use crate::util::error::{Result, mismatch};

/// Identifies an [`IoRequest`] so its result can be matched to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IoId(pub u64);

/// Where a host should carry out an [`IoRequest`]. This is scheduling advice only. A host may run
/// every request in one place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum IoClass {
    /// Cheap enough for the thread that drives the engine: log and MANIFEST appends, closes,
    /// unlocks, and reads when [`Options::inline_reads`](crate::Options::inline_reads) is set.
    Inline,
    /// May block for a long time, such as a sync, a disk read or a table write. Run it off the
    /// thread that drives the engine.
    Pooled,
}

impl IoClass {
    pub(crate) fn of(request: &IoRequest, inline_reads: bool) -> IoClass {
        match request {
            IoRequest::Append(FileId::Table(_), _) => IoClass::Pooled,
            IoRequest::Append(..) | IoRequest::Close(_) | IoRequest::Unlock => IoClass::Inline,
            IoRequest::Read { .. } if inline_reads => IoClass::Inline,
            _ => IoClass::Pooled,
        }
    }
}

/// A file operation the engine asks the caller to carry out.
///
/// Outstanding requests may be carried out in any order and concurrently. Requests that must not
/// overlap, such as an append and the sync after it, are emitted only after the previous one
/// completed.
///
/// Every request for a [`FileId::Table`] that does not create one applies to the file under its
/// [`legacy_file_name`](FileId::legacy_file_name) if there is none under its
/// [`file_name`](FileId::file_name).
///
/// This enum is exhaustive on purpose: a host has to handle every variant.
#[derive(Debug)]
pub enum IoRequest {
    /// Takes the exclusive lock on the database, creating the directory if needed. Fails with
    /// [`ErrorKind::Locked`](crate::ErrorKind::Locked) if another process or handle holds it. Only
    /// that kind is retried under [`Options::lock_retry`](crate::Options::lock_retry).
    Lock,
    /// Releases the lock taken by [`IoRequest::Lock`].
    Unlock,
    /// Lists the database files present. Answered with [`IoDone::Listing`].
    List,
    /// Opens a file for reading and keeps the handle until [`IoRequest::Close`].
    ///
    /// The engine opens a table before its first [`IoRequest::Read`]. It closes the least recently
    /// read table before opening more than the table cache holds, before removing the file and
    /// when the database closes, so the host needs no eviction policy. Logs and the MANIFEST are
    /// opened this way for the one pass that replays them.
    ///
    /// Reading handles never exceed the table cache size. An open is not emitted until the close
    /// that makes room for it has completed. Handles opened for writing do not count against that
    /// limit and are closed as soon as the engine is done with them.
    Open(FileId),
    /// Opens an existing file for appending and keeps the handle until [`IoRequest::Close`]. Used
    /// to continue a reused log or MANIFEST, and by a repair to sync a table it keeps.
    OpenAppend(FileId),
    /// Drops the handle held for a file, however it was opened ([`IoRequest::Open`],
    /// [`IoRequest::OpenAppend`] or [`IoRequest::Create`]).
    ///
    /// Each handle is closed by exactly one `Close`, and none outlives [`IoRequest::Unlock`]. A
    /// host fails a `Close` for a file it holds no handle for. The engine treats the handle as gone
    /// either way.
    Close(FileId),
    /// Reads a whole file without a handle. Answered with [`IoDone::Data`].
    ReadAll(FileId),
    /// Reads up to `len` bytes from `offset` through the handle of [`IoRequest::Open`], fewer if
    /// the file ends first. Answered with [`IoDone::Data`]. A host fails the request if it holds
    /// no handle for the file.
    Read {
        /// The file to read.
        file: FileId,
        /// The position of the first byte to read.
        offset: u64,
        /// The most bytes to read.
        len: usize,
    },
    /// Creates an empty file, replacing any existing one, and opens it for appending. The handle
    /// is kept until [`IoRequest::Close`].
    Create(FileId),
    /// Appends bytes to the end of a file through the handle of [`IoRequest::Create`] or
    /// [`IoRequest::OpenAppend`]. A host fails the request if it holds no handle for the file.
    Append(FileId, Vec<u8>),
    /// Makes everything appended to a file durable. A host fails the request if it holds no
    /// handle for the file.
    Sync(FileId),
    /// Renames a file, replacing the target. The engine closes both files first.
    Rename {
        /// The file to rename.
        from: FileId,
        /// The new name.
        to: FileId,
    },
    /// Deletes a file. The engine closes it first.
    Remove(FileId),
    /// Moves a file out of the way into the `lost` directory instead of deleting it. The engine
    /// closes it first.
    Archive(FileId),
    /// Makes the directory entries durable, so files created, renamed and removed so far survive
    /// a power loss.
    ///
    /// Sent under [`Durability::Full`](crate::options::Durability::Full) before a MANIFEST record or `CURRENT` names a new file, and
    /// after `CURRENT` is renamed into place. A host with no directory to sync, such as an
    /// in-memory one, answers [`IoDone::Done`].
    SyncDir,
}

/// What a successful [`IoRequest`] returns.
#[derive(Debug)]
pub enum IoDone {
    /// The request succeeded and has nothing to return.
    Done,
    /// The files found by [`IoRequest::List`].
    Listing(Vec<FileId>),
    /// The bytes read by [`IoRequest::ReadAll`] or [`IoRequest::Read`].
    Data(bytes::Bytes),
    /// The answer to an [`IoRequest::Append`], returning the buffer it carried once it is written.
    /// The engine reuses it for later writes. Answering [`IoDone::Done`] instead is valid and only
    /// loses the reuse.
    Appended(Vec<u8>),
}

impl IoDone {
    pub(crate) fn into_data(self) -> Result<bytes::Bytes> {
        match self {
            IoDone::Data(data) => Ok(data),
            _ => Err(mismatch()),
        }
    }

    pub(crate) fn into_listing(self) -> Result<Vec<FileId>> {
        match self {
            IoDone::Listing(listing) => Ok(listing),
            _ => Err(mismatch()),
        }
    }
}

/// The outcome of an [`IoRequest`].
pub type IoResult = Result<IoDone>;

pub(crate) use self::buffers::{BufferPool, ChunkSink, Chunks, IO_CHUNK};
pub use self::file_id::{FileId, parse_file_name};
pub(crate) use self::gate::IoGate;
#[cfg(test)]
pub(crate) use self::gate::requests_conflict;
pub(crate) use self::script::{FileScript, Syncs};

mod buffers;
mod file_id;
mod gate;
mod script;

#[cfg(test)]
mod tests;
