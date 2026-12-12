use bytes::Bytes;
use leveldb::engine::{FileId, IoDone, IoRequest, IoResult};
use leveldb::{Error, ErrorKind};
use std::collections::{HashMap, HashSet};

const OP_BUDGET: usize = 2_000_000;

#[derive(Clone, Debug, Default)]
pub struct Mem {
    pub files: HashMap<FileId, Vec<u8>>,
    pub strict: bool,
    pub ops: usize,
    pub max_read: usize,
    lost: Vec<(FileId, Vec<u8>)>,
    open: HashSet<FileId>,
    locked: bool,
}

fn missing(file: FileId) -> Error {
    Error::new(ErrorKind::NotFound, &format!("{file:?} does not exist"))
}

impl Mem {
    pub fn new() -> Mem {
        Mem::default()
    }

    pub fn strict() -> Mem {
        Mem {
            strict: true,
            ..Mem::default()
        }
    }

    pub fn from_files(files: HashMap<FileId, Vec<u8>>) -> Mem {
        Mem {
            files,
            ..Mem::default()
        }
    }

    pub fn archived(&self) -> &[(FileId, Vec<u8>)] {
        &self.lost
    }

    pub fn unlocked(&self) -> Mem {
        let mut copy = self.clone();
        copy.locked = false;
        copy.open.clear();
        copy
    }

    fn require_open(&self, file: FileId, what: &str) -> Result<(), Error> {
        if self.open.contains(&file) {
            return Ok(());
        }
        assert!(!self.strict, "{what} of unopened {file:?}");
        Err(Error::new(
            ErrorKind::Internal,
            &format!("{file:?} has no handle"),
        ))
    }

    pub fn execute(&mut self, request: IoRequest) -> IoResult {
        self.ops += 1;
        assert!(
            !self.strict || self.ops < OP_BUDGET,
            "io op budget exceeded: the engine does not settle"
        );
        match request {
            IoRequest::Lock => {
                if self.locked {
                    assert!(!self.strict, "locked twice");
                    return Err(Error::new(ErrorKind::Locked, "the database is locked"));
                }
                self.locked = true;
                Ok(IoDone::Done)
            }
            IoRequest::Unlock => {
                assert!(self.open.is_empty(), "handles open at unlock");
                self.locked = false;
                Ok(IoDone::Done)
            }
            IoRequest::List => Ok(IoDone::Listing(self.files.keys().copied().collect())),
            IoRequest::Open(file) | IoRequest::OpenAppend(file) => {
                if !self.files.contains_key(&file) {
                    return Err(missing(file));
                }
                assert!(self.open.insert(file), "{file:?} is opened twice");
                Ok(IoDone::Done)
            }
            IoRequest::Close(file) => {
                self.require_open(file, "close")?;
                self.open.remove(&file);
                Ok(IoDone::Done)
            }
            IoRequest::ReadAll(file) => self
                .files
                .get(&file)
                .map(|data| IoDone::Data(Bytes::copy_from_slice(data)))
                .ok_or_else(|| missing(file)),
            IoRequest::Read { file, offset, len } => {
                self.require_open(file, "read")?;
                self.max_read = self.max_read.max(len);
                let data = self.files.get(&file).ok_or_else(|| missing(file))?;
                let start = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .min(data.len());
                let end = start.saturating_add(len).min(data.len());
                Ok(IoDone::Data(Bytes::copy_from_slice(&data[start..end])))
            }
            IoRequest::Create(file) => {
                assert!(self.open.insert(file), "{file:?} is opened twice");
                self.files.insert(file, Vec::new());
                Ok(IoDone::Done)
            }
            IoRequest::Append(file, data) => {
                self.require_open(file, "append")?;
                self.files
                    .get_mut(&file)
                    .ok_or_else(|| missing(file))?
                    .extend_from_slice(&data);
                Ok(IoDone::Done)
            }
            IoRequest::Sync(file) => {
                self.require_open(file, "sync")?;
                if self.files.contains_key(&file) {
                    Ok(IoDone::Done)
                } else {
                    Err(missing(file))
                }
            }
            IoRequest::Rename { from, to } => {
                assert!(
                    !self.open.contains(&from) && !self.open.contains(&to),
                    "{from:?} or {to:?} is renamed while open"
                );
                let data = self.files.remove(&from).ok_or_else(|| missing(from))?;
                self.files.insert(to, data);
                Ok(IoDone::Done)
            }
            IoRequest::Remove(file) => {
                assert!(!self.open.contains(&file), "{file:?} is removed while open");
                self.files.remove(&file).ok_or_else(|| missing(file))?;
                Ok(IoDone::Done)
            }
            IoRequest::Archive(file) => {
                assert!(
                    !self.open.contains(&file),
                    "{file:?} is archived while open"
                );
                let data = self.files.remove(&file).ok_or_else(|| missing(file))?;
                self.lost.push((file, data));
                Ok(IoDone::Done)
            }
            IoRequest::SyncDir => Ok(IoDone::Done),
        }
    }
}
