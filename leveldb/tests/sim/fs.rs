use crate::*;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HandleKind {
    Read,
    Write,
}

pub struct FileData {
    pub id: FileId,
    pub data: Vec<u8>,
    pub synced: usize,
}

pub struct Fs {
    pub files: BTreeMap<String, FileData>,
    pub handles: BTreeMap<String, HandleKind>,
    pub locked: bool,
    pub unlock_failed: bool,
    pub notes: Vec<(String, String)>,
}

pub fn fname(id: FileId) -> String {
    format!("{id:?}")
}

pub fn io_err(msg: &str) -> Error {
    Error::new(ErrorKind::Io, msg)
}

impl Fs {
    pub fn new() -> Fs {
        Fs {
            files: BTreeMap::new(),
            handles: BTreeMap::new(),
            locked: false,
            unlock_failed: false,
            notes: Vec::new(),
        }
    }

    pub fn note(&mut self, code: &str, msg: String) {
        self.notes.push((code.to_string(), msg));
    }

    pub fn crash(&mut self, power_loss: bool, garbage_logs: bool, rng: &mut Rng) {
        self.handles.clear();
        self.locked = false;
        self.unlock_failed = false;
        for f in self.files.values_mut() {
            if power_loss {
                let len = f.data.len();
                let keep = match rng.below(3) {
                    0 => f.synced,
                    1 => len,
                    _ => f.synced + rng.below(len - f.synced + 1),
                };
                f.data.truncate(keep.max(f.synced.min(len)));
                if garbage_logs
                    && matches!(f.id, FileId::Log(_))
                    && f.data.len() > f.synced
                    && rng.chance(350)
                {
                    let from = f.synced;
                    let zeros = rng.chance(500);
                    for b in &mut f.data[from..] {
                        *b = if zeros { 0 } else { rng.next() as u8 };
                    }
                }
            }
            f.synced = f.data.len();
        }
    }

    pub fn execute(&mut self, req: IoRequest, fail: bool, rng: &mut Rng) -> IoResult {
        match req {
            IoRequest::Lock => {
                if fail {
                    return Err(io_err("injected lock failure"));
                }
                if self.locked {
                    return Err(Error::new(ErrorKind::Locked, "locked"));
                }
                self.locked = true;
                Ok(IoDone::Done)
            }
            IoRequest::Unlock => {
                if !self.handles.is_empty() {
                    let open: Vec<_> = self.handles.keys().cloned().collect();
                    self.note("HANDLES-OPEN-AT-UNLOCK", format!("{open:?}"));
                }
                if fail {
                    self.unlock_failed = true;
                    return Err(io_err("injected unlock failure"));
                }
                self.locked = false;
                Ok(IoDone::Done)
            }
            IoRequest::List => {
                if fail {
                    return Err(io_err("injected list failure"));
                }
                Ok(IoDone::Listing(self.files.values().map(|f| f.id).collect()))
            }
            IoRequest::Open(file) | IoRequest::OpenAppend(file) => {
                let kind = if matches!(req, IoRequest::OpenAppend(_)) {
                    HandleKind::Write
                } else {
                    HandleKind::Read
                };
                let n = fname(file);
                if fail {
                    return Err(io_err("injected open failure"));
                }
                if !self.files.contains_key(&n) {
                    return Err(Error::new(ErrorKind::NotFound, &format!("{n} missing")));
                }
                if self.handles.contains_key(&n) {
                    self.note("DOUBLE-OPEN", n.clone());
                    return Err(Error::new(ErrorKind::Internal, "opened twice"));
                }
                self.handles.insert(n, kind);
                Ok(IoDone::Done)
            }
            IoRequest::Close(file) => {
                let n = fname(file);
                let held = self.handles.remove(&n).is_some();
                if !held {
                    self.note("CLOSE-UNHELD", n);
                    return Err(Error::new(ErrorKind::Internal, "no handle"));
                }
                if fail {
                    return Err(io_err("injected close failure"));
                }
                Ok(IoDone::Done)
            }
            IoRequest::ReadAll(file) => {
                let n = fname(file);
                if fail {
                    return Err(io_err("injected read failure"));
                }
                match self.files.get(&n) {
                    Some(f) => Ok(IoDone::Data(Bytes::copy_from_slice(&f.data))),
                    None => Err(Error::new(ErrorKind::NotFound, &format!("{n} missing"))),
                }
            }
            IoRequest::Read { file, offset, len } => {
                let n = fname(file);
                if !self.handles.contains_key(&n) {
                    self.note("READ-UNHELD", n);
                    return Err(Error::new(ErrorKind::Internal, "no handle"));
                }
                if fail {
                    return Err(io_err("injected read failure"));
                }
                let f = self
                    .files
                    .get(&n)
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "missing"))?;
                let start = (offset as usize).min(f.data.len());
                let end = start.saturating_add(len).min(f.data.len());
                Ok(IoDone::Data(Bytes::copy_from_slice(&f.data[start..end])))
            }
            IoRequest::Create(file) => {
                let n = fname(file);
                if fail {
                    if rng.chance(500) {
                        self.files.insert(
                            n,
                            FileData {
                                id: file,
                                data: Vec::new(),
                                synced: 0,
                            },
                        );
                    }
                    return Err(io_err("injected create failure"));
                }
                if self.handles.contains_key(&n) {
                    self.note("DOUBLE-OPEN", format!("create {n}"));
                    return Err(Error::new(ErrorKind::Internal, "opened twice"));
                }
                self.files.insert(
                    n.clone(),
                    FileData {
                        id: file,
                        data: Vec::new(),
                        synced: 0,
                    },
                );
                self.handles.insert(n, HandleKind::Write);
                Ok(IoDone::Done)
            }
            IoRequest::Append(file, data) => {
                let n = fname(file);
                if self.handles.get(&n) != Some(&HandleKind::Write) {
                    self.note(
                        "APPEND-NO-WRITE-HANDLE",
                        format!("{n} {:?}", self.handles.get(&n)),
                    );
                    return Err(Error::new(ErrorKind::Internal, "no write handle"));
                }
                let Some(f) = self.files.get_mut(&n) else {
                    return Err(Error::new(ErrorKind::NotFound, "missing"));
                };
                if fail {
                    let part = rng.below(data.len() + 1);
                    f.data.extend_from_slice(&data[..part]);
                    return Err(io_err("injected append failure"));
                }
                f.data.extend_from_slice(&data);
                if rng.chance(500) {
                    Ok(IoDone::Appended(data))
                } else {
                    Ok(IoDone::Done)
                }
            }
            IoRequest::Sync(file) => {
                let n = fname(file);
                if self.handles.get(&n) != Some(&HandleKind::Write) {
                    self.note(
                        "SYNC-NO-WRITE-HANDLE",
                        format!("{n} {:?}", self.handles.get(&n)),
                    );
                    return Err(Error::new(ErrorKind::Internal, "no write handle"));
                }
                if fail {
                    return Err(io_err("injected sync failure"));
                }
                match self.files.get_mut(&n) {
                    Some(f) => {
                        f.synced = f.data.len();
                        Ok(IoDone::Done)
                    }
                    None => Err(Error::new(ErrorKind::NotFound, "missing")),
                }
            }
            IoRequest::Rename { from, to } => {
                let (a, b) = (fname(from), fname(to));
                if self.handles.contains_key(&a) || self.handles.contains_key(&b) {
                    self.note("RENAME-WHILE-OPEN", format!("{a} -> {b}"));
                }
                if fail {
                    return Err(io_err("injected rename failure"));
                }
                match self.files.remove(&a) {
                    Some(mut f) => {
                        f.id = to;
                        self.files.insert(b, f);
                        Ok(IoDone::Done)
                    }
                    None => Err(Error::new(ErrorKind::NotFound, "missing")),
                }
            }
            IoRequest::Remove(file) | IoRequest::Archive(file) => {
                let n = fname(file);
                if self.handles.contains_key(&n) {
                    self.note("REMOVE-WHILE-OPEN", n.clone());
                }
                if fail {
                    return Err(io_err("injected remove failure"));
                }
                match self.files.remove(&n) {
                    Some(_) => Ok(IoDone::Done),
                    None => Err(Error::new(ErrorKind::NotFound, "missing")),
                }
            }
            IoRequest::SyncDir => {
                if fail {
                    return Err(io_err("injected directory sync failure"));
                }
                Ok(IoDone::Done)
            }
        }
    }
}
