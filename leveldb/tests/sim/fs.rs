use crate::*;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HandleKind {
    Read,
    Write,
}

#[derive(Clone)]
pub struct FileData {
    pub id: FileId,
    pub data: Vec<u8>,
    pub synced: usize,
}

#[derive(Clone)]
pub struct Fs {
    pub files: BTreeMap<String, FileData>,
    pub handles: BTreeMap<String, HandleKind>,
    pub locked: bool,
    pub unlock_failed: bool,
    pub notes: Vec<(String, String)>,
    pub strict_dir: bool,
    pub born: BTreeSet<String>,
    pub grave: BTreeMap<String, FileData>,
    pub renamed: Vec<(FileId, String, Option<FileData>)>,
}

enum DirChange {
    Born(String),
    Kept(String),
    Gone(String, FileData),
    Renamed(FileId, String, Option<FileData>),
    Synced,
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
            strict_dir: !env_flag("SIM2_DIR_LENIENT") || env_flag("SIM2_DIR_EXT4"),
            born: BTreeSet::new(),
            grave: BTreeMap::new(),
            renamed: Vec::new(),
        }
    }

    pub fn note(&mut self, code: &str, msg: String) {
        self.notes.push((code.to_string(), msg));
    }

    pub fn crash(&mut self, power_loss: bool, garbage_logs: bool, rng: &mut Rng) {
        self.handles.clear();
        self.locked = false;
        self.unlock_failed = false;
        if power_loss {
            self.lose_power(garbage_logs, rng);
        }
    }

    fn lose_power(&mut self, garbage_logs: bool, rng: &mut Rng) {
        self.lose_directory_changes(rng);
        for f in self.files.values_mut() {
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
            f.synced = f.data.len();
        }
    }

    fn lose_directory_changes(&mut self, rng: &mut Rng) {
        let renamed = std::mem::take(&mut self.renamed);
        let born = std::mem::take(&mut self.born);
        let grave = std::mem::take(&mut self.grave);
        if !self.strict_dir {
            return;
        }
        for (from, to, replaced) in renamed.into_iter().rev() {
            if !rng.chance(500) {
                continue;
            }
            if let Some(mut moved) = self.files.remove(&to) {
                moved.id = from;
                self.files.insert(fname(from), moved);
            }
            if let Some(old) = replaced {
                self.files.insert(to, old);
            }
        }
        for n in born {
            if rng.chance(500) {
                self.files.remove(&n);
            }
        }
        for (n, d) in grave {
            if !self.files.contains_key(&n) && rng.chance(500) {
                self.files.insert(n, d);
            }
        }
    }

    pub fn execute(&mut self, req: IoRequest, fail: bool, rng: &mut Rng) -> IoResult {
        let held = |f: &FileId| self.files.get(&fname(*f)).cloned();
        let change = match &req {
            IoRequest::Create(f) => Some(DirChange::Born(fname(*f))),
            IoRequest::Sync(f) if env_flag("SIM2_DIR_EXT4") => Some(DirChange::Kept(fname(*f))),
            IoRequest::Remove(f) | IoRequest::Archive(f) => {
                held(f).map(|old| DirChange::Gone(fname(*f), old))
            }
            IoRequest::Rename { from, to } => Some(DirChange::Renamed(*from, fname(*to), held(to))),
            IoRequest::SyncDir => Some(DirChange::Synced),
            _ => None,
        };
        let done = self.apply(req, fail, rng)?;
        match change {
            Some(DirChange::Born(n)) => {
                self.born.insert(n);
            }
            Some(DirChange::Kept(n)) => {
                self.born.remove(&n);
            }
            Some(DirChange::Gone(n, old)) => {
                self.born.remove(&n);
                self.grave.insert(n, old);
            }
            Some(DirChange::Renamed(from, to, replaced)) => {
                self.renamed.push((from, to, replaced));
            }
            Some(DirChange::Synced) => {
                self.born.clear();
                self.grave.clear();
                self.renamed.clear();
            }
            None => {}
        }
        Ok(done)
    }

    fn apply(&mut self, req: IoRequest, fail: bool, rng: &mut Rng) -> IoResult {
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
                    return Err(Error::new(ErrorKind::NotFound, format!("{n} missing")));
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
                    None => Err(Error::new(ErrorKind::NotFound, format!("{n} missing"))),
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
