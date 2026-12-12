use leveldb::engine::Bytes;
use leveldb_tokio::Result;
use leveldb_tokio::files::{FileId, Files};

#[derive(Clone, Copy)]
pub enum Role {
    Reader(FileId),
    Writer(FileId),
}

impl Role {
    pub fn file(self) -> FileId {
        match self {
            Role::Reader(file) | Role::Writer(file) => file,
        }
    }
}

pub type InnerHandle<T> = <<T as Forward>::Inner as Files>::Handle;
pub type InnerLock<T> = <<T as Forward>::Inner as Files>::Lock;

pub trait Forward: Send + Sync + 'static {
    type Inner: Files;
    type Handle: Send + Sync + 'static;

    fn inner(&self) -> &Self::Inner;

    fn wrap(&self, handle: InnerHandle<Self>, role: Role) -> Self::Handle;

    fn unwrap(handle: &Self::Handle) -> &InnerHandle<Self>;

    fn lock(&self) -> Result<InnerLock<Self>> {
        self.inner().lock()
    }

    fn list(&self) -> Result<Vec<FileId>> {
        self.inner().list()
    }

    fn open(&self, file: FileId) -> Result<Self::Handle> {
        Ok(self.wrap(self.inner().open(file)?, Role::Reader(file)))
    }

    fn create(&self, file: FileId) -> Result<Self::Handle> {
        Ok(self.wrap(self.inner().create(file)?, Role::Writer(file)))
    }

    fn open_append(&self, file: FileId) -> Result<Self::Handle> {
        Ok(self.wrap(self.inner().open_append(file)?, Role::Writer(file)))
    }

    fn read_all(&self, file: FileId) -> Result<Bytes> {
        self.inner().read_all(file)
    }

    fn read(&self, handle: &Self::Handle, offset: u64, len: usize) -> Result<Bytes> {
        self.inner().read(Self::unwrap(handle), offset, len)
    }

    fn append(&self, handle: &Self::Handle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        self.inner().append(Self::unwrap(handle), data)
    }

    fn sync(&self, handle: &Self::Handle) -> Result<()> {
        self.inner().sync(Self::unwrap(handle))
    }

    fn rename(&self, from: FileId, to: FileId) -> Result<()> {
        self.inner().rename(from, to)
    }

    fn remove(&self, file: FileId) -> Result<()> {
        self.inner().remove(file)
    }

    fn archive(&self, file: FileId) -> Result<()> {
        self.inner().archive(file)
    }

    fn sync_dir(&self) -> Result<()> {
        self.inner().sync_dir()
    }
}

macro_rules! forward_files {
    ($wrapper:ty) => {
        impl leveldb_tokio::files::Files for $wrapper {
            type Handle = <$wrapper as $crate::support::forward::Forward>::Handle;
            type Lock = $crate::support::forward::InnerLock<$wrapper>;

            fn lock(&self) -> leveldb_tokio::Result<Self::Lock> {
                $crate::support::forward::Forward::lock(self)
            }

            fn list(&self) -> leveldb_tokio::Result<Vec<leveldb_tokio::files::FileId>> {
                $crate::support::forward::Forward::list(self)
            }

            fn open(
                &self,
                file: leveldb_tokio::files::FileId,
            ) -> leveldb_tokio::Result<Self::Handle> {
                $crate::support::forward::Forward::open(self, file)
            }

            fn create(
                &self,
                file: leveldb_tokio::files::FileId,
            ) -> leveldb_tokio::Result<Self::Handle> {
                $crate::support::forward::Forward::create(self, file)
            }

            fn open_append(
                &self,
                file: leveldb_tokio::files::FileId,
            ) -> leveldb_tokio::Result<Self::Handle> {
                $crate::support::forward::Forward::open_append(self, file)
            }

            fn read_all(
                &self,
                file: leveldb_tokio::files::FileId,
            ) -> leveldb_tokio::Result<leveldb::engine::Bytes> {
                $crate::support::forward::Forward::read_all(self, file)
            }

            fn read(
                &self,
                handle: &Self::Handle,
                offset: u64,
                len: usize,
            ) -> leveldb_tokio::Result<leveldb::engine::Bytes> {
                $crate::support::forward::Forward::read(self, handle, offset, len)
            }

            fn append(
                &self,
                handle: &Self::Handle,
                data: Vec<u8>,
            ) -> leveldb_tokio::Result<Option<Vec<u8>>> {
                $crate::support::forward::Forward::append(self, handle, data)
            }

            fn sync(&self, handle: &Self::Handle) -> leveldb_tokio::Result<()> {
                $crate::support::forward::Forward::sync(self, handle)
            }

            fn rename(
                &self,
                from: leveldb_tokio::files::FileId,
                to: leveldb_tokio::files::FileId,
            ) -> leveldb_tokio::Result<()> {
                $crate::support::forward::Forward::rename(self, from, to)
            }

            fn remove(&self, file: leveldb_tokio::files::FileId) -> leveldb_tokio::Result<()> {
                $crate::support::forward::Forward::remove(self, file)
            }

            fn archive(&self, file: leveldb_tokio::files::FileId) -> leveldb_tokio::Result<()> {
                $crate::support::forward::Forward::archive(self, file)
            }

            fn sync_dir(&self) -> leveldb_tokio::Result<()> {
                $crate::support::forward::Forward::sync_dir(self)
            }
        }
    };
}

pub(crate) use forward_files;
