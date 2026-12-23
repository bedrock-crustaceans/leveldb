use crate::files::Files;
use leveldb::Result;
use leveldb::engine::{Bytes, FileId};

use std::sync::Arc;

macro_rules! forward_files {
    ($($pointer:ident),*) => {$(
        impl<F: Files + ?Sized> Files for $pointer<F> {
            type Handle = F::Handle;
            type Lock = F::Lock;

            fn lock(&self) -> Result<F::Lock> {
                F::lock(self)
            }

            fn list(&self) -> Result<Vec<FileId>> {
                F::list(self)
            }

            fn open(&self, file: FileId) -> Result<F::Handle> {
                F::open(self, file)
            }

            fn create(&self, file: FileId) -> Result<F::Handle> {
                F::create(self, file)
            }

            fn open_append(&self, file: FileId) -> Result<F::Handle> {
                F::open_append(self, file)
            }

            fn read_all(&self, file: FileId) -> Result<Bytes> {
                F::read_all(self, file)
            }

            fn read(&self, handle: &F::Handle, offset: u64, len: usize) -> Result<Bytes> {
                F::read(self, handle, offset, len)
            }

            fn append(&self, handle: &F::Handle, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
                F::append(self, handle, data)
            }

            fn sync(&self, handle: &F::Handle) -> Result<()> {
                F::sync(self, handle)
            }

            fn rename(&self, from: FileId, to: FileId) -> Result<()> {
                F::rename(self, from, to)
            }

            fn remove(&self, file: FileId) -> Result<()> {
                F::remove(self, file)
            }

            fn archive(&self, file: FileId) -> Result<()> {
                F::archive(self, file)
            }

            fn sync_dir(&self) -> Result<()> {
                F::sync_dir(self)
            }
        }
    )*};
}

forward_files!(Arc, Box);
