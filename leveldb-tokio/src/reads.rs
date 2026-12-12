use crate::cursor::{Cursor, open_cursor};
use crate::entries::Entries;
use crate::inner::Inner;
use crate::pending::Pending;
use crate::snapshot::Lease;
use leveldb::ReadOptions;
use leveldb::cursor::{Bounds, Scan};
use leveldb::engine::Request;

use std::sync::Arc;

pub(crate) struct Reads<'a> {
    pub(crate) inner: &'a Arc<Inner>,
    pub(crate) lease: Option<&'a Arc<Lease>>,
}

impl Reads<'_> {
    fn at(&self) -> Option<leveldb::engine::Snapshot> {
        self.lease.map(|lease| lease.snapshot)
    }

    pub(crate) fn get(
        &self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Pending<Option<Vec<u8>>> {
        self.inner.call(Request::get(key, self.at(), options))
    }

    pub(crate) fn get_many(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        self.inner.get_many(keys, self.at(), options)
    }

    pub(crate) fn entries(&self, bounds: Bounds) -> Entries {
        let scan = Scan::new(bounds);
        let scan = match self.at() {
            Some(snapshot) => scan.at(snapshot),
            None => scan,
        };
        Entries::new(self.inner.clone(), scan, self.lease.cloned())
    }

    pub(crate) fn cursor(&self, bounds: &Bounds, options: ReadOptions) -> Pending<Cursor> {
        open_cursor(
            self.inner,
            Request::new_bounded_iterator(self.at(), bounds, options),
        )
    }
}
