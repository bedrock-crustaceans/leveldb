use super::{IterId, IterStep, Request};
use crate::cursor::Bounds;
use crate::engine::Snapshot;
use crate::{Property, ReadOptions, WriteBatch, WriteOptions};

impl Request {
    /// Applies `batch` atomically.
    #[must_use]
    pub fn write(batch: WriteBatch, options: WriteOptions) -> Request {
        Request::Write {
            batch,
            sync: options.sync,
        }
    }

    /// Sets `key` to `value`.
    #[must_use]
    pub fn put(key: impl AsRef<[u8]>, value: impl AsRef<[u8]>, options: WriteOptions) -> Request {
        let mut batch = WriteBatch::new();
        batch.put(key.as_ref(), value.as_ref());
        Request::write(batch, options)
    }

    /// Removes `key`.
    #[must_use]
    pub fn delete(key: impl AsRef<[u8]>, options: WriteOptions) -> Request {
        let mut batch = WriteBatch::new();
        batch.delete(key.as_ref());
        Request::write(batch, options)
    }

    /// Reads `key` as of `snapshot` if there is one.
    #[must_use]
    pub fn get(key: impl AsRef<[u8]>, snapshot: Option<Snapshot>, options: ReadOptions) -> Request {
        Request::Get {
            key: key.as_ref().to_vec(),
            snapshot,
            options,
        }
    }

    /// Takes a snapshot.
    #[must_use]
    pub fn snapshot(options: ReadOptions) -> Request {
        Request::GetSnapshot { options }
    }

    /// Opens an iterator over everything, as of `snapshot` if there is one, with default read
    /// options.
    #[must_use]
    pub fn new_iterator(snapshot: Option<Snapshot>) -> Request {
        Request::new_bounded_iterator(snapshot, &Bounds::all(), ReadOptions::default())
    }

    /// Opens an iterator that only yields the keys in `bounds`, as of `snapshot` if there is one.
    #[must_use]
    pub fn new_bounded_iterator(
        snapshot: Option<Snapshot>,
        bounds: &Bounds,
        options: ReadOptions,
    ) -> Request {
        Request::NewIterator {
            snapshot,
            bounds: bounds.clone(),
            options,
        }
    }

    /// Whether the engine holds this request back until the writes accepted before it are
    /// applied: [`Request::Flush`], [`Request::WaitIdle`], and the reads that set
    /// `wait_for_pending_writes`.
    #[must_use]
    pub fn waits_for_writes(&self) -> bool {
        match self {
            Request::Get { options, .. }
            | Request::GetSnapshot { options }
            | Request::NewIterator { options, .. } => options.wait_for_pending_writes,
            Request::Flush | Request::WaitIdle => true,
            _ => false,
        }
    }

    /// Whether [`Request::Cancel`] can stop this request while it waits: the requests that wait
    /// for pending writes, [`Request::Get`] and [`Request::ApproximateSizes`].
    #[must_use]
    pub fn is_cancellable(&self) -> bool {
        self.waits_for_writes()
            || matches!(self, Request::Get { .. } | Request::ApproximateSizes(_))
    }

    /// Moves the iterator `id` by `step`.
    #[must_use]
    pub fn step(id: IterId, step: IterStep) -> Request {
        Request::Iter { id, step }
    }

    /// Moves the iterator `id` to the first entry at or after `key`.
    #[must_use]
    pub fn seek(id: IterId, key: impl AsRef<[u8]>) -> Request {
        Request::step(id, IterStep::Seek(key.as_ref().to_vec()))
    }

    /// Compacts the entries between `from` and `to`, the whole database for `None` bounds.
    #[must_use]
    pub fn compact_range(from: Option<&[u8]>, to: Option<&[u8]>) -> Request {
        Request::CompactRange {
            from: from.map(<[u8]>::to_vec),
            to: to.map(<[u8]>::to_vec),
        }
    }

    /// Estimates the file space used by the entries of each `(start, limit)` range.
    #[must_use]
    pub fn approximate_sizes(ranges: &[(&[u8], &[u8])]) -> Request {
        Request::ApproximateSizes(
            ranges
                .iter()
                .map(|(start, limit)| (start.to_vec(), limit.to_vec()))
                .collect(),
        )
    }

    /// Reads `property`.
    #[must_use]
    pub fn property(property: Property) -> Request {
        Request::property_raw(&property.name())
    }

    /// Reads the property called `name`, which is `None` in the answer if there is no such
    /// property.
    #[must_use]
    pub fn property_raw(name: &str) -> Request {
        Request::Property(name.to_owned())
    }
}
