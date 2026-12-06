//! Helpers for iterating a database through the engine: key [`Bounds`], a [`Pager`] that
//! turns iterator pages into a seekable cursor, and a [`Scan`] that wraps one as a standard
//! iterator. They perform no I/O. The host carries out the
//! [`IterStep`](crate::engine::IterStep) each asks for.

mod bounds;
mod page;
mod pager;

pub use bounds::Bounds;
pub(crate) use page::copy_entry;
pub use page::{Entry, Page, PageBuilder};
pub use pager::{IterReply, Move, PAGE_BYTES, PAGE_ENTRIES, Pager, Plan, Scan, ScanInput, Scanned};
