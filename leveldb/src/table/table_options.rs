use crate::options::CompressorList;
use crate::table::block_builder::BlockBuilder;
use crate::table::filter::{InternalFilterPolicy, SharedFilterPolicy};
use crate::util::cmp::KeyOrder;
use crate::util::compressor::Compressor;

use std::sync::Arc;

/// What reading and writing tables needs from the database options. Built once from
/// [`Options`](crate::Options), and shared by every table, builder and decode job.
#[derive(Clone)]
pub struct TableOptions {
    pub(crate) cmp: KeyOrder,
    pub(crate) filter_policy: Option<SharedFilterPolicy>,
    pub(crate) compressors: Arc<CompressorList>,
    pub(crate) write_compressor: Option<Arc<dyn Compressor>>,
    pub(crate) block_size: usize,
    pub(crate) restart_interval: usize,
    pub(crate) inline_decode_limit: usize,
    pub(crate) verify_checksums: bool,
    pub(crate) verify_index: bool,
}

impl TableOptions {
    pub(crate) fn data_block_builder(&self) -> BlockBuilder {
        BlockBuilder::new(self.cmp.clone(), self.restart_interval, self.block_size)
    }

    pub(crate) fn index_block_builder(&self) -> BlockBuilder {
        BlockBuilder::new(self.cmp.clone(), 1, self.block_size)
    }

    /// Adapts the options to tables of internal keys: the comparator and the filter policy are
    /// wrapped to ignore the sequence number and kind of a key.
    #[must_use]
    pub fn internal(self) -> TableOptions {
        TableOptions {
            cmp: KeyOrder::internal(self.cmp),
            filter_policy: self.filter_policy.map(|policy| -> SharedFilterPolicy {
                Arc::new(InternalFilterPolicy::new(policy))
            }),
            ..self
        }
    }
}
