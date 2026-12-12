use crate::table::block::Block;
use crate::table::table_options::TableOptions;
use crate::util::compressor::Scratch;
use crate::util::error::Result;
use crate::util::poll_cursor::ReadRequest;
use bytes::Bytes;

use std::sync::Arc;

pub(super) struct DecodeJob {
    pub(super) table_opt: Arc<TableOptions>,
    pub(super) request: ReadRequest,
    pub(super) bytes: Bytes,
    pub(super) verify: bool,
}

impl DecodeJob {
    pub(super) fn run(&mut self) -> Result<Block> {
        self.table_opt.decode(
            self.request,
            std::mem::take(&mut self.bytes),
            self.verify,
            &mut Scratch::default(),
        )
    }
}
