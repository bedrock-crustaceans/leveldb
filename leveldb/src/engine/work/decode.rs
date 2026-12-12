use crate::options::Options;
use crate::table::block::Block;
use crate::table::table_reader::Table;
use crate::util::compressor::Scratch;
use crate::util::error::Result;
use crate::util::poll_cursor::ReadRequest;
use bytes::Bytes;

use std::sync::Arc;

pub(super) struct DecodeJob {
    pub(super) opt: Arc<Options>,
    pub(super) request: ReadRequest,
    pub(super) bytes: Bytes,
    pub(super) verify: bool,
}

impl DecodeJob {
    pub(super) fn run(&mut self) -> Result<Block> {
        Table::decode_block_with(
            &self.opt,
            self.request,
            std::mem::take(&mut self.bytes),
            self.verify,
            &mut Scratch::default(),
        )
    }
}
