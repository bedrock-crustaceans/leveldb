#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::options::Options;
use crate::table::block::{Block, BlockContents};
use crate::table::blockhandle::BlockHandle;
use crate::table::filter::SharedFilterPolicy;
use crate::table::filter_block::FilterBlockReader;
use crate::table::format::{FULL_FOOTER_LENGTH, Footer};
use crate::table::table_block::{decode_block_contents, decode_table_block, plan_block_read};
use crate::util::cmp::KeyOrder;
use crate::util::compressor::Scratch;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::{Error, ErrorKind, Result, err};
use crate::util::poll_cursor::ReadRequest;
use bytes::Bytes;
use std::sync::Arc;

/// What opening a table yields: its footer, index and filter.
pub struct TableMeta {
    pub footer: Footer,
    pub index: Block,
    pub filters: Option<FilterBlockReader>,
}

/// The result of one step of opening a table.
pub enum Opening {
    Pending(TableOpen),
    Done(TableMeta),
}

/// How much of the end of a table the first read fetches, so the footer, the index and usually
/// the filter need no further read.
pub const TAIL_READ_LEN: usize = 64 * 1024;

enum Stage {
    Tail,
    Index {
        footer: Footer,
    },
    Metaindex {
        footer: Footer,
        index: Block,
    },
    Filter {
        footer: Footer,
        index: Block,
        policy: SharedFilterPolicy,
    },
}

/// Opens a table as a sans-io state machine: [`request`](TableOpen::request) names the next read
/// and [`supply`](TableOpen::supply) takes its bytes. Reads that the first tail read covers are
/// answered without asking.
pub struct TableOpen {
    opt: Arc<Options>,
    file_size: usize,
    stage: Stage,
    request: ReadRequest,
    tail: Option<Tail>,
}

struct Tail {
    offset: u64,
    bytes: Bytes,
}

impl Tail {
    fn slice(&self, request: ReadRequest) -> Option<Bytes> {
        let start = usize::try_from(request.offset.checked_sub(self.offset)?).ok()?;
        let end = start.checked_add(request.len)?;
        crate::util::coding::slice_within(&self.bytes, start, end)
    }
}

impl TableOpen {
    pub fn start(opt: impl Into<Arc<Options>>, file_size: usize) -> Result<TableOpen> {
        Self::start_with_tail(opt.into(), file_size, TAIL_READ_LEN)
    }

    pub(crate) fn start_with_tail(
        opt: Arc<Options>,
        file_size: usize,
        tail_len: usize,
    ) -> Result<TableOpen> {
        plan_footer_read(file_size)?;
        let len = file_size.min(tail_len.max(FULL_FOOTER_LENGTH));
        Ok(TableOpen {
            opt,
            file_size,
            stage: Stage::Tail,
            request: ReadRequest {
                offset: file_size.saturating_sub(len) as u64,
                len,
            },
            tail: None,
        })
    }

    pub fn request(&self) -> ReadRequest {
        self.request
    }

    pub fn supply(mut self, data: Result<Bytes>) -> Result<Opening> {
        let stage = std::mem::replace(&mut self.stage, Stage::Tail);
        match stage {
            Stage::Tail => self.tail(data?),
            stage => self.resume(stage, data),
        }
    }

    fn resume(self, stage: Stage, data: Result<Bytes>) -> Result<Opening> {
        match stage {
            Stage::Tail => err(ErrorKind::Corruption, "table open resumed at the tail"),
            Stage::Index { footer } => self.index(footer, data?),
            Stage::Metaindex { footer, index } => self.metaindex(footer, index, data),
            Stage::Filter {
                footer,
                index,
                policy,
            } => Ok(self.filter(footer, index, policy, data)),
        }
    }

    fn pending(mut self, stage: Stage, request: ReadRequest) -> Result<Opening> {
        if let Some(bytes) = self.tail.as_ref().and_then(|tail| tail.slice(request)) {
            self.request = request;
            return self.resume(stage, Ok(bytes));
        }
        self.stage = stage;
        self.request = request;
        Ok(Opening::Pending(self))
    }

    fn tail(mut self, data: Bytes) -> Result<Opening> {
        if data.len() != self.request.len {
            return err(ErrorKind::Corruption, "truncated table footer");
        }
        let footer = parse_footer(
            data.get(data.len().saturating_sub(FULL_FOOTER_LENGTH)..)
                .unwrap_or_default(),
        )?;
        self.tail = Some(Tail {
            offset: self.request.offset,
            bytes: data,
        });
        let request = plan_block_read(&footer.index, self.file_size)?;
        self.pending(Stage::Index { footer }, request)
    }

    fn index(self, footer: Footer, data: Bytes) -> Result<Opening> {
        let index = decode_table_block(
            self.opt.cmp.clone(),
            &self.opt.compressor_list,
            self.opt.verify_checksums,
            self.request,
            data,
            &mut Scratch::default(),
        )?;
        if self.opt.filter_policy.is_none() {
            return Ok(Self::done(footer, index, None));
        }
        match plan_block_read(&footer.meta_index, self.file_size) {
            Ok(request) => self.pending(Stage::Metaindex { footer, index }, request),
            Err(e) => Ok(Self::without_filter(
                footer,
                index,
                &e.annotate("metaindex block"),
            )),
        }
    }

    fn metaindex(self, footer: Footer, index: Block, data: Result<Bytes>) -> Result<Opening> {
        let Some(policy) = self.opt.filter_policy.clone() else {
            return Ok(Self::done(footer, index, None));
        };
        let decoded = data.and_then(|data| {
            decode_table_block(
                KeyOrder::Bytewise,
                &self.opt.compressor_list,
                self.opt.verify_checksums,
                self.request,
                data,
                &mut Scratch::default(),
            )
        });
        let meta_block = match decoded {
            Ok(block) => block,
            Err(e) => {
                return Ok(Self::without_filter(
                    footer,
                    index,
                    &e.annotate("metaindex block"),
                ));
            }
        };
        let filter_name = format!("filter.{}", policy.name()).into_bytes();

        let mut meta_iter = meta_block.iter();
        meta_iter.seek_ge(&filter_name);

        let Some((_, val)) = meta_iter.entry().filter(|(key, _)| *key == filter_name) else {
            return Ok(match meta_iter.failure() {
                Ok(()) => Self::done(footer, index, None),
                Err(e) => Self::without_filter(footer, index, &e.annotate("metaindex block")),
            });
        };
        match BlockHandle::decode(val) {
            Some((location, _)) if location.size() == 0 => Ok(Self::done(footer, index, None)),
            Some((location, _)) => match plan_block_read(&location, self.file_size) {
                Ok(request) => self.pending(
                    Stage::Filter {
                        footer,
                        index,
                        policy,
                    },
                    request,
                ),
                Err(e) => Ok(Self::without_filter(
                    footer,
                    index,
                    &e.annotate("filter block"),
                )),
            },
            None => {
                let status = Error::new(
                    ErrorKind::Corruption,
                    "metaindex block: couldn't decode the filter block handle",
                );
                Ok(Self::without_filter(footer, index, &status))
            }
        }
    }

    fn filter(
        self,
        footer: Footer,
        index: Block,
        policy: SharedFilterPolicy,
        data: Result<Bytes>,
    ) -> Opening {
        let contents = data.and_then(|data| {
            decode_block_contents(
                &self.opt.compressor_list,
                self.opt.verify_checksums,
                self.request,
                data,
                &mut Scratch::default(),
            )
        });
        match contents {
            Ok(contents) => {
                let reader = FilterBlockReader::new(policy, BlockContents::from_bytes(contents));
                Self::done(footer, index, Some(reader))
            }
            Err(e) => Self::without_filter(footer, index, &e.annotate("filter block")),
        }
    }

    fn without_filter(footer: Footer, index: Block, reason: &Error) -> Opening {
        tracing::warn!("Ignoring the table's filter: {reason}");
        Self::done(footer, index, None)
    }

    fn done(footer: Footer, index: Block, filters: Option<FilterBlockReader>) -> Opening {
        Opening::Done(TableMeta {
            footer,
            index,
            filters,
        })
    }
}

/// The read that fetches the footer of a table of `file_size` bytes.
pub fn plan_footer_read(file_size: usize) -> Result<ReadRequest> {
    if file_size < FULL_FOOTER_LENGTH {
        return err(ErrorKind::Corruption, "file is too short to be an sstable");
    }
    Ok(ReadRequest {
        offset: file_size.saturating_sub(FULL_FOOTER_LENGTH) as u64,
        len: FULL_FOOTER_LENGTH,
    })
}

/// Decodes the footer from the last bytes of a table.
pub fn parse_footer(data: &[u8]) -> Result<Footer> {
    if data.len() != FULL_FOOTER_LENGTH {
        return err(ErrorKind::Corruption, "truncated table footer");
    }
    match Footer::decode(data) {
        Some(footer) => Ok(footer),
        None => err(
            ErrorKind::Corruption,
            &format!("Couldn't decode damaged footer {data:?}"),
        ),
    }
}
