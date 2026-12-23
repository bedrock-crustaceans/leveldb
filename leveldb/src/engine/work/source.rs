use crate::engine::merging_iter::MergingIter;
use crate::options::Options;
use crate::table::block_io;
use crate::table::format::BLOCK_TRAILER_LEN;
use crate::table::table_builder::StoredBlock;
use crate::table::table_reader::Table;
use crate::util::compressor::{NO_COMPRESSION, Scratch};
use crate::util::error::mismatch;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::poll_cursor::{BlockStart, Need, PollCursor, Polled, ReadRequest, Supplied};
use crate::util::types::FileNum;
use bytes::Bytes;
use rustc_hash::FxHashMap;

use std::collections::VecDeque;
use std::sync::Arc;

use super::{JobData, JobRead};

pub(super) const READAHEAD: usize = 256 * 1024;
pub(crate) const WINDOWS: usize = 32;

pub(super) struct Window {
    pub(super) file: FileNum,
    pub(super) offset: u64,
    pub(super) bytes: Bytes,
}

impl Window {
    pub(super) fn end(&self) -> u64 {
        self.offset + self.bytes.len() as u64
    }

    pub(super) fn start_of(&self, request: ReadRequest) -> Option<usize> {
        let start = usize::try_from(request.offset.checked_sub(self.offset)?).ok()?;
        (start.checked_add(request.len)? <= self.bytes.len()).then_some(start)
    }
}

pub(super) fn covers(read: &JobRead, file: FileNum, request: ReadRequest) -> bool {
    match read {
        JobRead::Range {
            file: held,
            request: range,
        } => {
            *held == file
                && range.offset <= request.offset
                && request.offset + request.len as u64 <= range.offset + range.len as u64
        }
        JobRead::Table { .. } => false,
    }
}

pub(super) fn starts_at(read: &JobRead, file: FileNum, offset: u64) -> bool {
    matches!(read, JobRead::Range { file: held, request } if *held == file && request.offset == offset)
}

pub(super) struct Source {
    pub(super) opt: Arc<Options>,
    pub(super) tables: FxHashMap<FileNum, Arc<Table>>,
    pub(super) windows: VecDeque<Window>,
    pub(super) demand: Option<JobRead>,
    pub(super) requested: Vec<JobRead>,
    pub(super) outgoing: Vec<JobRead>,
    pub(super) prefetch: bool,
    pub(super) pending: Option<Need>,
    pub(super) failed: Option<Error>,
    pub(super) scratch: Scratch,
}

impl Source {
    pub(super) fn ask(&mut self, read: JobRead) {
        if let JobRead::Range { .. } = read {
            self.requested.push(read);
        }
        self.outgoing.push(read);
    }

    pub(super) fn held(&self) -> usize {
        self.windows.len() + self.requested.len()
    }

    pub(super) fn make_room(&mut self) {
        while self.held() >= WINDOWS && !self.windows.is_empty() {
            self.windows.pop_front();
        }
    }

    pub(super) fn resolve(&mut self, need: &Need) -> Result<Option<Supplied>> {
        match *need {
            Need::Table { file, size } => {
                if let Some(table) = self.tables.get(&file) {
                    return Ok(Some(Supplied::Table(table.clone())));
                }
                let read = JobRead::Table { file, size };
                self.demand = Some(read);
                self.ask(read);
                Ok(None)
            }
            Need::Block {
                file,
                request,
                verify,
            } => {
                let Some(table) = self.tables.get(&file).cloned() else {
                    return Err(mismatch());
                };
                let found = self.windows.iter().find_map(|window| {
                    let start = window.start_of(request)?;
                    (window.file == file).then(|| (window.bytes.clone(), window.offset, start))
                });
                if let Some((bytes, window_offset, start)) = found {
                    let block = table.decode_block_from(
                        request,
                        &bytes,
                        start,
                        verify,
                        &mut self.scratch,
                    )?;
                    self.served(file, request, window_offset, bytes.len(), table.size());
                    return Ok(Some(Supplied::Block(block)));
                }
                if let Some(spliced) = self.splice(file, request) {
                    let block = table.decode_block(request, spliced, verify, &mut self.scratch)?;
                    return Ok(Some(Supplied::Block(block)));
                }
                if let Some(read) = self
                    .requested
                    .iter()
                    .find(|read| covers(read, file, request))
                {
                    self.demand = Some(*read);
                    return Ok(None);
                }
                if let Some(read) = self.tail_request(file, request) {
                    self.demand = Some(read);
                    return Ok(None);
                }
                let start = usize::try_from(request.offset).unwrap_or(usize::MAX);
                let len = READAHEAD
                    .min(table.size().saturating_sub(start))
                    .max(request.len);
                self.make_room();
                let read = JobRead::Range {
                    file,
                    request: ReadRequest {
                        offset: request.offset,
                        len,
                    },
                };
                self.demand = Some(read);
                self.ask(read);
                Ok(None)
            }
        }
    }

    pub(super) fn stored_block(&self, start: BlockStart) -> Option<StoredBlock> {
        let stored = self.windows.iter().find_map(|window| {
            let from = window
                .start_of(start.request)
                .filter(|_| window.file == start.file)?;
            let to = from.checked_add(start.request.len)?;
            crate::util::coding::slice_within(&window.bytes, from, to)
        })?;
        let kind = *stored.get(stored.len().checked_sub(BLOCK_TRAILER_LEN)?)?;
        let configured = self
            .opt
            .write_compressor
            .as_ref()
            .map_or(NO_COMPRESSION, |c| c.id().get());
        let reusable = kind == configured
            && (self.opt.compactions_verify() || block_io::stored_checksum_matches(&stored));
        reusable.then_some(StoredBlock {
            contents: start.contents,
            stored,
        })
    }

    pub(super) fn head_window(&self, file: FileNum, request: ReadRequest) -> Option<&Window> {
        self.windows.iter().find(|window| {
            window.file == file && window.offset <= request.offset && request.offset < window.end()
        })
    }

    pub(super) fn splice(&self, file: FileNum, request: ReadRequest) -> Option<Bytes> {
        let head = self.head_window(file, request)?;
        let tail_start = head.end();
        let end = request.offset.checked_add(request.len as u64)?;
        let tail = self.windows.iter().find(|window| {
            window.file == file && window.offset == tail_start && window.end() >= end
        })?;
        let from = usize::try_from(request.offset - head.offset).ok()?;
        let to = usize::try_from(end - tail.offset).ok()?;
        let mut bytes = Vec::with_capacity(request.len);
        bytes.extend_from_slice(head.bytes.get(from..)?);
        bytes.extend_from_slice(tail.bytes.get(..to)?);
        Some(Bytes::from(bytes))
    }

    pub(super) fn tail_request(&self, file: FileNum, request: ReadRequest) -> Option<JobRead> {
        let tail_start = self.head_window(file, request)?.end();
        let end = request.offset.checked_add(request.len as u64)?;
        self.requested.iter().copied().find(|read| {
            matches!(read, JobRead::Range { file: held, request: range }
                if *held == file && range.offset == tail_start
                    && range.offset + range.len as u64 >= end)
        })
    }

    pub(super) fn served(
        &mut self,
        file: FileNum,
        request: ReadRequest,
        window_offset: u64,
        window_len: usize,
        table_size: usize,
    ) {
        self.windows
            .retain(|window| window.file != file || window.end() > request.offset);
        let end = window_offset + window_len as u64;
        let used = request.offset + request.len as u64 - window_offset;
        if !self.prefetch
            || used * 2 < window_len as u64
            || end >= table_size as u64
            || self.held() >= WINDOWS
        {
            return;
        }
        let taken = self
            .windows
            .iter()
            .any(|window| window.file == file && window.offset == end)
            || self.requested.iter().any(|read| starts_at(read, file, end));
        if taken {
            return;
        }
        let remaining = table_size.saturating_sub(usize::try_from(end).unwrap_or(table_size));
        self.ask(JobRead::Range {
            file,
            request: ReadRequest {
                offset: end,
                len: READAHEAD.min(remaining),
            },
        });
    }

    pub(super) fn supply(&mut self, read: JobRead, data: Result<JobData>) {
        self.requested.retain(|asked| *asked != read);
        let wanted = self.demand == Some(read);
        if wanted {
            self.demand = None;
        }
        match (read, data) {
            (JobRead::Table { file, .. }, Ok(JobData::Table(table)))
                if table.file_num() == file =>
            {
                if self.opt.compactions_verify() && !table.has_intact_index() {
                    let message = format!("the index of table #{file} is damaged");
                    self.failed = Some(Error::new(ErrorKind::Corruption, message));
                } else {
                    self.tables.insert(file, table);
                }
            }
            (JobRead::Range { file, request }, Ok(JobData::Bytes(bytes))) => {
                self.windows.push_back(Window {
                    file,
                    offset: request.offset,
                    bytes,
                });
            }
            (_, Err(e)) if wanted => self.failed = Some(e),
            (_, Ok(_)) if wanted => self.failed = Some(mismatch()),
            (_, Err(e)) => tracing::debug!(error = %e, "a compaction read ahead failed"),
            (_, Ok(_)) => {}
        }
    }

    pub(super) fn drive(&mut self, input: &mut MergingIter, mut poll: Polled) -> bool {
        while let Err(need) = poll {
            let supplied = match self.resolve(&need) {
                Ok(Some(supplied)) => Ok(supplied),
                Ok(None) => {
                    self.pending = Some(need);
                    return false;
                }
                Err(e) => Err(e),
            };
            poll = input.supply(supplied);
        }
        true
    }

    pub(super) fn resume(&mut self, input: &mut MergingIter) -> bool {
        let Some(need) = self.pending.take() else {
            return true;
        };
        let supplied = match self.failed.take() {
            Some(e) => Err(e),
            None => match self.resolve(&need) {
                Ok(Some(supplied)) => Ok(supplied),
                Ok(None) => {
                    self.demand = None;
                    self.outgoing.clear();
                    Err(Error::new(
                        ErrorKind::Corruption,
                        "a compaction read returned less than was asked for",
                    ))
                }
                Err(e) => Err(e),
            },
        };
        let poll = input.supply(supplied);
        self.drive(input, poll)
    }
}
