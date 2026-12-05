#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use super::{BLOCK_SIZE, Dropped, HEADER_SIZE, RecordType};
use crate::util::crc::{self, unmask_crc};
use crate::util::error::{Error, ErrorKind};

const COMPACT_THRESHOLD: usize = 64 * 1024;

/// What a [`LogDecoder`] has for the caller.
pub enum Next<'a> {
    /// The next complete record.
    Record(&'a [u8]),
    /// The bytes fed so far end inside a record: feed more, or call `finish`.
    NeedMore,
    /// Every byte was decoded and the input is finished.
    Eof,
}

enum Physical {
    Record(RecordType, usize, usize),
    NeedMore,
    Eof,
    Bad,
}

#[derive(Clone, Copy)]
enum ResyncReason {
    BadLength,
    ZeroPadding,
    Checksum { record_len: usize },
}

struct Resync {
    reason: ResyncReason,
    wanted: usize,
    drained: usize,
}

/// Decodes a write-ahead log or MANIFEST from bytes fed in chunks of any size, skipping stretches
/// that hold no valid record and reporting them as [`Dropped`].
#[allow(clippy::struct_excessive_bools)]
pub struct LogDecoder {
    buf: Vec<u8>,
    pos: usize,
    finished: bool,
    block_offset: usize,
    pub(super) block_size: usize,
    checksums: bool,
    offset_in_file: usize,
    dropped: Vec<Dropped>,
    last_record_end: usize,
    record: Vec<u8>,
    in_fragmented_record: bool,
    delivered: bool,
    resync: Option<Resync>,
}

impl LogDecoder {
    pub fn new(checksums: bool) -> LogDecoder {
        LogDecoder {
            buf: Vec::new(),
            pos: 0,
            finished: false,
            block_offset: 0,
            block_size: BLOCK_SIZE,
            checksums,
            offset_in_file: 0,
            dropped: Vec::new(),
            last_record_end: 0,
            record: Vec::new(),
            in_fragmented_record: false,
            delivered: false,
            resync: None,
        }
    }

    pub fn feed(&mut self, bytes: &[u8]) {
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        } else if self.pos >= COMPACT_THRESHOLD {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        self.buf.extend_from_slice(bytes);
    }

    pub fn finish(&mut self) {
        self.finished = true;
    }

    /// Takes the stretches skipped so far.
    pub fn take_dropped(&mut self) -> Vec<Dropped> {
        std::mem::take(&mut self.dropped)
    }

    /// The offset in the log just past the last record returned.
    pub fn last_record_end(&self) -> usize {
        self.last_record_end
    }

    pub fn next_record(&mut self) -> Next<'_> {
        if self.delivered {
            self.record.clear();
            self.in_fragmented_record = false;
            self.delivered = false;
        }
        loop {
            let pending = self.record.len();
            match self.next_physical() {
                Physical::NeedMore => return Next::NeedMore,
                Physical::Eof => return Next::Eof,
                Physical::Record(RecordType::Full, start, length) => {
                    if self.in_fragmented_record && pending > 0 {
                        self.report(pending, "partial record without end(1)");
                        self.record.clear();
                    }
                    self.last_record_end = self.offset_in_file;
                    self.delivered = true;
                    return Next::Record(payload(&self.buf, start, length));
                }
                Physical::Record(RecordType::Last, start, length) => {
                    if !self.in_fragmented_record {
                        self.report(length, "missing start of fragmented record(2)");
                        continue;
                    }
                    self.record
                        .extend_from_slice(payload(&self.buf, start, length));
                    self.last_record_end = self.offset_in_file;
                    self.delivered = true;
                    return Next::Record(&self.record);
                }
                Physical::Record(RecordType::First, start, length) => {
                    if self.in_fragmented_record && pending > 0 {
                        self.report(pending, "partial record without end(2)");
                        self.record.clear();
                    }
                    self.in_fragmented_record = true;
                    self.record
                        .extend_from_slice(payload(&self.buf, start, length));
                }
                Physical::Record(RecordType::Middle, start, length) => {
                    if self.in_fragmented_record {
                        self.record
                            .extend_from_slice(payload(&self.buf, start, length));
                    } else {
                        self.report(length, "missing start of fragmented record(1)");
                    }
                }
                Physical::Bad => {
                    if self.in_fragmented_record {
                        self.report(self.record.len(), "error in middle of record");
                    }
                    self.record.clear();
                    self.in_fragmented_record = false;
                }
            }
        }
    }

    fn report(&mut self, bytes: usize, reason: &str) {
        self.dropped.push(Dropped {
            bytes,
            reason: Error::new(ErrorKind::Corruption, reason),
        });
    }

    fn available(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn block_left(&self) -> usize {
        self.block_size.saturating_sub(self.block_offset)
    }

    fn short(&self) -> Physical {
        if self.finished {
            Physical::Eof
        } else {
            Physical::NeedMore
        }
    }

    fn start_resync(&mut self, reason: ResyncReason) {
        self.resync = Some(Resync {
            reason,
            wanted: self.block_left(),
            drained: 0,
        });
        self.block_offset = 0;
    }

    fn advance_resync(&mut self) -> Option<Physical> {
        let resync = self.resync.as_mut()?;
        let take = self
            .buf
            .len()
            .saturating_sub(self.pos)
            .min(resync.wanted.saturating_sub(resync.drained));
        self.pos = self.pos.saturating_add(take);
        self.offset_in_file = self.offset_in_file.saturating_add(take);
        resync.drained = resync.drained.saturating_add(take);
        let complete = resync.drained == resync.wanted;
        if !complete && !self.finished {
            return Some(Physical::NeedMore);
        }
        let Resync {
            reason,
            wanted,
            drained,
        } = self.resync.take()?;
        Some(match reason {
            ResyncReason::BadLength => {
                if drained < wanted {
                    Physical::Eof
                } else {
                    self.report(HEADER_SIZE.saturating_add(drained), "bad record length");
                    Physical::Bad
                }
            }
            ResyncReason::ZeroPadding => Physical::Bad,
            ResyncReason::Checksum { record_len } => {
                self.report(
                    HEADER_SIZE
                        .saturating_add(record_len)
                        .saturating_add(drained),
                    "checksum mismatch",
                );
                Physical::Bad
            }
        })
    }

    fn next_physical(&mut self) -> Physical {
        if let Some(outcome) = self.advance_resync() {
            return outcome;
        }

        if self.block_left() < HEADER_SIZE {
            let trailer = self.block_left();
            if self.available() < trailer {
                return self.short();
            }
            self.pos = self.pos.saturating_add(trailer);
            self.offset_in_file = self.offset_in_file.saturating_add(trailer);
            self.block_offset = 0;
        }

        if self.available() < HEADER_SIZE {
            return self.short();
        }
        let Some(&[c0, c1, c2, c3, l0, l1, typ]) =
            self.buf.get(self.pos..self.pos.saturating_add(HEADER_SIZE))
        else {
            return self.short();
        };
        let checksum = u32::from_le_bytes([c0, c1, c2, c3]);
        let length = usize::from(u16::from_le_bytes([l0, l1]));

        if length > self.block_left().saturating_sub(HEADER_SIZE) {
            self.consume_header();
            self.start_resync(ResyncReason::BadLength);
            return self.next_physical();
        }

        if typ == 0 && length == 0 {
            self.consume_header();
            self.start_resync(ResyncReason::ZeroPadding);
            return self.next_physical();
        }

        if self.available() < HEADER_SIZE.saturating_add(length) {
            return self.short();
        }
        self.consume_header();
        let payload_start = self.pos;
        self.pos = self.pos.saturating_add(length);
        self.block_offset = self.block_offset.saturating_add(length);
        self.offset_in_file = self.offset_in_file.saturating_add(length);

        if self.checksums
            && !check_integrity(typ, payload(&self.buf, payload_start, length), checksum)
        {
            self.start_resync(ResyncReason::Checksum { record_len: length });
            return self.next_physical();
        }

        match RecordType::try_from(typ) {
            Ok(t) => Physical::Record(t, payload_start, length),
            Err(typ) => {
                self.report(length, &format!("unknown record type {typ}"));
                Physical::Bad
            }
        }
    }

    fn consume_header(&mut self) {
        self.pos = self.pos.saturating_add(HEADER_SIZE);
        self.block_offset = self.block_offset.saturating_add(HEADER_SIZE);
        self.offset_in_file = self.offset_in_file.saturating_add(HEADER_SIZE);
    }
}

fn payload(buf: &[u8], start: usize, length: usize) -> &[u8] {
    buf.get(start..start.saturating_add(length))
        .unwrap_or_default()
}

fn check_integrity(typ: u8, data: &[u8], expected: u32) -> bool {
    let mut digest = crc::digest();
    digest.update(&[typ]);
    digest.update(data);
    unmask_crc(expected) == digest.finalize()
}

#[cfg(test)]
mod tests {
    use super::super::LogWriter;
    use super::*;

    fn build(records: &[Vec<u8>], block_size: usize) -> Vec<u8> {
        let mut writer = LogWriter::new();
        writer.block_size = block_size;
        for record in records {
            writer.add_record(record);
        }
        writer.take_buffered()
    }

    #[test]
    fn test_full_record_is_borrowed_from_the_fed_bytes_without_a_second_copy() {
        let bytes = build(&[b"alpha".to_vec(), b"beta".to_vec()], BLOCK_SIZE);
        let mut decoder = LogDecoder::new(true);
        decoder.feed(&bytes);
        let Next::Record(first) = decoder.next_record() else {
            panic!("a record");
        };
        assert_eq!(first, b"alpha");
        let Next::Record(second) = decoder.next_record() else {
            panic!("a record");
        };
        assert_eq!(second, b"beta");
        assert_eq!(decoder.record.capacity(), 0);
    }

    #[test]
    fn test_fragmented_record_is_reassembled_once() {
        let big = vec![7_u8; 100];
        let bytes = build(std::slice::from_ref(&big), 40);
        let mut decoder = LogDecoder::new(true);
        decoder.block_size = 40;
        decoder.feed(&bytes);
        let Next::Record(record) = decoder.next_record() else {
            panic!("a record");
        };
        assert_eq!(record, big.as_slice());
    }

    fn decode(bytes: &[u8], chunk: usize, block_size: usize) -> (Vec<Vec<u8>>, Vec<usize>, usize) {
        let mut decoder = LogDecoder::new(true);
        decoder.block_size = block_size;
        let mut records = Vec::new();
        let mut fed = 0;
        loop {
            match decoder.next_record() {
                Next::Record(record) => records.push(record.to_vec()),
                Next::Eof => break,
                Next::NeedMore => {
                    if fed == bytes.len() {
                        decoder.finish();
                    } else {
                        let end = (fed + chunk).min(bytes.len());
                        decoder.feed(&bytes[fed..end]);
                        fed = end;
                    }
                }
            }
        }
        let dropped = decoder.take_dropped().iter().map(|d| d.bytes).collect();
        (records, dropped, decoder.last_record_end())
    }

    fn sample_records() -> Vec<Vec<u8>> {
        (0..40)
            .map(|i| vec![u8::try_from(i).unwrap(); (i * 7) % 53])
            .collect()
    }

    #[test]
    fn test_decoder_output_is_independent_of_chunking() {
        let block_size = HEADER_SIZE + 20;
        let log = build(&sample_records(), block_size);
        let whole = decode(&log, log.len(), block_size);
        assert_eq!(whole.0, sample_records());
        for chunk in [1, 2, 3, 7, 19, 64] {
            assert_eq!(decode(&log, chunk, block_size), whole, "chunk {chunk}");
        }
    }

    #[test]
    fn test_decoder_corruption_is_independent_of_chunking() {
        let block_size = HEADER_SIZE + 20;
        let mut log = build(&sample_records(), block_size);
        for at in [9, 50, 140, 300] {
            log[at] ^= 0xff;
        }
        let tail = log.len() - 5;
        log.truncate(tail);
        let whole = decode(&log, log.len(), block_size);
        assert_ne!(whole.1.len(), 0);
        for chunk in [1, 2, 3, 7, 19, 64] {
            assert_eq!(decode(&log, chunk, block_size), whole, "chunk {chunk}");
        }
    }
}
