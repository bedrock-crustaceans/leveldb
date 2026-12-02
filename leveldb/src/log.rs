//! A log consists of a number of blocks.
//! A block consists of a number of records and an optional trailer (filler).
//! A record is a bytestring: `[checksum: u32, length: u16, type: u8, data: [u8]]`.
//! `checksum` is the masked CRC32C of type and data; `type` is one of
//! `RecordType::{Full, First, Middle, Last}`.

use crate::util::crc::{self, mask_crc};
use crate::util::error::Error;
#[cfg(test)]
use crate::util::error::Result;

mod decoder;

pub use decoder::{LogDecoder, Next};

#[cfg(test)]
use std::io::Read;

use integer_encoding::FixedInt;

const BLOCK_SIZE: usize = 32 * 1024;
const HEADER_SIZE: usize = 4 + 2 + 1;

#[derive(Clone, Copy)]
pub enum RecordType {
    Full = 1,
    First = 2,
    Middle = 3,
    Last = 4,
}

impl TryFrom<u8> for RecordType {
    /// The unknown type byte.
    type Error = u8;

    fn try_from(typ: u8) -> std::result::Result<RecordType, u8> {
        match typ {
            1 => Ok(RecordType::Full),
            2 => Ok(RecordType::First),
            3 => Ok(RecordType::Middle),
            4 => Ok(RecordType::Last),
            _ => Err(typ),
        }
    }
}

/// A stretch of the log that `LogReader` skipped because it did not hold a valid record.
#[derive(Debug)]
pub struct Dropped {
    pub bytes: usize,
    pub reason: Error,
}

pub struct LogWriter {
    dst: Vec<u8>,
    current_block_offset: usize,
    /// Always `BLOCK_SIZE` outside tests, which shrink it to cross block boundaries with small
    /// records.
    block_size: usize,
}

impl Default for LogWriter {
    fn default() -> LogWriter {
        LogWriter::new()
    }
}

impl LogWriter {
    pub fn new() -> LogWriter {
        LogWriter {
            dst: Vec::new(),
            current_block_offset: 0,
            block_size: BLOCK_SIZE,
        }
    }

    /// `new_with_off` opens a writer that appends at `off` in an existing log file. The file must
    /// have the default block size.
    pub fn new_with_off(off: usize) -> LogWriter {
        let mut w = LogWriter::new();
        w.current_block_offset = off % BLOCK_SIZE;
        w
    }

    pub fn add_record(&mut self, mut record: &[u8]) {
        let mut first_frag = true;
        // Runs at least once: an empty record is written as a zero-length FULL record.
        loop {
            assert!(self.block_size > HEADER_SIZE);

            let space_left = self.block_size - self.current_block_offset;

            // Fill up block; go to next block.
            if space_left < HEADER_SIZE {
                self.dst
                    .extend_from_slice(&[0, 0, 0, 0, 0, 0][0..space_left]);
                self.current_block_offset = 0;
            }

            let avail_for_data = self.block_size - self.current_block_offset - HEADER_SIZE;

            let data_frag_len = if record.len() < avail_for_data {
                record.len()
            } else {
                avail_for_data
            };

            let recordtype = if first_frag && data_frag_len == record.len() {
                RecordType::Full
            } else if first_frag {
                RecordType::First
            } else if data_frag_len == record.len() {
                RecordType::Last
            } else {
                RecordType::Middle
            };

            self.emit_record(recordtype, record, data_frag_len);
            record = &record[data_frag_len..];
            first_frag = false;
            if record.is_empty() {
                break;
            }
        }
    }

    fn emit_record(&mut self, t: RecordType, data: &[u8], len: usize) {
        let encoded_len = u16::try_from(len).expect("fragment length exceeds the u16 length field");

        let mut digest = crc::digest();
        digest.update(&[t as u8]);
        digest.update(&data[0..len]);

        let chksum = mask_crc(digest.finalize());

        let mut header = [0u8; HEADER_SIZE];
        header[0..4].copy_from_slice(&chksum.encode_fixed_light());
        header[4..6].copy_from_slice(&encoded_len.encode_fixed_light());
        header[6] = t as u8;
        self.dst.extend_from_slice(&header);
        self.dst.extend_from_slice(&data[0..len]);

        self.current_block_offset += HEADER_SIZE + len;
    }

    pub fn swap_buffer(&mut self, spare: Vec<u8>) -> Vec<u8> {
        std::mem::replace(&mut self.dst, spare)
    }

    pub fn take_buffered(&mut self) -> Vec<u8> {
        let capacity = self.dst.len();
        std::mem::replace(&mut self.dst, Vec::with_capacity(capacity))
    }
}

#[cfg(test)]
pub struct LogReader<R: Read> {
    src: R,
    decoder: LogDecoder,
    chunk: Vec<u8>,
}

#[cfg(test)]
impl<R: Read> LogReader<R> {
    pub fn new(src: R, chksum: bool) -> LogReader<R> {
        LogReader {
            src,
            decoder: LogDecoder::new(chksum),
            chunk: vec![0; BLOCK_SIZE],
        }
    }

    pub fn take_dropped(&mut self) -> Vec<Dropped> {
        self.decoder.take_dropped()
    }

    pub fn last_record_end(&self) -> usize {
        self.decoder.last_record_end()
    }

    pub fn read(&mut self, dst: &mut Vec<u8>) -> Result<bool> {
        dst.clear();
        loop {
            match self.decoder.next_record() {
                Next::Record(record) => {
                    dst.extend_from_slice(record);
                    return Ok(true);
                }
                Next::Eof => return Ok(false),
                Next::NeedMore => {
                    let n = self.src.read(&mut self.chunk)?;
                    if n == 0 {
                        self.decoder.finish();
                    } else {
                        self.decoder.feed(&self.chunk[..n]);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_crc_sanity() {
        assert_eq!(0x8a91_36aa, crc::crc32([0_u8; 32]));
        assert_eq!(0x62a8_ab43, crc::crc32([0xff_u8; 32]));
    }

    #[test]
    fn test_writer() {
        let data = &[
            "hello world. My first log entry.",
            "and my second",
            "and my third",
        ];
        let mut lw = LogWriter::new();
        let total_len = data.iter().fold(0, |l, d| l + d.len());

        for d in data {
            lw.add_record(d.as_bytes());
        }

        assert_eq!(lw.current_block_offset, total_len + 3 * super::HEADER_SIZE);
    }

    #[test]
    fn test_writer_append() {
        let data = &[
            "hello world. My first log entry.",
            "and my second",
            "and my third",
        ];

        let mut lw = LogWriter::new();
        for d in data {
            lw.add_record(d.as_bytes());
        }
        let old = lw.dst;

        let offset = data[0].len() + super::HEADER_SIZE;
        let mut lw = LogWriter::new_with_off(offset);
        for d in &data[1..] {
            lw.add_record(d.as_bytes());
        }
        assert_eq!(old[offset..], lw.dst);
    }

    #[test]
    fn test_reader_last_record_end() {
        let mut lw = LogWriter::new();
        lw.add_record(b"first");
        lw.add_record(&vec![b'x'; BLOCK_SIZE + 100]);
        let log = lw.dst;
        let end_of_first = HEADER_SIZE + 5;

        let read_to_end = |bytes: &[u8]| {
            let mut lr = LogReader::new(bytes, true);
            let mut dst = vec![];
            while lr.read(&mut dst).unwrap() {}
            lr.last_record_end()
        };
        assert_eq!(read_to_end(&log), log.len());
        assert_eq!(read_to_end(&log[..log.len() - 1]), end_of_first);
        assert_eq!(read_to_end(&log[..end_of_first + 3]), end_of_first);

        let mut corrupt = log.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xff;
        assert_eq!(read_to_end(&corrupt), end_of_first);

        // A record ending 3 bytes before a block boundary: the writer pads only when the next
        // record starts, so the log ends right after it.
        let mut lw = LogWriter::new();
        lw.add_record(&vec![b'y'; BLOCK_SIZE - HEADER_SIZE - 3]);
        let near_boundary = lw.dst;
        assert_eq!(near_boundary.len(), BLOCK_SIZE - 3);
        assert_eq!(read_to_end(&near_boundary), near_boundary.len());

        // Trailer padding with no record after it (a crash right after padding the block).
        let mut padded = near_boundary.clone();
        padded.extend_from_slice(&[0; 3]);
        assert_eq!(read_to_end(&padded), near_boundary.len());
    }

    #[test]
    fn test_reader() {
        let data = [
            "abcdefghi".as_bytes().to_vec(),    // fits one block of 17
            "123456789012".as_bytes().to_vec(), // spans two blocks of 17
            "0101010101010101010101".as_bytes().to_vec(),
        ]; // spans three blocks of 17
        let mut lw = LogWriter::new();
        lw.block_size = super::HEADER_SIZE + 10;

        for e in &data {
            lw.add_record(e);
        }

        assert_eq!(lw.dst.len(), 93);
        // Corrupt first record.
        lw.dst[2] += 1;

        let mut lr = LogReader::new(lw.dst.as_slice(), true);
        lr.decoder.block_size = super::HEADER_SIZE + 10;
        let mut dst = Vec::with_capacity(128);

        // The first record is corrupted: the reader detects the bad checksum,
        // drops it, resyncs to the next block boundary and returns the next
        // valid record. Corruption no longer aborts the whole read.
        let mut i = 1;
        loop {
            match lr.read(&mut dst) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => panic!("{e}"),
            }

            assert_eq!(dst, data[i]);
            i += 1;
        }
        assert_eq!(i, data.len());
    }

    /// Build a log buffer from `records` using the given block size.
    fn build_log(records: &[&[u8]], block_size: usize) -> Vec<u8> {
        let mut lw = LogWriter::new();
        lw.block_size = block_size;
        for r in records {
            lw.add_record(r);
        }
        lw.dst
    }

    /// Read all records, returning them. `max_iters` bounds the number of read
    /// calls so a reader that fails to make forward progress (e.g. a
    /// reintroduced infinite loop) fails the test fast instead of hanging.
    fn read_all(buf: &[u8], block_size: usize, max_iters: usize) -> Vec<Vec<u8>> {
        read_all_reporting(buf, block_size, max_iters).0
    }

    /// Like `read_all`, but also returns the reader's dropped-bytes report: the total number of
    /// bytes dropped and the concatenated reasons, like `log_test.cc`'s `ReportCollector`.
    fn read_all_reporting(
        buf: &[u8],
        block_size: usize,
        max_iters: usize,
    ) -> (Vec<Vec<u8>>, usize, String) {
        let mut lr = LogReader::new(buf, true);
        lr.decoder.block_size = block_size;
        let mut out = vec![];
        let mut dst = Vec::with_capacity(256);
        for _ in 0..max_iters {
            match lr.read(&mut dst) {
                Ok(false) => {
                    let dropped = lr.take_dropped();
                    let bytes = dropped.iter().map(|d| d.bytes).sum();
                    let message = dropped.iter().map(|d| d.reason.to_string()).collect();
                    return (out, bytes, message);
                }
                Ok(true) => out.push(dst.clone()),
                Err(e) => panic!("unexpected read error: {e}"),
            }
        }
        panic!("reader did not terminate within {max_iters} iterations");
    }

    /// A source that returns at most `max_read` bytes per read. If `fail_at_end` is set, the
    /// first read after `data` is exhausted fails; reads after that return EOF.
    struct ShortReads<'a> {
        data: &'a [u8],
        max_read: usize,
        fail_at_end: bool,
    }

    impl Read for ShortReads<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.data.is_empty() && self.fail_at_end {
                self.fail_at_end = false;
                return Err(std::io::Error::other("read error"));
            }
            let n = buf.len().min(self.max_read).min(self.data.len());
            buf[..n].copy_from_slice(&self.data[..n]);
            self.data = &self.data[n..];
            Ok(n)
        }
    }

    /// Builds a log whose first record is corrupt, followed by a record in the same block, a
    /// record spilling 5 bytes into the second block, and a final intact record.
    fn log_with_corrupt_first_block() -> Vec<u8> {
        let mut lw = LogWriter::new();
        lw.add_record(b"corrupt");
        lw.add_record(b"same-block");
        let spill = BLOCK_SIZE - lw.current_block_offset - HEADER_SIZE + 5;
        lw.add_record(&big_string(b"p", spill));
        lw.add_record(b"survivor");
        let mut buf = lw.dst;
        buf[0] ^= 0xff;
        buf
    }

    #[test]
    fn test_reader_resyncs_across_short_reads() {
        let buf = log_with_corrupt_first_block();
        let mut lr = LogReader::new(
            ShortReads {
                data: &buf,
                max_read: 100,
                fail_at_end: false,
            },
            true,
        );
        let mut dst = vec![];
        let mut got = vec![];
        while lr.read(&mut dst).unwrap() {
            got.push(dst.clone());
            assert!(got.len() < 10, "reader did not terminate");
        }
        assert_eq!(got, vec![b"survivor".to_vec()]);
        // The whole first block, then the orphaned 5-byte LAST fragment in the second.
        let dropped: usize = lr.take_dropped().iter().map(|d| d.bytes).sum();
        assert_eq!(dropped, BLOCK_SIZE + 5);
    }

    #[test]
    fn test_reader_resync_propagates_read_error() {
        let buf = log_with_corrupt_first_block();
        let mut lr = LogReader::new(
            ShortReads {
                // Fail while discarding the rest of the block after the corrupt first record.
                data: &buf[..HEADER_SIZE + b"corrupt".len()],
                max_read: BLOCK_SIZE,
                fail_at_end: true,
            },
            true,
        );
        assert!(lr.read(&mut vec![]).is_err());
    }

    #[test]
    fn test_reader_roundtrip_multiple() {
        // Regression: many records, some spanning multiple small blocks, must
        // round-trip exactly.
        let bs = super::HEADER_SIZE + 10;
        let records: Vec<Vec<u8>> = vec![
            b"a".to_vec(),
            b"abcdefghi".to_vec(),
            b"123456789012".to_vec(),
            b"0101010101010101010101".to_vec(),
            b"final".to_vec(),
        ];
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let buf = build_log(&refs, bs);
        let got = read_all(&buf, bs, 1000);
        assert_eq!(got, records);
    }

    #[test]
    fn test_reader_truncated_tail() {
        // A record truncated at the tail (writer crashed mid-record) must be
        // handled as a clean EOF: earlier records read back, no panic, no hang.
        let bs = super::HEADER_SIZE + 10;
        let records: Vec<&[u8]> = vec![b"hello", b"world"];
        let mut buf = build_log(&records, bs);
        // Chop off the last few bytes of the final record's payload/header.
        buf.truncate(buf.len() - 3);

        let got = read_all(&buf, bs, 1000);
        // The first record survives; the truncated tail is dropped cleanly.
        assert_eq!(got, vec![b"hello".to_vec()]);
    }

    #[test]
    fn test_reader_unknown_type_no_infinite_loop() {
        // An unknown record type byte must be reported/resynced, not spin
        // forever. We bound the read calls so a regression hangs the test only
        // up to max_iters, then fails.
        let bs = super::HEADER_SIZE + 10;
        let records: Vec<&[u8]> = vec![b"abcdefghi", b"second"];
        let mut buf = build_log(&records, bs);
        // Corrupt the type byte (offset 6) of the first record to an unknown
        // value, and fix nothing else: the checksum will also fail, but the
        // resync path must still guarantee forward progress.
        buf[6] = 99;

        // Must terminate; should still recover the second record.
        let got = read_all(&buf, bs, 1000);
        assert_eq!(got, vec![b"second".to_vec()]);
    }

    #[test]
    fn test_reader_corrupt_length_dropped() {
        // A record whose length field exceeds the remaining block is dropped as
        // a bad record; the reader resyncs and continues with later records.
        let bs = super::HEADER_SIZE + 10;
        let records: Vec<&[u8]> = vec![b"abcdefghi", b"second"];
        let mut buf = build_log(&records, bs);
        // Bump the length field (offset 4..6, little-endian) of the first
        // record to something larger than the block can hold.
        buf[4] = 0xff;
        buf[5] = 0xff;

        let got = read_all(&buf, bs, 1000);
        // First record dropped via the length sanity check; second survives.
        assert_eq!(got, vec![b"second".to_vec()]);
    }

    // ---- ports of the upstream log reader/writer test suite below ----

    /// Build a string of length `n` by repeating `partial`.
    fn big_string(partial: &[u8], n: usize) -> Vec<u8> {
        let mut result = Vec::with_capacity(n);
        while result.len() < n {
            result.extend_from_slice(partial);
        }
        result.truncate(n);
        result
    }

    /// Recompute and patch the checksum header (bytes 0..4) at `header_offset` for a
    /// `len`-byte payload, after the type byte (offset+6) has been tampered with in a test.
    fn fix_checksum(buf: &mut [u8], header_offset: usize, len: usize) {
        let mut digest = crc::digest();
        digest.update(&buf[header_offset + 6..header_offset + 6 + 1 + len]);
        let crc = mask_crc(digest.finalize());
        buf[header_offset..header_offset + 4].copy_from_slice(&crc.encode_fixed_vec());
    }

    #[test]
    fn test_cpp_port_log_empty() {
        let got = read_all(&[], BLOCK_SIZE, 10);
        assert_eq!(got.len(), 0);
    }

    #[test]
    fn test_cpp_port_log_read_write() {
        let bs = BLOCK_SIZE;
        let records: Vec<&[u8]> = vec![b"foo", b"bar", b"", b"xxxx"];
        let buf = build_log(&records, bs);
        let mut lr = LogReader::new(buf.as_slice(), true);
        let mut dst = Vec::new();
        for want in &records {
            assert!(lr.read(&mut dst).unwrap());
            assert_eq!(&dst, want);
        }
        // EOF, and reads at EOF keep working (don't error/panic).
        assert!(!lr.read(&mut dst).unwrap());
        assert!(!lr.read(&mut dst).unwrap());
    }

    #[test]
    fn test_writer_empty_record() {
        let mut lw = LogWriter::new();
        lw.add_record(&[]);
        assert_eq!(lw.current_block_offset, HEADER_SIZE);

        let mut header = mask_crc(crc::crc32([RecordType::Full as u8])).encode_fixed_vec();
        header.extend_from_slice(&[0, 0, RecordType::Full as u8]);
        assert_eq!(lw.dst, header);
    }

    // Record count bounded down from the reference test's 100000 to keep this fast.
    #[test]
    fn test_cpp_port_log_many_blocks() {
        const N: usize = 2000;
        let records: Vec<Vec<u8>> = (0..N).map(|i| format!("{i}.").into_bytes()).collect();
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let buf = build_log(&refs, BLOCK_SIZE);
        let got = read_all(&buf, BLOCK_SIZE, N + 10);
        assert_eq!(got, records);
    }

    #[test]
    fn test_cpp_port_log_fragmentation() {
        let records: Vec<Vec<u8>> = vec![
            b"small".to_vec(),
            big_string(b"medium", 50000),
            big_string(b"large", 100_000),
        ];
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let buf = build_log(&refs, BLOCK_SIZE);
        let got = read_all(&buf, BLOCK_SIZE, 100);
        assert_eq!(got, records);
    }

    #[test]
    fn test_cpp_port_log_marginal_trailer() {
        let n = BLOCK_SIZE - 2 * HEADER_SIZE;
        let first = big_string(b"foo", n);
        let mut lw = LogWriter::new();
        lw.add_record(&first);
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE);
        lw.add_record(&[]);
        lw.add_record(b"bar");
        let buf = lw.dst;

        let got = read_all(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![first, vec![], b"bar".to_vec()]);
    }

    #[test]
    fn test_cpp_port_log_marginal_trailer2() {
        let n = BLOCK_SIZE - 2 * HEADER_SIZE;
        let first = big_string(b"foo", n);
        let mut lw = LogWriter::new();
        lw.add_record(&first);
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE);
        lw.add_record(b"bar");
        let buf = lw.dst;

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![first, b"bar".to_vec()]);
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    #[test]
    fn test_cpp_port_log_short_trailer() {
        let n = BLOCK_SIZE - 2 * HEADER_SIZE + 4;
        let first = big_string(b"foo", n);
        let mut lw = LogWriter::new();
        lw.add_record(&first);
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE + 4);
        lw.add_record(&[]);
        lw.add_record(b"bar");
        let buf = lw.dst;

        let got = read_all(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![first, vec![], b"bar".to_vec()]);
    }

    #[test]
    fn test_cpp_port_log_aligned_eof() {
        let n = BLOCK_SIZE - 2 * HEADER_SIZE + 4;
        let first = big_string(b"foo", n);
        let mut lw = LogWriter::new();
        lw.add_record(&first);
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE + 4);
        let buf = lw.dst;

        let got = read_all(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![first]);
    }

    #[test]
    fn test_cpp_port_log_open_for_append() {
        let mut lw = LogWriter::new();
        lw.add_record(b"hello");
        let off = lw.current_block_offset;
        let written_so_far = lw.dst.clone();

        // ReopenForAppend: a fresh writer over the same backing store, positioned at the
        // previously-written offset.
        let mut lw2 = LogWriter::new_with_off(off);
        lw2.add_record(b"world");
        let mut buf = written_so_far;
        buf.extend_from_slice(&lw2.dst);

        let got = read_all(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![b"hello".to_vec(), b"world".to_vec()]);
    }

    // `LogReader::read` deliberately surfaces a real I/O error as `Err(..)` instead of silently
    // swallowing it as EOF (see `read`'s doc-comment), so callers can distinguish "log ended
    // cleanly" from "the log is broken here".
    #[test]
    fn test_cpp_port_log_read_error() {
        struct ErrOnceThenEof {
            errored: bool,
        }
        impl Read for ErrOnceThenEof {
            fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
                if self.errored {
                    Ok(0)
                } else {
                    self.errored = true;
                    Err(std::io::Error::other("read error"))
                }
            }
        }
        let mut lr = LogReader::new(ErrOnceThenEof { errored: false }, true);
        let mut dst = Vec::new();
        assert!(lr.read(&mut dst).is_err());
    }

    #[test]
    fn test_cpp_port_log_bad_record_type() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        buf[6] += 100;
        fix_checksum(&mut buf, 0, 3);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got.len(), 0);
        assert_eq!(dropped_bytes, 3);
        assert!(message.contains("unknown record type"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_truncated_trailing_record_is_ignored() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        // Drop all payload as well as a header byte.
        buf.truncate(buf.len() - 4);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got.len(), 0);
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    #[test]
    fn test_cpp_port_log_bad_length() {
        let payload_size = BLOCK_SIZE - HEADER_SIZE;
        let mut lw = LogWriter::new();
        lw.add_record(&big_string(b"bar", payload_size));
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        // Corrupt the length's least-significant byte (header offset 4) of the first record.
        buf[4] = buf[4].wrapping_add(1);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![b"foo".to_vec()]);
        assert_eq!(dropped_bytes, BLOCK_SIZE);
        assert!(message.contains("bad record length"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_bad_length_at_end_is_ignored() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        buf.truncate(buf.len() - 1);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got.len(), 0);
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    // A length running past the end of the log's last block is a torn write, not corruption.
    #[test]
    fn test_log_length_past_end_of_last_block_is_ignored() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        lw.add_record(b"bar");
        let mut buf = lw.dst;
        let second_header = HEADER_SIZE + 3;
        buf[second_header + 4] = 0xff;
        buf[second_header + 5] = 0xff;

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![b"foo".to_vec()]);
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    #[test]
    fn test_cpp_port_log_checksum_mismatch() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        buf[0] = buf[0].wrapping_add(10);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got.len(), 0);
        assert_eq!(dropped_bytes, 10);
        assert!(message.contains("checksum mismatch"), "{message}");
    }

    #[test]
    fn test_log_zero_padding_is_skipped_silently() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        buf.resize(2 * BLOCK_SIZE + 100, 0);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![b"foo".to_vec()]);
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    // This test and its First/Last/Full siblings below cover `in_fragmented_record` in
    // `LogReader::read`: an isolated MIDDLE/LAST record with no preceding FIRST (outside the
    // initial-offset-seek `resyncing` case) must not be mishandled.
    #[test]
    fn test_cpp_port_log_unexpected_middle_type() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        buf[6] = RecordType::Middle as u8;
        fix_checksum(&mut buf, 0, 3);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(
            got.is_empty(),
            "orphaned MIDDLE must not surface as a record: {got:?}"
        );
        assert_eq!(dropped_bytes, 3);
        assert!(message.contains("missing start"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_unexpected_last_type() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        let mut buf = lw.dst;
        buf[6] = RecordType::Last as u8;
        fix_checksum(&mut buf, 0, 3);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(
            got.is_empty(),
            "orphaned LAST must not surface as a record: {got:?}"
        );
        assert_eq!(dropped_bytes, 3);
        assert!(message.contains("missing start"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_unexpected_full_type() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        lw.add_record(b"bar");
        let mut buf = lw.dst;
        buf[6] = RecordType::First as u8;
        fix_checksum(&mut buf, 0, 3);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        // The wrongly-tagged "foo" FIRST fragment is abandoned (no LAST ever completes it);
        // the subsequent genuine FULL "bar" record is returned on its own, not concatenated.
        assert_eq!(got, vec![b"bar".to_vec()]);
        assert_eq!(dropped_bytes, 3);
        assert!(message.contains("partial record without end"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_unexpected_first_type() {
        let mut lw = LogWriter::new();
        lw.add_record(b"foo");
        lw.add_record(&big_string(b"bar", 100_000));
        let mut buf = lw.dst;
        buf[6] = RecordType::First as u8;
        fix_checksum(&mut buf, 0, 3);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![big_string(b"bar", 100_000)]);
        assert_eq!(dropped_bytes, 3);
        assert!(message.contains("partial record without end"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_missing_last_is_ignored() {
        let mut lw = LogWriter::new();
        lw.add_record(&big_string(b"bar", BLOCK_SIZE));
        let mut buf = lw.dst;
        // Remove the LAST fragment's block, including its header.
        buf.truncate(buf.len() - 14);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got.len(), 0);
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    #[test]
    fn test_cpp_port_log_partial_last_is_ignored() {
        let mut lw = LogWriter::new();
        lw.add_record(&big_string(b"bar", BLOCK_SIZE));
        let mut buf = lw.dst;
        buf.truncate(buf.len() - 1);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got.len(), 0);
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    // Skip into a multi-record: already covered in spirit by
    // test_reader_with_offset_mid_fragmented_record (seeking into the middle of a fragmented
    // record correctly suppresses the orphaned fragments and picks up the next full record).

    // Exercises the FIRST(R1)/LAST(R1)/FIRST(R2)/LAST(R2) sequence with the middle wiped out;
    // the multi-block analogue of the UnexpectedFullType/UnexpectedFirstType cases above.
    #[test]
    fn test_cpp_port_log_error_joins_records() {
        let mut lw = LogWriter::new();
        lw.add_record(&big_string(b"foo", BLOCK_SIZE));
        lw.add_record(&big_string(b"bar", BLOCK_SIZE));
        lw.add_record(b"correct");
        let mut buf = lw.dst;

        // Wipe the middle block (destroys LAST(R1)/FIRST(R2) fragments living there).
        for b in &mut buf[BLOCK_SIZE..2 * BLOCK_SIZE] {
            *b = b'x';
        }

        let (got, dropped_bytes, _) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        // Must not join the R1 prefix with the R2 suffix into a spurious record; only the
        // untouched "correct" record survives.
        assert_eq!(got, vec![b"correct".to_vec()]);
        assert!(dropped_bytes >= 2 * BLOCK_SIZE, "{dropped_bytes}");
        assert!(dropped_bytes <= 2 * BLOCK_SIZE + 100, "{dropped_bytes}");
    }

    #[test]
    fn test_cpp_port_log_random_read() {
        use rand::{RngExt, SeedableRng};

        // Like RandomSkewedString: lengths are skewed towards short records, but range from empty
        // to records spanning several blocks.
        let mut rng = rand::rngs::StdRng::seed_from_u64(301);
        let records: Vec<Vec<u8>> = (0..500)
            .map(|_| {
                let max_len = 1usize << rng.random_range(0..=17);
                let len = rng.random_range(0..max_len);
                (0..len).map(|_| rng.random()).collect()
            })
            .collect();
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let buf = build_log(&refs, BLOCK_SIZE);
        assert_eq!(read_all(&buf, BLOCK_SIZE, records.len() + 10), records);
    }

    // Arbitrary-length, arbitrary-content records are covered by the `log_roundtrip` proptest.
}

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;
    use std::io::Cursor;

    /// Upper bound on `read()` calls to detect infinite loops.
    const MAX_READ_CALLS: usize = 10_000;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes interpreted as WAL data must never cause LogReader to
        /// panic or infinite-loop. read() must terminate within a bounded number
        /// of calls, returning Ok(None) or Err.
        #[test]
        fn log_reader_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..2048),
        ) {
            let mut lr = LogReader::new(Cursor::new(&data), true);
            let mut dst = Vec::with_capacity(256);
            for i in 0..MAX_READ_CALLS {
                match lr.read(&mut dst) {
                    Ok(false) | Err(_) => break,
                    Ok(true) => {} // got a record, keep reading
                }
                assert!(i < MAX_READ_CALLS - 1,
                    "LogReader did not terminate within {MAX_READ_CALLS} read() calls");
            }
        }

        /// Arbitrary bytes with checksums disabled: the reader must still
        /// terminate and not panic.
        #[test]
        fn log_reader_arbitrary_bytes_no_checksum(
            data in proptest::collection::vec(any::<u8>(), 0..2048),
        ) {
            let mut lr = LogReader::new(Cursor::new(&data), false);
            let mut dst = Vec::with_capacity(256);
            for i in 0..MAX_READ_CALLS {
                match lr.read(&mut dst) {
                    Ok(false) | Err(_) => break,
                    Ok(true) => {}
                }
                assert!(i < MAX_READ_CALLS - 1,
                    "LogReader did not terminate within {MAX_READ_CALLS} read() calls");
            }
        }

        /// Roundtrip: write arbitrary records with LogWriter, then read them
        /// back with LogReader and verify equality.
        #[test]
        fn log_roundtrip(
            records in proptest::collection::vec(
                proptest::collection::vec(any::<u8>(), 0..256),
                0..20
            ),
        ) {
            let mut lw = LogWriter::new();
            for r in &records {
                lw.add_record(r);
            }
            let buf = lw.dst;

            let mut lr = LogReader::new(Cursor::new(&buf), true);
            let mut dst = Vec::new();
            let mut recovered = Vec::new();
            loop {
                match lr.read(&mut dst) {
                    Ok(false) => break,
                    Ok(true) => recovered.push(dst.clone()),
                    Err(e) => panic!("roundtrip read error: {e}"),
                }
            }
            assert_eq!(recovered, records);
        }
    }
}
