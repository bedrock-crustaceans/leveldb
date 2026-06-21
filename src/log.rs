//! A log consists of a number of blocks.
//! A block consists of a number of records and an optional trailer (filler).
//! A record is a bytestring: [checksum: uint32, length: uint16, type: uint8, data: [u8]]
//! checksum is the crc32 sum of type and data; type is one of RecordType::{Full/First/Middle/Last}

use crate::crc;
use crate::env::WritableFile;
use crate::error::Result;

use std::io::{Read, Write};

use integer_encoding::FixedInt;
use integer_encoding::FixedIntWriter;

const BLOCK_SIZE: usize = 32 * 1024;
const HEADER_SIZE: usize = 4 + 2 + 1;

#[derive(Clone, Copy)]
pub enum RecordType {
    Full = 1,
    First = 2,
    Middle = 3,
    Last = 4,
}

/// Result of reading a single physical record from the underlying block stream.
///
/// This mirrors the special record types used by the C++ LevelDB log reader
/// (`db/log_reader.h`): in addition to the on-disk record types, we use `Eof`
/// to signal a clean end of input at a record boundary, and `BadRecord` to
/// signal a corrupt/dropped physical record that the state machine should skip
/// over (after the reader has resynced to the next block boundary).
enum PhysicalRecord {
    /// A well-formed physical record of the given on-disk type, whose payload
    /// has been appended to the destination buffer.
    Full,
    First,
    Middle,
    Last,
    /// Clean end of input at a record boundary (or a truncated trailing header,
    /// which LevelDB treats as EOF rather than corruption).
    Eof,
    /// A corrupt physical record (bad length, bad checksum, or unknown type).
    /// The reader has already resynced to the next block boundary.
    BadRecord,
}

pub struct LogWriter<W: Write> {
    dst: W,
    current_block_offset: usize,
    block_size: usize,
}

impl<W: Write> LogWriter<W> {
    pub fn new(writer: W) -> LogWriter<W> {
        LogWriter {
            dst: writer,
            current_block_offset: 0,
            block_size: BLOCK_SIZE,
        }
    }

    /// new_with_off opens a writer starting at some offset of an existing log file. The file must
    /// have the default block size.
    pub fn new_with_off(writer: W, off: usize) -> LogWriter<W> {
        let mut w = LogWriter::new(writer);
        w.current_block_offset = off % BLOCK_SIZE;
        w
    }

    pub fn add_record(&mut self, mut record: &[u8]) -> Result<usize> {
        let mut first_frag = true;
        let mut result = Ok(0);
        while result.is_ok() && !record.is_empty() {
            assert!(self.block_size > HEADER_SIZE);

            let space_left = self.block_size - self.current_block_offset;

            // Fill up block; go to next block.
            if space_left < HEADER_SIZE {
                self.dst.write_all(&vec![0, 0, 0, 0, 0, 0][0..space_left])?;
                self.current_block_offset = 0;
            }

            let avail_for_data = self.block_size - self.current_block_offset - HEADER_SIZE;

            let data_frag_len = if record.len() < avail_for_data {
                record.len()
            } else {
                avail_for_data
            };

            let recordtype;

            if first_frag && data_frag_len == record.len() {
                recordtype = RecordType::Full;
            } else if first_frag {
                recordtype = RecordType::First;
            } else if data_frag_len == record.len() {
                recordtype = RecordType::Last;
            } else {
                recordtype = RecordType::Middle;
            }

            result = self.emit_record(recordtype, record, data_frag_len);
            record = &record[data_frag_len..];
            first_frag = false;
        }
        result
    }

    fn emit_record(&mut self, t: RecordType, data: &[u8], len: usize) -> Result<usize> {
        assert!(len < 256 * 256);

        let mut digest = crc::digest();
        digest.update(&[t as u8]);
        digest.update(&data[0..len]);

        let chksum = mask_crc(digest.finalize());

        let mut s = 0;
        s += self.dst.write(&chksum.encode_fixed_vec())?;
        s += self.dst.write_fixedint(len as u16)?;
        s += self.dst.write(&[t as u8])?;
        s += self.dst.write(&data[0..len])?;

        self.current_block_offset += s;
        Ok(s)
    }

    pub fn flush(&mut self) -> Result<()> {
        self.dst.flush()?;
        Ok(())
    }
}

impl<W: WritableFile> LogWriter<W> {
    /// sync flushes buffered records and fsyncs the underlying file so that all
    /// previously appended records are durable across a crash. This is the
    /// durability barrier used for sync writes to the WAL and for MANIFEST
    /// commits, mirroring C++ `logfile_->Sync()` (db/db_impl.cc:1239) and
    /// `descriptor_file_->Sync()` (db/version_set.cc:826).
    pub fn sync(&mut self) -> Result<()> {
        self.dst.sync()
    }
}

pub struct LogReader<R: Read> {
    // TODO: Wrap src in a buffer to enhance read performance.
    src: R,
    blk_off: usize,
    blocksize: usize,
    head_scratch: [u8; 7],
    checksums: bool,
}

impl<R: Read> LogReader<R> {
    pub fn new(src: R, chksum: bool) -> LogReader<R> {
        LogReader {
            src,
            blk_off: 0,
            blocksize: BLOCK_SIZE,
            checksums: chksum,
            head_scratch: [0; 7],
        }
    }

    /// read reads the next logical record into `dst`, reassembling it from one
    /// or more physical record fragments.
    ///
    /// Return values:
    /// * `Ok(0)`  -- clean end of input. The log ended at a record boundary, or
    ///   the writer crashed mid-record leaving a truncated tail; in both cases
    ///   recovery should stop without error (matches C++ `kEof` handling).
    /// * `Ok(n)`  -- a logical record of length `n` was read into `dst`.
    /// * `Err(..)` -- an unrecoverable read error occurred (the underlying
    ///   reader returned an error other than EOF). This is surfaced so the
    ///   caller can distinguish "log ended cleanly" from "the log is broken
    ///   here" instead of silently swallowing it as EOF.
    ///
    /// Recoverable, in-log corruption (bad length, bad checksum, unknown record
    /// type) is handled internally by resyncing to the next block boundary and
    /// continuing, mirroring the C++ `kBadRecord` path; it never spins forever.
    pub fn read(&mut self, dst: &mut Vec<u8>) -> Result<usize> {
        let mut dst_offset: usize = 0;

        dst.clear();

        loop {
            match self.read_physical_record(dst, &mut dst_offset)? {
                // Full and Last terminate a logical record (its payload has
                // already been appended to dst).
                PhysicalRecord::Full | PhysicalRecord::Last => {
                    return Ok(dst_offset);
                }
                // First and Middle fragments were appended; keep reassembling.
                PhysicalRecord::First | PhysicalRecord::Middle => {}
                PhysicalRecord::Eof => {
                    // A truncated record at the tail (writer crashed mid-record)
                    // is treated as a clean EOF, not corruption -- matches C++.
                    return Ok(0);
                }
                PhysicalRecord::BadRecord => {
                    // The physical record was dropped and the reader resynced to
                    // the next block boundary. Drop any partial logical record
                    // and restart reassembly from a fresh boundary.
                    dst.clear();
                    dst_offset = 0;
                }
            }
        }
    }

    /// read_physical_record reads a single physical record (one header + its
    /// payload) from the block stream, appending the payload to `dst` at
    /// `*dst_offset` for well-formed records and advancing `*dst_offset`.
    ///
    /// It returns `Err` only for genuine I/O errors. A clean EOF, a truncated
    /// header/payload at the tail, or any recoverable corruption are reported
    /// via the returned `PhysicalRecord` variant. On a recoverable corruption
    /// the reader resyncs to the next block boundary before returning so that
    /// forward progress is guaranteed.
    fn read_physical_record(
        &mut self,
        dst: &mut Vec<u8>,
        dst_offset: &mut usize,
    ) -> Result<PhysicalRecord> {
        // If the remaining bytes in the current block can't hold a header, the
        // rest of the block is trailer padding; skip to the next block.
        if self.blocksize - self.blk_off < HEADER_SIZE {
            let trailer = self.blocksize - self.blk_off;
            match self.read_exact_or_eof(trailer)? {
                ReadOutcome::Eof => return Ok(PhysicalRecord::Eof),
                ReadOutcome::Ok => {}
            }
            self.blk_off = 0;
        }

        // Read the 7-byte header. A zero-byte read at this boundary is a clean
        // EOF; a partial read is a truncated trailing header, which LevelDB
        // also treats as EOF rather than corruption.
        match self.read_header()? {
            ReadOutcome::Eof => return Ok(PhysicalRecord::Eof),
            ReadOutcome::Ok => {}
        }
        self.blk_off += HEADER_SIZE;

        let checksum = u32::decode_fixed(&self.head_scratch[0..4]);
        let length = u16::decode_fixed(&self.head_scratch[4..6]) as usize;
        let typ = self.head_scratch[6];

        // Length sanity check: a record's header + payload must fit within the
        // current block. If it doesn't, the length field is corrupt; drop it
        // and resync (matches C++ "bad record length").
        if length > self.blocksize - self.blk_off {
            self.resync_to_next_block();
            return Ok(PhysicalRecord::BadRecord);
        }

        // Read the payload with read_exact: a partial read here means the
        // record was truncated by a writer crash -> treat as EOF.
        dst.resize(*dst_offset + length, 0);
        match Self::read_full(&mut self.src, &mut dst[*dst_offset..*dst_offset + length])? {
            ReadOutcome::Eof => {
                // Truncated payload at the tail: drop the partial bytes.
                dst.resize(*dst_offset, 0);
                return Ok(PhysicalRecord::Eof);
            }
            ReadOutcome::Ok => {}
        }
        self.blk_off += length;

        if self.checksums
            && !self.check_integrity(typ, &dst[*dst_offset..*dst_offset + length], checksum)
        {
            // Drop the rest of the block: the length itself may be corrupt, so
            // we can't trust the next header within this block.
            dst.resize(*dst_offset, 0);
            self.resync_to_next_block();
            return Ok(PhysicalRecord::BadRecord);
        }

        if typ == RecordType::Full as u8 {
            *dst_offset += length;
            Ok(PhysicalRecord::Full)
        } else if typ == RecordType::First as u8 {
            *dst_offset += length;
            Ok(PhysicalRecord::First)
        } else if typ == RecordType::Middle as u8 {
            *dst_offset += length;
            Ok(PhysicalRecord::Middle)
        } else if typ == RecordType::Last as u8 {
            *dst_offset += length;
            Ok(PhysicalRecord::Last)
        } else {
            // Unknown record type: report corruption and resync instead of
            // looping forever (the original code had no arm for this).
            dst.resize(*dst_offset, 0);
            self.resync_to_next_block();
            Ok(PhysicalRecord::BadRecord)
        }
    }

    /// resync_to_next_block discards the remainder of the current block by
    /// reading and dropping it, so the next read starts at a fresh block
    /// boundary. This guarantees forward progress after a bad record: we always
    /// advance to a strictly later block (or hit EOF), so the resync loop can't
    /// spin. Best-effort: a read error while draining just leaves us at EOF.
    fn resync_to_next_block(&mut self) {
        let remaining = self.blocksize - self.blk_off;
        if remaining > 0 {
            let mut sink = vec![0; remaining];
            // Ignore the result: if the drain fails or short-reads, the next
            // header read will see EOF and terminate.
            let _ = self.src.read(&mut sink);
        }
        self.blk_off = 0;
    }

    /// read_header fills head_scratch with a full HEADER_SIZE header. Returns
    /// Eof if zero bytes are available at the boundary, or if the header is
    /// truncated (writer crashed mid-header).
    fn read_header(&mut self) -> Result<ReadOutcome> {
        let mut filled = 0;
        while filled < HEADER_SIZE {
            let n = self.src.read(&mut self.head_scratch[filled..HEADER_SIZE])?;
            if n == 0 {
                // Zero bytes at the very start is a clean EOF; a partial header
                // is a truncated trailing header -> also EOF (not corruption).
                return Ok(ReadOutcome::Eof);
            }
            filled += n;
        }
        Ok(ReadOutcome::Ok)
    }

    /// read_full fills `buf` completely from `src`, returning Eof if the stream
    /// ends before `buf` is filled (a truncated payload from a writer crash).
    fn read_full(src: &mut R, buf: &mut [u8]) -> Result<ReadOutcome> {
        let mut filled = 0;
        while filled < buf.len() {
            let n = src.read(&mut buf[filled..])?;
            if n == 0 {
                return Ok(ReadOutcome::Eof);
            }
            filled += n;
        }
        Ok(ReadOutcome::Ok)
    }

    /// read_exact_or_eof reads exactly `n` trailer bytes into head_scratch (n <=
    /// HEADER_SIZE), returning Eof if the stream ends early.
    fn read_exact_or_eof(&mut self, n: usize) -> Result<ReadOutcome> {
        let mut filled = 0;
        while filled < n {
            let m = self.src.read(&mut self.head_scratch[filled..n])?;
            if m == 0 {
                return Ok(ReadOutcome::Eof);
            }
            filled += m;
        }
        Ok(ReadOutcome::Ok)
    }

    fn check_integrity(&mut self, typ: u8, data: &[u8], expected: u32) -> bool {
        let mut digest = crc::digest();
        digest.update(&[typ]);
        digest.update(data);
        unmask_crc(expected) == digest.finalize()
    }
}

/// Outcome of a fill-completely read: either fully filled, or the stream ended
/// before the request was satisfied (clean or truncated EOF).
enum ReadOutcome {
    Ok,
    Eof,
}

const MASK_DELTA: u32 = 0xa282ead8;

pub fn mask_crc(c: u32) -> u32 {
    (c.wrapping_shr(15) | c.wrapping_shl(17)).wrapping_add(MASK_DELTA)
}

pub fn unmask_crc(mc: u32) -> u32 {
    let rot = mc.wrapping_sub(MASK_DELTA);
    rot.wrapping_shr(17) | rot.wrapping_shl(15)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn test_crc_mask_crc() {
        let mut digest = crc::digest();
        digest.update("abcde".as_bytes());
        let sum = digest.finalize();
        assert_eq!(sum, unmask_crc(mask_crc(sum)));
        assert!(sum != mask_crc(sum));
    }

    #[test]
    fn test_crc_sanity() {
        assert_eq!(0x8a9136aa, crc::crc32([0_u8; 32]));
        assert_eq!(0x62a8ab43, crc::crc32([0xff_u8; 32]));
    }

    #[test]
    fn test_writer() {
        let data = &[
            "hello world. My first log entry.",
            "and my second",
            "and my third",
        ];
        let mut lw = LogWriter::new(Vec::new());
        let total_len = data.iter().fold(0, |l, d| l + d.len());

        for d in data {
            let _ = lw.add_record(d.as_bytes());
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

        let mut dst = vec![0_u8; 1024];

        {
            let mut lw = LogWriter::new(Cursor::new(dst.as_mut_slice()));
            for d in data {
                let _ = lw.add_record(d.as_bytes());
            }
        }

        let old = dst.clone();

        // Ensure that new_with_off positions the writer correctly. Some ugly mucking about with
        // cursors and stuff is required.
        {
            let offset = data[0].len() + super::HEADER_SIZE;
            let mut lw =
                LogWriter::new_with_off(Cursor::new(&mut dst.as_mut_slice()[offset..]), offset);
            for d in &data[1..] {
                let _ = lw.add_record(d.as_bytes());
            }
        }
        assert_eq!(old, dst);
    }

    #[test]
    fn test_reader() {
        let data = [
            "abcdefghi".as_bytes().to_vec(),    // fits one block of 17
            "123456789012".as_bytes().to_vec(), // spans two blocks of 17
            "0101010101010101010101".as_bytes().to_vec(),
        ]; // spans three blocks of 17
        let mut lw = LogWriter::new(Vec::new());
        lw.block_size = super::HEADER_SIZE + 10;

        for e in data.iter() {
            assert!(lw.add_record(e).is_ok());
        }

        assert_eq!(lw.dst.len(), 93);
        // Corrupt first record.
        lw.dst[2] += 1;

        let mut lr = LogReader::new(lw.dst.as_slice(), true);
        lr.blocksize = super::HEADER_SIZE + 10;
        let mut dst = Vec::with_capacity(128);

        // The first record is corrupted: the reader detects the bad checksum,
        // drops it, resyncs to the next block boundary and returns the next
        // valid record. Corruption no longer aborts the whole read.
        let mut i = 1;
        loop {
            let r = lr.read(&mut dst);

            if r.is_err() {
                panic!("{}", r.unwrap_err());
            } else if r.unwrap() == 0 {
                break;
            }

            assert_eq!(dst, data[i]);
            i += 1;
        }
        assert_eq!(i, data.len());
    }

    /// Build a log buffer from `records` using the given block size.
    fn build_log(records: &[&[u8]], block_size: usize) -> Vec<u8> {
        let mut lw = LogWriter::new(Vec::new());
        lw.block_size = block_size;
        for r in records {
            assert!(lw.add_record(r).is_ok());
        }
        lw.dst
    }

    /// Read all records, returning them. `max_iters` bounds the number of read
    /// calls so a reader that fails to make forward progress (e.g. a
    /// reintroduced infinite loop) fails the test fast instead of hanging.
    fn read_all(buf: &[u8], block_size: usize, max_iters: usize) -> Vec<Vec<u8>> {
        let mut lr = LogReader::new(buf, true);
        lr.blocksize = block_size;
        let mut out = vec![];
        let mut dst = Vec::with_capacity(256);
        for _ in 0..max_iters {
            match lr.read(&mut dst) {
                Ok(0) => return out,
                Ok(_) => out.push(dst.clone()),
                Err(_) => return out,
            }
        }
        panic!("reader did not terminate within {} iterations", max_iters);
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
        let refs: Vec<&[u8]> = records.iter().map(|r| r.as_slice()).collect();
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
}

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;
    use std::io::Cursor;

    /// Upper bound on read() calls to detect infinite loops.
    const MAX_READ_CALLS: usize = 10_000;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes interpreted as WAL data must never cause LogReader to
        /// panic or infinite-loop. read() must terminate within a bounded number
        /// of calls, returning Ok(0) or Err.
        #[test]
        fn log_reader_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..2048),
        ) {
            let mut lr = LogReader::new(Cursor::new(&data), true);
            let mut dst = Vec::with_capacity(256);
            for i in 0..MAX_READ_CALLS {
                match lr.read(&mut dst) {
                    Ok(0) => break,
                    Ok(_) => {} // got a record, keep reading
                    Err(_) => break,
                }
                assert!(i < MAX_READ_CALLS - 1,
                    "LogReader did not terminate within {} read() calls", MAX_READ_CALLS);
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
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
                assert!(i < MAX_READ_CALLS - 1,
                    "LogReader did not terminate within {} read() calls", MAX_READ_CALLS);
            }
        }

        /// Roundtrip: write arbitrary non-empty records with LogWriter, then
        /// read them back with LogReader and verify equality.
        /// (Empty records are excluded because read() returns Ok(0) for both EOF
        /// and a zero-length record, making them indistinguishable by API
        /// contract.)
        #[test]
        fn log_roundtrip(
            records in proptest::collection::vec(
                proptest::collection::vec(any::<u8>(), 1..256),
                0..20
            ),
        ) {
            let mut lw = LogWriter::new(Vec::new());
            for r in records.iter() {
                lw.add_record(r).expect("write must succeed");
            }
            let buf = lw.dst;

            let mut lr = LogReader::new(Cursor::new(&buf), true);
            let mut dst = Vec::new();
            let mut recovered = Vec::new();
            loop {
                match lr.read(&mut dst) {
                    Ok(0) => break,
                    Ok(_) => recovered.push(dst.clone()),
                    Err(e) => panic!("roundtrip read error: {}", e),
                }
            }
            assert_eq!(recovered, records);
        }
    }
}
