//! A log consists of a number of blocks.
//! A block consists of a number of records and an optional trailer (filler).
//! A record is a bytestring: [checksum: uint32, length: uint16, type: uint8, data: [u8]]
//! checksum is the crc32 sum of type and data; type is one of RecordType::{Full/First/Middle/Last}

use crate::env::WritableFile;
use crate::util::crc;
use crate::util::error::{Result, Status, StatusCode};

use std::io::{self, Read, Seek, SeekFrom, Write};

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

/// Result of reading a single physical record from the underlying block stream.
///
/// In addition to the on-disk record types, `Eof` signals a clean end of input
/// at a record boundary, and `BadRecord` signals a physical record that the
/// state machine should skip over.
enum PhysicalRecord {
    /// A well-formed physical record of the given on-disk type, whose payload
    /// has been appended to the destination buffer.
    Full,
    First,
    Middle,
    Last,
    /// Clean end of input at a record boundary (or a truncated trailing header,
    /// treated as EOF rather than corruption).
    Eof,
    /// A physical record that was skipped: corrupt (already reported), zero
    /// padding, or starting before the initial offset.
    BadRecord,
}

/// A stretch of the log that `LogReader` skipped because it did not hold a valid record.
#[derive(Debug)]
pub struct Dropped {
    pub bytes: usize,
    pub reason: Status,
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
        // Runs at least once: an empty record is written as a zero-length FULL record.
        let written = loop {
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

            let result = self.emit_record(recordtype, record, data_frag_len);
            record = &record[data_frag_len..];
            first_frag = false;
            if result.is_err() || record.is_empty() {
                break result?;
            }
        };
        // Hand the record to the OS so it survives a process crash even without a sync. LevelDB
        // flushes after every physical record (fragment); flushing once per logical record gives
        // the same guarantee and still lets a buffered `dst` coalesce the fragments.
        self.dst.flush()?;
        Ok(written)
    }

    fn emit_record(&mut self, t: RecordType, data: &[u8], len: usize) -> Result<usize> {
        assert!(len < 256 * 256);

        let mut digest = crc::digest();
        digest.update(&[t as u8]);
        digest.update(&data[0..len]);

        let chksum = mask_crc(digest.finalize());

        let mut header = [0u8; HEADER_SIZE];
        chksum.encode_fixed(&mut header[0..4]);
        (len as u16).encode_fixed(&mut header[4..6]);
        header[6] = t as u8;
        self.dst.write_all(&header)?;
        self.dst.write_all(&data[0..len])?;

        let s = HEADER_SIZE + len;
        self.current_block_offset += s;
        Ok(s)
    }

    pub fn flush(&mut self) -> Result<()> {
        self.dst.flush()?;
        Ok(())
    }

    /// Returns the destination without flushing it.
    pub fn into_inner(self) -> W {
        self.dst
    }
}

impl<W: WritableFile> LogWriter<W> {
    /// sync flushes buffered records and fsyncs the underlying file so that all
    /// previously appended records are durable across a crash. This is the
    /// durability barrier used for sync writes to the WAL and for MANIFEST
    /// commits.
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
    /// The byte offset in the file from which records should be returned. Records
    /// whose physical start is before this offset are silently skipped.
    initial_offset: usize,
    /// Running count of bytes consumed from the underlying reader. Used to
    /// compute the physical offset of each record so we can skip records that
    /// start before `initial_offset`.
    offset_in_file: usize,
    /// When true, the reader is resyncing after an initial seek into the middle
    /// of a fragmented record: MIDDLE and LAST fragments without a preceding
    /// FIRST are skipped until a FIRST or FULL record is found.
    resyncing: bool,
    /// Drops recorded since the last `take_dropped`.
    dropped: Vec<Dropped>,
    /// The file offset just past the last record returned by `read`.
    last_record_end: usize,
}

impl<R: Read> LogReader<R> {
    pub fn new(src: R, chksum: bool) -> LogReader<R> {
        LogReader {
            src,
            blk_off: 0,
            blocksize: BLOCK_SIZE,
            checksums: chksum,
            head_scratch: [0; 7],
            initial_offset: 0,
            offset_in_file: 0,
            resyncing: false,
            dropped: vec![],
            last_record_end: 0,
        }
    }

    /// take_dropped returns the corrupt stretches of the log that `read` has skipped since the
    /// previous call. Callers that must not lose data check this after every `read`.
    pub fn take_dropped(&mut self) -> Vec<Dropped> {
        std::mem::take(&mut self.dropped)
    }

    /// report records that `bytes` bytes ending at the current position were dropped. Drops that
    /// start before `initial_offset` are not reported: they are expected when reading starts in
    /// the middle of the log.
    fn report(&mut self, bytes: usize, reason: &str) {
        if self.offset_in_file.saturating_sub(bytes) >= self.initial_offset {
            self.dropped.push(Dropped {
                bytes,
                reason: Status::new(StatusCode::Corruption, reason),
            });
        }
    }

    /// Returns the file offset just past the last record returned by `read`, or the starting
    /// offset if none was. Once `read` has reached the end, this is the file's size only if the
    /// log ends with a complete record: a torn or corrupt tail reads as the end of the log but
    /// leaves this offset short of it.
    pub fn last_record_end(&self) -> usize {
        self.last_record_end
    }

    /// read reads the next logical record into `dst`, reassembling it from one
    /// or more physical record fragments.
    ///
    /// Return values:
    /// * `Ok(None)` -- clean end of input. The log ended at a record boundary,
    ///   or the writer crashed mid-record leaving a truncated tail; in both
    ///   cases recovery should stop without error.
    /// * `Ok(Some(n))` -- a logical record of length `n` (possibly zero) was
    ///   read into `dst`.
    /// * `Err(..)` -- an unrecoverable read error occurred (the underlying
    ///   reader returned an error other than EOF). This is surfaced so the
    ///   caller can distinguish "log ended cleanly" from "the log is broken
    ///   here" instead of silently swallowing it as EOF.
    ///
    /// In-log corruption (bad length, bad checksum, unknown record type, orphaned
    /// fragments) is skipped -- after resyncing to the next block boundary where
    /// the record framing can't be trusted -- and recorded for `take_dropped`.
    pub fn read(&mut self, dst: &mut Vec<u8>) -> Result<Option<usize>> {
        let mut dst_offset: usize = 0;
        let mut record_start: usize = 0;
        // `in_fragmented_record` tracks whether a FIRST record has started a logical record that
        // hasn't completed yet. It is true from a FIRST record until the fragmented record
        // completes (LAST) or is abandoned (a FULL/FIRST interrupts it, or a BadRecord/Eof aborts
        // it). Without this, an isolated LAST record with no preceding FIRST could be wrongly
        // accepted as a complete logical record, and a FULL or FIRST arriving mid-fragment (e.g.
        // due to a corrupted type byte) could get silently concatenated with the abandoned
        // fragment's bytes instead of discarding it.
        let mut in_fragmented_record = false;

        dst.clear();

        loop {
            // dst_offset before this physical record's payload was appended; used to cut off an
            // abandoned fragment's bytes (from an earlier FIRST/MIDDLE) that must not be
            // considered part of whatever record we return.
            let offset_before = dst_offset;
            match self.read_physical_record(dst, &mut dst_offset, &mut record_start)? {
                PhysicalRecord::Full => {
                    if self.resyncing {
                        // After an initial seek we may land in the middle of a
                        // fragmented record. A Full record ends the resync.
                        self.resyncing = false;
                    }
                    if in_fragmented_record && offset_before > 0 {
                        // A FULL record interrupted an in-progress fragmented record:
                        // discard the abandoned prefix, keep only this FULL record's bytes.
                        self.report(offset_before, "partial record without end(1)");
                        dst.drain(0..offset_before);
                        dst_offset -= offset_before;
                    }
                    self.last_record_end = self.offset_in_file;
                    return Ok(Some(dst_offset));
                }
                PhysicalRecord::Last => {
                    if self.resyncing {
                        // LAST without a preceding FIRST: skip it and clear the resync flag.
                        self.resyncing = false;
                        dst.clear();
                        dst_offset = 0;
                        continue;
                    }
                    if !in_fragmented_record {
                        // Orphaned LAST (no preceding FIRST/MIDDLE in this logical record):
                        // discard it and keep scanning.
                        self.report(
                            dst_offset - offset_before,
                            "missing start of fragmented record(2)",
                        );
                        dst.truncate(offset_before);
                        dst_offset = offset_before;
                        continue;
                    }
                    self.last_record_end = self.offset_in_file;
                    return Ok(Some(dst_offset));
                }
                PhysicalRecord::First => {
                    if self.resyncing {
                        // A FIRST record ends the resync: this is the start of
                        // a new logical record at or after initial_offset.
                        self.resyncing = false;
                    }
                    if in_fragmented_record && offset_before > 0 {
                        // A FIRST record interrupted an in-progress fragmented record:
                        // discard the abandoned prefix, then start reassembling this new one.
                        self.report(offset_before, "partial record without end(2)");
                        dst.drain(0..offset_before);
                        dst_offset -= offset_before;
                    }
                    in_fragmented_record = true;
                    // Keep reassembling.
                }
                PhysicalRecord::Middle => {
                    if self.resyncing {
                        // MIDDLE without a preceding FIRST: skip it.
                        dst.clear();
                        dst_offset = 0;
                        continue;
                    }
                    if !in_fragmented_record {
                        // Orphaned MIDDLE: discard just this fragment's bytes and keep scanning.
                        self.report(
                            dst_offset - offset_before,
                            "missing start of fragmented record(1)",
                        );
                        dst.truncate(offset_before);
                        dst_offset = offset_before;
                        continue;
                    }
                    // Keep reassembling.
                }
                PhysicalRecord::Eof => {
                    // A truncated record at the tail (writer crashed mid-record)
                    // is treated as a clean EOF, not corruption.
                    return Ok(None);
                }
                PhysicalRecord::BadRecord => {
                    // The physical record was skipped. Drop any partial logical
                    // record and restart reassembly.
                    if in_fragmented_record {
                        self.report(dst_offset, "error in middle of record");
                    }
                    dst.clear();
                    dst_offset = 0;
                    in_fragmented_record = false;
                }
            }
        }
    }

    /// read_physical_record reads a single physical record (one header + its
    /// payload) from the block stream, appending the payload to `dst` at
    /// `*dst_offset` for well-formed records and advancing `*dst_offset`.
    ///
    /// It returns `Err` only for genuine I/O errors. A clean EOF, a truncated
    /// header/payload at the tail, or a skipped record are returned as a
    /// `PhysicalRecord` variant; corruption is also recorded for `take_dropped`.
    /// When the record framing can't be trusted (bad length or checksum, zero
    /// padding), the reader first resyncs to the next block boundary.
    ///
    /// `record_start_offset` is set to the file offset at which this physical
    /// record's header begins, so the caller can decide whether to skip records
    /// that started before `initial_offset`.
    fn read_physical_record(
        &mut self,
        dst: &mut Vec<u8>,
        dst_offset: &mut usize,
        record_start_offset: &mut usize,
    ) -> Result<PhysicalRecord> {
        // If the remaining bytes in the current block can't hold a header, the
        // rest of the block is trailer padding; skip to the next block.
        if self.blocksize - self.blk_off < HEADER_SIZE {
            let trailer = self.blocksize - self.blk_off;
            match self.read_exact_or_eof(trailer)? {
                ReadOutcome::Eof => return Ok(PhysicalRecord::Eof),
                ReadOutcome::Ok => {}
            }
            self.offset_in_file += trailer;
            self.blk_off = 0;
        }

        // Record the file offset where this physical record's header starts.
        *record_start_offset = self.offset_in_file;

        // Read the 7-byte header. A zero-byte read at this boundary is a clean
        // EOF; a partial read is a truncated trailing header, which LevelDB
        // also treats as EOF rather than corruption.
        match self.read_header()? {
            ReadOutcome::Eof => return Ok(PhysicalRecord::Eof),
            ReadOutcome::Ok => {}
        }
        self.blk_off += HEADER_SIZE;
        self.offset_in_file += HEADER_SIZE;

        let checksum = u32::decode_fixed(&self.head_scratch[0..4]);
        let length = u16::decode_fixed(&self.head_scratch[4..6]) as usize;
        let typ = self.head_scratch[6];

        // Length sanity check: a record's header + payload must fit within the
        // current block. If it doesn't, the length field is corrupt; drop it
        // and resync. If the log ends within this block, the writer died in the
        // middle of the record instead, which is not corruption.
        if length > self.blocksize - self.blk_off {
            let remaining = self.blocksize - self.blk_off;
            let drained = self.resync_to_next_block()?;
            if drained < remaining {
                return Ok(PhysicalRecord::Eof);
            }
            self.report(HEADER_SIZE + drained, "bad record length");
            return Ok(PhysicalRecord::BadRecord);
        }

        // Skip zero-filled space without reporting it: file systems may leave
        // preallocated or crash-extended regions of zeros at the end of a log.
        if typ == 0 && length == 0 {
            self.resync_to_next_block()?;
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
        self.offset_in_file += length;

        if self.checksums
            && !self.check_integrity(typ, &dst[*dst_offset..*dst_offset + length], checksum)
        {
            // Drop the rest of the block: the length itself may be corrupt, so
            // we can't trust the next header within this block.
            dst.resize(*dst_offset, 0);
            let drained = self.resync_to_next_block()?;
            self.report(HEADER_SIZE + length + drained, "checksum mismatch");
            return Ok(PhysicalRecord::BadRecord);
        }

        // Skip physical records that started before initial_offset.
        if *record_start_offset < self.initial_offset {
            dst.resize(*dst_offset, 0);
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
            dst.resize(*dst_offset, 0);
            self.report(length, &format!("unknown record type {}", typ));
            Ok(PhysicalRecord::BadRecord)
        }
    }

    /// resync_to_next_block discards the remainder of the current block by
    /// reading and dropping it, so the next read starts at a fresh block
    /// boundary. This guarantees forward progress after a bad record: we always
    /// advance to a strictly later block (or hit EOF), so the resync loop can't
    /// spin. Returns the number of bytes discarded, which is less than the
    /// remainder of the block only at EOF.
    fn resync_to_next_block(&mut self) -> Result<usize> {
        let remaining = (self.blocksize - self.blk_off) as u64;
        let n = io::copy(&mut (&mut self.src).take(remaining), &mut io::sink())? as usize;
        self.offset_in_file += n;
        self.blk_off = 0;
        Ok(n)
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

impl<R: Read + Seek> LogReader<R> {
    /// new_with_off creates a LogReader that seeks to `initial_offset` and only
    /// returns records whose physical start is at or after that offset.
    ///
    /// The seek target is the start of the block containing `initial_offset`;
    /// if the position within the block falls in the last 6 bytes (which can't
    /// start a new record header), the seek advances to the next block.
    pub fn new_with_off(mut src: R, chksum: bool, initial_offset: usize) -> Result<LogReader<R>> {
        let offset_in_block = initial_offset % BLOCK_SIZE;
        let mut block_start = initial_offset - offset_in_block;

        // Don't search a block if we'd be in the trailer (last 6 bytes can't
        // start a new record header of 7 bytes).
        if offset_in_block > BLOCK_SIZE - 6 {
            block_start += BLOCK_SIZE;
        }

        src.seek(SeekFrom::Start(block_start as u64))?;

        Ok(LogReader {
            src,
            blk_off: 0,
            blocksize: BLOCK_SIZE,
            checksums: chksum,
            head_scratch: [0; 7],
            initial_offset,
            offset_in_file: block_start,
            resyncing: initial_offset > 0,
            dropped: vec![],
            last_record_end: block_start,
        })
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

    /// `Write::write` may legally accept fewer bytes than offered (e.g. when the disk is filling
    /// up); every record must still be written in full.
    #[test]
    fn test_writer_completes_short_writes() {
        struct ShortWriter(Vec<u8>);
        impl Write for ShortWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                let n = buf.len().min(3);
                self.0.extend_from_slice(&buf[..n]);
                Ok(n)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let records = [
            vec![b'a'; 10],
            vec![b'b'; BLOCK_SIZE + 100],
            // Ends 3 bytes short of a block boundary, so the next record pads the block.
            vec![b'c'; BLOCK_SIZE - 141],
            vec![b'd'; 5],
        ];
        let mut lw = LogWriter::new(ShortWriter(Vec::new()));
        for r in &records {
            lw.add_record(r).unwrap();
        }
        assert_eq!(read_all(&lw.dst.0, BLOCK_SIZE, 10), records);
    }

    #[test]
    fn test_reader_last_record_end() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"first").unwrap();
        lw.add_record(&vec![b'x'; BLOCK_SIZE + 100]).unwrap();
        let log = lw.dst;
        let end_of_first = HEADER_SIZE + 5;

        let read_to_end = |bytes: &[u8]| {
            let mut lr = LogReader::new(bytes, true);
            let mut dst = vec![];
            while lr.read(&mut dst).unwrap().is_some() {}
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&vec![b'y'; BLOCK_SIZE - HEADER_SIZE - 3])
            .unwrap();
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
            } else if r.unwrap().is_none() {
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
        read_all_reporting(buf, block_size, max_iters).0
    }

    /// Like `read_all`, but also returns the reader's dropped-bytes report: the total number of
    /// bytes dropped and the concatenated reasons, like log_test.cc's ReportCollector.
    fn read_all_reporting(
        buf: &[u8],
        block_size: usize,
        max_iters: usize,
    ) -> (Vec<Vec<u8>>, usize, String) {
        let mut lr = LogReader::new(buf, true);
        lr.blocksize = block_size;
        let mut out = vec![];
        let mut dst = Vec::with_capacity(256);
        for _ in 0..max_iters {
            match lr.read(&mut dst) {
                Ok(None) => {
                    let dropped = lr.take_dropped();
                    let bytes = dropped.iter().map(|d| d.bytes).sum();
                    let message = dropped.iter().map(|d| d.reason.to_string()).collect();
                    return (out, bytes, message);
                }
                Ok(Some(_)) => out.push(dst.clone()),
                Err(e) => panic!("unexpected read error: {e}"),
            }
        }
        panic!("reader did not terminate within {} iterations", max_iters);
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"corrupt").unwrap();
        lw.add_record(b"same-block").unwrap();
        let spill = BLOCK_SIZE - lw.current_block_offset - HEADER_SIZE + 5;
        lw.add_record(&big_string(b"p", spill)).unwrap();
        lw.add_record(b"survivor").unwrap();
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
        while lr.read(&mut dst).unwrap().is_some() {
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

    #[test]
    fn test_reader_with_offset_drops_full_record_starting_before_offset() {
        // Regression/documentation test: this reader's `record_start_offset < self.initial_offset`
        // check in `read_physical_record` discards ANY physical record (including FULL/FIRST)
        // whose start precedes `initial_offset`, even when the block-boundary seek in
        // `new_with_off` lands inside a record rather than exactly at its start. This matches
        // upstream: the equivalent check runs unconditionally for every record type before the
        // type is even inspected, so a FULL record starting before the requested offset is dropped
        // there too. Pin this behavior so a future change doesn't silently alter it without a
        // conscious decision. (This code path is not currently exercised by any production caller
        // -- only `LogWriter::new_with_off` is used in db_impl.rs/version_set.rs.)
        let records: Vec<&[u8]> = vec![b"first-record", b"second-record"];
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(records[0]).unwrap();
        let first_record_start = 0usize;
        let second_record_start = lw.current_block_offset;
        lw.add_record(records[1]).unwrap();
        let buf = lw.dst;

        // Seek to a couple of bytes INTO the second record's header/payload (still within the
        // same block as its start, so SkipToInitialBlock-equivalent logic lands in that block).
        let mid_offset = second_record_start + 2;
        assert!(mid_offset > second_record_start && mid_offset < lw.current_block_offset);
        let mut lr = LogReader::new_with_off(Cursor::new(buf.clone()), true, mid_offset).unwrap();
        let mut dst = Vec::new();
        let mut recovered = Vec::new();
        loop {
            match lr.read(&mut dst) {
                Ok(None) => break,
                Ok(Some(_)) => recovered.push(dst.clone()),
                Err(e) => panic!("unexpected error: {}", e),
            }
        }
        // The second record's physical start (< mid_offset) is dropped by the initial-offset
        // check, even though it's a FULL record within the same seeked-to block. Nothing is
        // returned, matching upstream.
        assert!(
            recovered.is_empty(),
            "expected the FULL record starting before initial_offset to be dropped, got {:?}",
            recovered
        );
        let _ = first_record_start;
    }

    #[test]
    fn test_reader_with_offset_at_record_boundary() {
        // Write several records with default BLOCK_SIZE, note the byte offset of
        // each record boundary, then open a LogReader at that offset and verify
        // it only returns records from that point onward.
        let records: Vec<&[u8]> = vec![
            b"first-record",
            b"second-record",
            b"third-record",
            b"fourth-record",
        ];
        let mut lw = LogWriter::new(Vec::new());
        let mut offsets = vec![0usize]; // offset where each record starts
        for r in &records {
            lw.add_record(r).unwrap();
            offsets.push(lw.current_block_offset);
        }
        let buf = lw.dst;

        // Skip the first two records: seek to the start of the third record.
        let skip_to = offsets[2];
        let mut lr = LogReader::new_with_off(Cursor::new(buf.clone()), true, skip_to).unwrap();
        let mut dst = Vec::new();
        let mut recovered = Vec::new();
        loop {
            match lr.read(&mut dst) {
                Ok(None) => break,
                Ok(Some(_)) => recovered.push(dst.clone()),
                Err(e) => panic!("unexpected error: {}", e),
            }
        }
        assert_eq!(
            recovered,
            vec![b"third-record".to_vec(), b"fourth-record".to_vec()]
        );
    }

    #[test]
    fn test_reader_with_offset_mid_record() {
        // Place the initial_offset in the MIDDLE of a record: the reader should
        // resync and return the next complete record without panicking or
        // returning corrupt data.
        let records: Vec<&[u8]> = vec![b"first-record", b"second-record", b"third-record"];
        let mut lw = LogWriter::new(Vec::new());
        let mut offsets = vec![0usize];
        for r in &records {
            lw.add_record(r).unwrap();
            offsets.push(lw.current_block_offset);
        }
        let buf = lw.dst;

        // Seek to the middle of the first record (past its header, into payload).
        let mid_first = offsets[0] + super::HEADER_SIZE + 3;
        let mut lr = LogReader::new_with_off(Cursor::new(buf.clone()), true, mid_first).unwrap();
        let mut dst = Vec::new();
        let mut recovered = Vec::new();
        loop {
            match lr.read(&mut dst) {
                Ok(None) => break,
                Ok(Some(_)) => recovered.push(dst.clone()),
                Err(e) => panic!("unexpected error: {}", e),
            }
        }
        // The first record's physical start (0) is before mid_first, so it is
        // skipped. The second and third records should be returned.
        assert_eq!(
            recovered,
            vec![b"second-record".to_vec(), b"third-record".to_vec()]
        );
    }

    #[test]
    fn test_reader_with_offset_zero_matches_new() {
        // new_with_off at offset 0 must behave identically to new (regression).
        let records: Vec<&[u8]> = vec![b"alpha", b"beta", b"gamma"];
        let mut lw = LogWriter::new(Vec::new());
        for r in &records {
            lw.add_record(r).unwrap();
        }
        let buf = lw.dst;

        let mut lr_new = LogReader::new(Cursor::new(buf.clone()), true);
        let mut lr_off = LogReader::new_with_off(Cursor::new(buf.clone()), true, 0).unwrap();

        let mut dst_new = Vec::new();
        let mut dst_off = Vec::new();
        let mut all_new = Vec::new();
        let mut all_off = Vec::new();

        loop {
            match lr_new.read(&mut dst_new) {
                Ok(None) => break,
                Ok(Some(_)) => all_new.push(dst_new.clone()),
                Err(e) => panic!("new reader error: {}", e),
            }
        }
        loop {
            match lr_off.read(&mut dst_off) {
                Ok(None) => break,
                Ok(Some(_)) => all_off.push(dst_off.clone()),
                Err(e) => panic!("offset reader error: {}", e),
            }
        }
        assert_eq!(all_new, all_off);
        let expected: Vec<Vec<u8>> = records.iter().map(|r| r.to_vec()).collect();
        assert_eq!(all_new, expected);
    }

    #[test]
    fn test_reader_with_offset_mid_fragmented_record() {
        // Write records with a small block size so that a record spans multiple
        // blocks (fragmented into FIRST/MIDDLE/LAST). Seek to the middle of that
        // fragmented record: the reader should skip the orphaned MIDDLE/LAST
        // fragments (resyncing) and return the next complete record.
        let bs = super::HEADER_SIZE + 5;
        let records: Vec<&[u8]> = vec![
            b"short",
            b"this-is-a-longer-record-spanning-blocks",
            b"after",
        ];
        let mut lw = LogWriter::new(Vec::new());
        lw.block_size = bs;
        let mut offsets = vec![0usize];
        for r in &records {
            lw.add_record(r).unwrap();
            offsets.push(lw.current_block_offset);
        }
        let buf = lw.dst;

        // Compute a file offset that lands in the middle of the second record's
        // fragmented span: past the FIRST fragment but before the LAST.
        let mid_second = offsets[1] + bs + 2;
        let mut lr = LogReader::new_with_off(Cursor::new(buf.clone()), true, mid_second).unwrap();
        lr.blocksize = bs;
        let mut dst = Vec::new();
        let mut recovered = Vec::new();
        loop {
            match lr.read(&mut dst) {
                Ok(None) => break,
                Ok(Some(_)) => recovered.push(dst.clone()),
                Err(e) => panic!("unexpected error: {}", e),
            }
        }
        // The fragmented second record's start is before mid_second so it is
        // skipped. The orphaned MIDDLE/LAST fragments are handled by the
        // resyncing flag. Only "after" should be returned.
        assert_eq!(recovered, vec![b"after".to_vec()]);
    }

    #[test]
    fn test_reader_with_offset_at_end() {
        // Seeking to or past the end of the log returns no records (clean EOF).
        let records: Vec<&[u8]> = vec![b"hello", b"world"];
        let mut lw = LogWriter::new(Vec::new());
        for r in &records {
            lw.add_record(r).unwrap();
        }
        let buf = lw.dst;
        let len = buf.len();

        // Offset exactly at the end.
        let mut lr = LogReader::new_with_off(Cursor::new(buf.clone()), true, len).unwrap();
        let mut dst = Vec::new();
        assert_eq!(lr.read(&mut dst).unwrap(), None);

        // Offset past the end (but within the same block so seek succeeds, then
        // reads hit EOF immediately).
        let mut lr2 = LogReader::new_with_off(Cursor::new(buf.clone()), true, len + 100).unwrap();
        assert_eq!(lr2.read(&mut dst).unwrap(), None);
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
        assert!(got.is_empty());
    }

    #[test]
    fn test_cpp_port_log_read_write() {
        let bs = BLOCK_SIZE;
        let records: Vec<&[u8]> = vec![b"foo", b"bar", b"", b"xxxx"];
        let buf = build_log(&records, bs);
        let mut lr = LogReader::new(buf.as_slice(), true);
        let mut dst = Vec::new();
        for want in &records {
            assert_eq!(lr.read(&mut dst).unwrap(), Some(want.len()));
            assert_eq!(&dst, want);
        }
        // EOF, and reads at EOF keep working (don't error/panic).
        assert_eq!(lr.read(&mut dst).unwrap(), None);
        assert_eq!(lr.read(&mut dst).unwrap(), None);
    }

    #[test]
    fn test_writer_empty_record() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&[]).unwrap();
        assert_eq!(lw.current_block_offset, HEADER_SIZE);

        let mut header = mask_crc(crc::crc32([RecordType::Full as u8])).encode_fixed_vec();
        header.extend_from_slice(&[0, 0, RecordType::Full as u8]);
        assert_eq!(lw.dst, header);
    }

    // Record count bounded down from the reference test's 100000 to keep this fast.
    #[test]
    fn test_cpp_port_log_many_blocks() {
        const N: usize = 2000;
        let records: Vec<Vec<u8>> = (0..N).map(|i| format!("{}.", i).into_bytes()).collect();
        let refs: Vec<&[u8]> = records.iter().map(|r| r.as_slice()).collect();
        let buf = build_log(&refs, BLOCK_SIZE);
        let got = read_all(&buf, BLOCK_SIZE, N + 10);
        assert_eq!(got, records);
    }

    #[test]
    fn test_cpp_port_log_fragmentation() {
        let records: Vec<Vec<u8>> = vec![
            b"small".to_vec(),
            big_string(b"medium", 50000),
            big_string(b"large", 100000),
        ];
        let refs: Vec<&[u8]> = records.iter().map(|r| r.as_slice()).collect();
        let buf = build_log(&refs, BLOCK_SIZE);
        let got = read_all(&buf, BLOCK_SIZE, 100);
        assert_eq!(got, records);
    }

    #[test]
    fn test_cpp_port_log_marginal_trailer() {
        let n = BLOCK_SIZE - 2 * HEADER_SIZE;
        let first = big_string(b"foo", n);
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&first).unwrap();
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE);
        lw.add_record(&[]).unwrap();
        lw.add_record(b"bar").unwrap();
        let buf = lw.dst;

        let got = read_all(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![first, vec![], b"bar".to_vec()]);
    }

    #[test]
    fn test_cpp_port_log_marginal_trailer2() {
        let n = BLOCK_SIZE - 2 * HEADER_SIZE;
        let first = big_string(b"foo", n);
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&first).unwrap();
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE);
        lw.add_record(b"bar").unwrap();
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&first).unwrap();
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE + 4);
        lw.add_record(&[]).unwrap();
        lw.add_record(b"bar").unwrap();
        let buf = lw.dst;

        let got = read_all(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![first, vec![], b"bar".to_vec()]);
    }

    #[test]
    fn test_cpp_port_log_aligned_eof() {
        let n = BLOCK_SIZE - 2 * HEADER_SIZE + 4;
        let first = big_string(b"foo", n);
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&first).unwrap();
        assert_eq!(lw.current_block_offset, BLOCK_SIZE - HEADER_SIZE + 4);
        let buf = lw.dst;

        let got = read_all(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![first]);
    }

    #[test]
    fn test_cpp_port_log_open_for_append() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"hello").unwrap();
        let off = lw.current_block_offset;
        let written_so_far = lw.dst.clone();

        // ReopenForAppend: a fresh writer over the same backing store, positioned at the
        // previously-written offset.
        let mut lw2 = LogWriter::new_with_off(written_so_far, off);
        lw2.add_record(b"world").unwrap();
        let buf = lw2.dst;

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
                if !self.errored {
                    self.errored = true;
                    Err(std::io::Error::other("read error"))
                } else {
                    Ok(0)
                }
            }
        }
        let mut lr = LogReader::new(ErrOnceThenEof { errored: false }, true);
        let mut dst = Vec::new();
        assert!(lr.read(&mut dst).is_err());
    }

    #[test]
    fn test_cpp_port_log_bad_record_type() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
        let mut buf = lw.dst;
        buf[6] += 100;
        fix_checksum(&mut buf, 0, 3);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(got.is_empty());
        assert_eq!(dropped_bytes, 3);
        assert!(message.contains("unknown record type"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_truncated_trailing_record_is_ignored() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
        let mut buf = lw.dst;
        // Drop all payload as well as a header byte.
        buf.truncate(buf.len() - 4);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(got.is_empty());
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    #[test]
    fn test_cpp_port_log_bad_length() {
        let payload_size = BLOCK_SIZE - HEADER_SIZE;
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&big_string(b"bar", payload_size)).unwrap();
        lw.add_record(b"foo").unwrap();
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
        let mut buf = lw.dst;
        buf.truncate(buf.len() - 1);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(got.is_empty());
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    // A length running past the end of the log's last block is a torn write, not corruption.
    #[test]
    fn test_log_length_past_end_of_last_block_is_ignored() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
        lw.add_record(b"bar").unwrap();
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
        let mut buf = lw.dst;
        buf[0] = buf[0].wrapping_add(10);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(got.is_empty());
        assert_eq!(dropped_bytes, 10);
        assert!(message.contains("checksum mismatch"), "{message}");
    }

    #[test]
    fn test_log_zero_padding_is_skipped_silently() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
        lw.add_record(b"bar").unwrap();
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(b"foo").unwrap();
        lw.add_record(&big_string(b"bar", 100000)).unwrap();
        let mut buf = lw.dst;
        buf[6] = RecordType::First as u8;
        fix_checksum(&mut buf, 0, 3);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert_eq!(got, vec![big_string(b"bar", 100000)]);
        assert_eq!(dropped_bytes, 3);
        assert!(message.contains("partial record without end"), "{message}");
    }

    #[test]
    fn test_cpp_port_log_missing_last_is_ignored() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&big_string(b"bar", BLOCK_SIZE)).unwrap();
        let mut buf = lw.dst;
        // Remove the LAST fragment's block, including its header.
        buf.truncate(buf.len() - 14);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(got.is_empty());
        assert_eq!(dropped_bytes, 0);
        assert_eq!(message, "");
    }

    #[test]
    fn test_cpp_port_log_partial_last_is_ignored() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&big_string(b"bar", BLOCK_SIZE)).unwrap();
        let mut buf = lw.dst;
        buf.truncate(buf.len() - 1);

        let (got, dropped_bytes, message) = read_all_reporting(&buf, BLOCK_SIZE, 10);
        assert!(got.is_empty());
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
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&big_string(b"foo", BLOCK_SIZE)).unwrap();
        lw.add_record(&big_string(b"bar", BLOCK_SIZE)).unwrap();
        lw.add_record(b"correct").unwrap();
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
    fn test_cpp_port_log_skip_into_multi_record() {
        let mut lw = LogWriter::new(Vec::new());
        lw.add_record(&big_string(b"foo", 3 * BLOCK_SIZE)).unwrap();
        lw.add_record(b"correct").unwrap();
        let mut lr = LogReader::new_with_off(Cursor::new(lw.dst), true, BLOCK_SIZE).unwrap();
        let mut dst = Vec::new();
        assert_eq!(lr.read(&mut dst).unwrap(), Some(7));
        assert_eq!(dst, b"correct");
        assert!(lr.take_dropped().is_empty());
        assert_eq!(lr.read(&mut dst).unwrap(), None);
    }

    #[test]
    fn test_cpp_port_log_random_read() {
        use rand::{Rng, SeedableRng};

        // Like RandomSkewedString: lengths are skewed towards short records, but range from empty
        // to records spanning several blocks.
        let mut rng = rand::rngs::StdRng::seed_from_u64(301);
        let records: Vec<Vec<u8>> = (0..500)
            .map(|_| {
                let max_len = 1usize << rng.gen_range(0..=17);
                let len = rng.gen_range(0..max_len);
                (0..len).map(|_| rng.gen()).collect()
            })
            .collect();
        let refs: Vec<&[u8]> = records.iter().map(|r| r.as_slice()).collect();
        let buf = build_log(&refs, BLOCK_SIZE);
        assert_eq!(read_all(&buf, BLOCK_SIZE, records.len() + 10), records);
    }

    // Record i of the initial-offset fixture consists of `INITIAL_OFFSET_RECORD_SIZES[i]` copies
    // of b'a' + i.
    const INITIAL_OFFSET_RECORD_SIZES: [usize; 6] = [
        10000, // Two sizable records in first block
        10000,
        2 * BLOCK_SIZE - 1000, // Span three blocks
        1,
        13716,                    // Consume all but two bytes of block 3.
        BLOCK_SIZE - HEADER_SIZE, // Consume the entirety of block 4.
    ];

    fn write_initial_offset_log() -> Vec<u8> {
        let mut lw = LogWriter::new(Vec::new());
        for (i, &size) in INITIAL_OFFSET_RECORD_SIZES.iter().enumerate() {
            lw.add_record(&vec![b'a' + i as u8; size]).unwrap();
        }
        lw.dst
    }

    fn check_initial_offset_record(initial_offset: usize, expected_record: usize) {
        let buf = write_initial_offset_log();
        let mut lr = LogReader::new_with_off(Cursor::new(buf), true, initial_offset).unwrap();
        let mut dst = Vec::new();
        let expected = INITIAL_OFFSET_RECORD_SIZES.iter().enumerate();
        for (i, &size) in expected.skip(expected_record) {
            assert_eq!(
                lr.read(&mut dst).unwrap(),
                Some(size),
                "record {i} read from initial offset {initial_offset}"
            );
            assert!(dst.iter().all(|&b| b == b'a' + i as u8));
        }
        assert!(lr.take_dropped().is_empty());
    }

    fn check_offset_past_end_returns_no_records(offset_past_end: usize) {
        let buf = write_initial_offset_log();
        let initial_offset = buf.len() + offset_past_end;
        let mut lr = LogReader::new_with_off(Cursor::new(buf), true, initial_offset).unwrap();
        let mut dst = Vec::new();
        assert_eq!(lr.read(&mut dst).unwrap(), None);
    }

    #[test]
    fn test_cpp_port_log_read_start() {
        check_initial_offset_record(0, 0);
    }

    #[test]
    fn test_cpp_port_log_read_second_one_off() {
        check_initial_offset_record(1, 1);
    }

    #[test]
    fn test_cpp_port_log_read_second_ten_thousand() {
        check_initial_offset_record(10000, 1);
    }

    #[test]
    fn test_cpp_port_log_read_second_start() {
        check_initial_offset_record(10007, 1);
    }

    #[test]
    fn test_cpp_port_log_read_third_one_off() {
        check_initial_offset_record(10008, 2);
    }

    #[test]
    fn test_cpp_port_log_read_third_start() {
        check_initial_offset_record(20014, 2);
    }

    #[test]
    fn test_cpp_port_log_read_fourth_one_off() {
        check_initial_offset_record(20015, 3);
    }

    #[test]
    fn test_cpp_port_log_read_fourth_first_block_trailer() {
        check_initial_offset_record(BLOCK_SIZE - 4, 3);
    }

    #[test]
    fn test_cpp_port_log_read_fourth_middle_block() {
        check_initial_offset_record(BLOCK_SIZE + 1, 3);
    }

    #[test]
    fn test_cpp_port_log_read_fourth_last_block() {
        check_initial_offset_record(2 * BLOCK_SIZE + 1, 3);
    }

    #[test]
    fn test_cpp_port_log_read_fourth_start() {
        check_initial_offset_record(
            2 * (HEADER_SIZE + 1000) + (2 * BLOCK_SIZE - 1000) + 3 * HEADER_SIZE,
            3,
        );
    }

    #[test]
    fn test_cpp_port_log_read_initial_offset_into_block_padding() {
        check_initial_offset_record(3 * BLOCK_SIZE - 3, 5);
    }

    #[test]
    fn test_cpp_port_log_read_end() {
        check_offset_past_end_returns_no_records(0);
    }

    #[test]
    fn test_cpp_port_log_read_past_end() {
        check_offset_past_end_returns_no_records(5);
    }

    // Arbitrary-length, arbitrary-content records are covered by the `log_roundtrip` proptest.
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
        /// of calls, returning Ok(None) or Err.
        #[test]
        fn log_reader_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..2048),
        ) {
            let mut lr = LogReader::new(Cursor::new(&data), true);
            let mut dst = Vec::with_capacity(256);
            for i in 0..MAX_READ_CALLS {
                match lr.read(&mut dst) {
                    Ok(None) => break,
                    Ok(Some(_)) => {} // got a record, keep reading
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
                    Ok(None) => break,
                    Ok(Some(_)) => {}
                    Err(_) => break,
                }
                assert!(i < MAX_READ_CALLS - 1,
                    "LogReader did not terminate within {} read() calls", MAX_READ_CALLS);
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
                    Ok(None) => break,
                    Ok(Some(_)) => recovered.push(dst.clone()),
                    Err(e) => panic!("roundtrip read error: {}", e),
                }
            }
            assert_eq!(recovered, records);
        }
    }
}
