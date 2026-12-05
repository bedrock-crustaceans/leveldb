use crate::util::crc::{self, mask_crc};
use crate::util::error::Error;
#[cfg(test)]
use crate::util::error::Result;

mod decoder;

pub use decoder::{LogDecoder, Next};

#[cfg(test)]
use std::io::Read;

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

/// A stretch of the log that the decoder skipped because it did not hold a valid record.
#[derive(Debug)]
pub struct Dropped {
    pub bytes: usize,
    pub reason: Error,
}

/// Frames records into 32 KiB blocks of a write-ahead log or MANIFEST, buffering the bytes until
/// they are taken.
pub struct LogWriter {
    dst: Vec<u8>,
    current_block_offset: usize,
    block_size: usize,
}

const _: () = assert!(BLOCK_SIZE > HEADER_SIZE);

impl Default for LogWriter {
    fn default() -> LogWriter {
        LogWriter::new()
    }
}

impl LogWriter {
    /// A writer for a new, empty log.
    pub fn new() -> LogWriter {
        LogWriter {
            dst: Vec::new(),
            current_block_offset: 0,
            block_size: BLOCK_SIZE,
        }
    }

    /// A writer that appends at `off` in an existing log file, which must have the default block
    /// size.
    pub fn new_with_off(off: usize) -> LogWriter {
        let mut w = LogWriter::new();
        w.current_block_offset = off % BLOCK_SIZE;
        w
    }

    /// Appends `record`, split into fragments where it crosses a block boundary.
    pub fn add_record(&mut self, mut record: &[u8]) {
        let mut first_frag = true;
        loop {
            let space_left = self.block_size.saturating_sub(self.current_block_offset);

            if space_left < HEADER_SIZE {
                self.dst.resize(self.dst.len() + space_left, 0);
                self.current_block_offset = 0;
            }

            let avail_for_data = self
                .block_size
                .saturating_sub(self.current_block_offset + HEADER_SIZE);

            let encoded_len = u16::try_from(record.len().min(avail_for_data)).unwrap_or(u16::MAX);
            let data_frag_len = usize::from(encoded_len);
            let Some((fragment, remaining)) = record.split_at_checked(data_frag_len) else {
                break;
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

            self.emit_record(recordtype, fragment, encoded_len);
            record = remaining;
            first_frag = false;
            if record.is_empty() {
                break;
            }
        }
    }

    fn emit_record(&mut self, t: RecordType, data: &[u8], encoded_len: u16) {
        let mut digest = crc::digest();
        digest.update(&[t as u8]);
        digest.update(data);

        let chksum = mask_crc(digest.finalize());

        self.dst.extend_from_slice(&chksum.to_le_bytes());
        self.dst.extend_from_slice(&encoded_len.to_le_bytes());
        self.dst.push(t as u8);
        self.dst.extend_from_slice(data);

        self.current_block_offset += HEADER_SIZE + data.len();
    }

    /// Takes the buffered bytes, leaving `spare` as the empty buffer.
    pub fn swap_buffer(&mut self, spare: Vec<u8>) -> Vec<u8> {
        std::mem::replace(&mut self.dst, spare)
    }

    /// Takes the buffered bytes, leaving an empty buffer of the same capacity.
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
mod tests;

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;
    use std::io::Cursor;

    const MAX_READ_CALLS: usize = 10_000;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn log_reader_arbitrary_bytes_no_panic(
            data in proptest::collection::vec(any::<u8>(), 0..2048),
        ) {
            let mut lr = LogReader::new(Cursor::new(&data), true);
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
