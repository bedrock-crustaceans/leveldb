use crate::util::crc::{self, mask_crc};
use crate::util::error::Error;
#[cfg(test)]
use crate::util::error::Result;

mod decoder;

#[cfg(test)]
mod golden;

pub use decoder::{LogDecoder, Next};

#[cfg(test)]
use std::io::Read;

const BLOCK_SIZE: usize = 32 * 1024;
const CRC_SIZE: usize = 4;
const LENGTH_SIZE: usize = 2;
const HEADER_SIZE: usize = CRC_SIZE + LENGTH_SIZE + 1;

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
        [
            RecordType::Full,
            RecordType::First,
            RecordType::Middle,
            RecordType::Last,
        ]
        .into_iter()
        .find(|kind| *kind as u8 == typ)
        .ok_or(typ)
    }
}

/// A stretch of the log that the decoder skipped because it held no valid record.
#[derive(Debug)]
pub struct Dropped {
    pub bytes: usize,
    pub reason: Error,
}

/// Frames records into 32 KiB blocks for a write-ahead log or MANIFEST and buffers the bytes
/// until they are taken.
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

    /// A writer that appends at `off` in an existing log file with the default block size.
    pub fn new_with_off(off: usize) -> LogWriter {
        let mut w = LogWriter::new();
        w.current_block_offset = off % BLOCK_SIZE;
        w
    }

    /// Appends `record`, fragmenting it across block boundaries.
    pub fn add_record(&mut self, record: &[u8]) {
        let blocks = record.len() / self.block_size.max(1) + 1;
        self.dst.reserve(record.len() + blocks * HEADER_SIZE);
        let mut rest = record;
        let mut leading = true;
        loop {
            self.pad_block_tail();
            let room = self
                .block_size
                .saturating_sub(self.current_block_offset + HEADER_SIZE)
                .min(usize::from(u16::MAX));
            let Some((fragment, tail)) = rest.split_at_checked(rest.len().min(room)) else {
                return;
            };
            let kind = match (leading, tail.is_empty()) {
                (true, true) => RecordType::Full,
                (true, false) => RecordType::First,
                (false, true) => RecordType::Last,
                (false, false) => RecordType::Middle,
            };
            self.emit(kind, fragment);
            if tail.is_empty() {
                return;
            }
            rest = tail;
            leading = false;
        }
    }

    fn pad_block_tail(&mut self) {
        let left = self.block_size.saturating_sub(self.current_block_offset);
        if left < HEADER_SIZE {
            self.dst.resize(self.dst.len() + left, 0);
            self.current_block_offset = 0;
        }
    }

    fn emit(&mut self, kind: RecordType, fragment: &[u8]) {
        let start = self.dst.len();
        let length = u16::try_from(fragment.len()).unwrap_or(u16::MAX);
        self.dst.extend_from_slice(&[0; 4]);
        self.dst.extend_from_slice(&length.to_le_bytes());
        self.dst.push(kind as u8);
        self.dst.extend_from_slice(fragment);
        let covered = self
            .dst
            .get(start + CRC_SIZE + LENGTH_SIZE..)
            .unwrap_or_default();
        let checksum = mask_crc(crc::crc32(covered));
        if let Some(slot) = self
            .dst
            .get_mut(start..start + CRC_SIZE)
            .and_then(|field| <&mut [u8; CRC_SIZE]>::try_from(field).ok())
        {
            *slot = checksum.to_le_bytes();
        }
        self.current_block_offset += HEADER_SIZE + fragment.len();
    }

    /// Takes the buffered bytes, leaving `spare` as the empty buffer.
    pub fn swap_buffer(&mut self, spare: Vec<u8>) -> Vec<u8> {
        std::mem::replace(&mut self.dst, spare)
    }

    /// Takes the buffered bytes, leaving an empty buffer of the same capacity.
    pub fn take_buffered(&mut self) -> Vec<u8> {
        let spare = Vec::with_capacity(self.dst.len());
        self.swap_buffer(spare)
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

    const READ_BUDGET: usize = 10_000;

    fn drain(bytes: &[u8], checksums: bool) -> Vec<Vec<u8>> {
        let mut reader = LogReader::new(bytes, checksums);
        let mut record = Vec::new();
        let mut records = Vec::new();
        for _ in 0..READ_BUDGET {
            match reader.read(&mut record) {
                Ok(true) => records.push(record.clone()),
                Ok(false) | Err(_) => return records,
            }
        }
        panic!("the reader made no end within {READ_BUDGET} reads");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn arbitrary_bytes_always_terminate(
            noise in proptest::collection::vec(any::<u8>(), 0..2048),
            checksums in any::<bool>(),
        ) {
            drain(&noise, checksums);
        }

        #[test]
        fn written_records_read_back(
            records in proptest::collection::vec(
                proptest::collection::vec(any::<u8>(), 0..256),
                0..20,
            ),
        ) {
            let mut writer = LogWriter::new();
            for record in &records {
                writer.add_record(record);
            }
            prop_assert_eq!(drain(&writer.take_buffered(), true), records);
        }
    }
}
