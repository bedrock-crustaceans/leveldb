use super::{BLOCK_SIZE, Dropped, LogDecoder, LogWriter, Next};
use crate::util::error::Result;
use std::io::Read;

pub fn frame<R: AsRef<[u8]>>(records: &[R], block_size: usize) -> Vec<u8> {
    let mut writer = LogWriter::new();
    writer.block_size = block_size;
    for record in records {
        writer.add_record(record.as_ref());
    }
    writer.take_buffered()
}

const READ_BUDGET: usize = 10_000;

pub fn read_records(bytes: &[u8], checksums: bool) -> Vec<Vec<u8>> {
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

pub struct LogReader<R: Read> {
    pub src: R,
    pub decoder: LogDecoder,
    chunk: Vec<u8>,
}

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
