use crate::util::error::Result;

use super::{IoDone, IoResult};

pub(crate) const POOLED_BUFFERS: usize = 4;
pub(crate) const POOLED_BUFFER_CAPACITY: usize = 1 << 20;

#[derive(Default)]
pub(crate) struct BufferPool {
    spare: Vec<Vec<u8>>,
    reused: u64,
}

impl BufferPool {
    pub(crate) fn take(&mut self) -> Vec<u8> {
        match self.spare.pop() {
            Some(buffer) => {
                self.reused += 1;
                buffer
            }
            None => Vec::new(),
        }
    }

    pub(crate) fn give(&mut self, mut buffer: Vec<u8>) {
        if buffer.capacity() == 0
            || buffer.capacity() > POOLED_BUFFER_CAPACITY
            || self.spare.len() >= POOLED_BUFFERS
        {
            return;
        }
        buffer.clear();
        self.spare.push(buffer);
    }

    pub(crate) fn absorb(&mut self, result: IoResult) -> Result<()> {
        if let IoDone::Appended(buffer) = result? {
            self.give(buffer);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn reused(&self) -> u64 {
        self.reused
    }

    #[cfg(test)]
    pub(crate) fn pooled(&self) -> usize {
        self.spare.len()
    }
}

pub(crate) const IO_CHUNK: usize = 256 * 1024;

pub(crate) struct ChunkSink {
    full: Vec<Vec<u8>>,
    current: Vec<u8>,
    pub(super) len: usize,
}

impl ChunkSink {
    pub(crate) fn new(hint: usize) -> ChunkSink {
        ChunkSink {
            full: Vec::new(),
            current: Vec::with_capacity(hint.min(IO_CHUNK)),
            len: 0,
        }
    }

    pub(crate) fn into_chunks(mut self) -> Chunks {
        if !self.current.is_empty() {
            self.full.push(self.current);
        }
        Chunks {
            parts: self.full,
            len: self.len,
        }
    }
}

impl std::io::Write for ChunkSink {
    fn write(&mut self, mut data: &[u8]) -> std::io::Result<usize> {
        let written = data.len();
        while !data.is_empty() {
            if self.current.len() == IO_CHUNK {
                let next = Vec::with_capacity(IO_CHUNK);
                self.full.push(std::mem::replace(&mut self.current, next));
            }
            let room = IO_CHUNK - self.current.len();
            let Some((head, rest)) = data.split_at_checked(room.min(data.len())) else {
                return Err(std::io::ErrorKind::InvalidInput.into());
            };
            self.current.extend_from_slice(head);
            data = rest;
        }
        self.len += written;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) struct Chunks {
    pub(super) parts: Vec<Vec<u8>>,
    pub(super) len: usize,
}

impl Chunks {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(test)]
    pub(crate) fn concat(&self) -> Vec<u8> {
        self.parts.concat()
    }
}

impl From<Vec<u8>> for Chunks {
    fn from(bytes: Vec<u8>) -> Chunks {
        let len = bytes.len();
        Chunks {
            parts: if bytes.is_empty() {
                Vec::new()
            } else {
                vec![bytes]
            },
            len,
        }
    }
}
