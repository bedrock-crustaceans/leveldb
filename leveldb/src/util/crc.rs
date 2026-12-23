const MASK_OFFSET: u32 = 0xa282_ead8;

/// A running CRC-32C.
#[derive(Default)]
pub(crate) struct Digest(u32);

impl Digest {
    pub fn update(&mut self, data: &[u8]) {
        self.0 = crc32c::crc32c_append(self.0, data);
    }

    pub fn value(&self) -> u32 {
        self.0
    }

    pub fn finalize(self) -> u32 {
        self.0
    }
}

pub(crate) fn digest() -> Digest {
    Digest::default()
}

pub(crate) fn crc32(data: impl AsRef<[u8]>) -> u32 {
    crc32c::crc32c(data.as_ref())
}

pub(crate) fn mask_crc(crc: u32) -> u32 {
    crc.rotate_right(15).wrapping_add(MASK_OFFSET)
}

pub(crate) fn unmask_crc(masked: u32) -> u32 {
    masked.wrapping_sub(MASK_OFFSET).rotate_left(15)
}

#[cfg(test)]
mod tests;
