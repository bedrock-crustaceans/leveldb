#[cfg(test)]
pub(crate) fn crc32(data: impl AsRef<[u8]>) -> u32 {
    crc32c::crc32c(data.as_ref())
}

/// An incremental CRC32C computation.
pub(crate) struct Digest {
    /// The CRC32C of the bytes seen so far.
    crc: u32,
}

impl Digest {
    pub fn update(&mut self, data: &[u8]) {
        self.crc = crc32c::crc32c_append(self.crc, data);
    }

    pub fn finalize(self) -> u32 {
        self.crc
    }
}

pub(crate) fn digest() -> Digest {
    Digest { crc: 0 }
}

const MASK_DELTA: u32 = 0xa282_ead8;

pub(crate) fn mask_crc(c: u32) -> u32 {
    (c.wrapping_shr(15) | c.wrapping_shl(17)).wrapping_add(MASK_DELTA)
}

pub(crate) fn unmask_crc(mc: u32) -> u32 {
    let rot = mc.wrapping_sub(MASK_DELTA);
    rot.wrapping_shr(17) | rot.wrapping_shl(15)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Standard CRC32C results from rfc3720 section B.4.
    #[test]
    fn test_cpp_port_standard_results() {
        let buf = [0u8; 32];
        assert_eq!(0x8a91_36aa, crc32(buf));

        let buf = [0xffu8; 32];
        assert_eq!(0x62a8_ab43, crc32(buf));

        let mut buf = [0u8; 32];
        for (b, i) in buf.iter_mut().zip(0u8..) {
            *b = i;
        }
        assert_eq!(0x46dd_794e, crc32(buf));

        let mut buf = [0u8; 32];
        for (b, i) in buf.iter_mut().zip((0..32u8).rev()) {
            *b = i;
        }
        assert_eq!(0x113f_db5c, crc32(buf));

        let data: [u8; 48] = [
            0x01, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x14, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x14,
            0x00, 0x00, 0x00, 0x18, 0x28, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert_eq!(0xd996_3a56, crc32(data));
    }

    #[test]
    fn test_cpp_port_values() {
        assert_ne!(crc32(b"a"), crc32(b"foo"));
    }

    #[test]
    fn test_cpp_port_extend() {
        assert_eq!(
            crc32(b"hello world"),
            crc32c::crc32c_append(crc32(b"hello "), b"world")
        );
    }

    #[test]
    fn test_crc_mask_crc() {
        let mut digest = digest();
        digest.update("abcde".as_bytes());
        let sum = digest.finalize();
        assert_eq!(sum, unmask_crc(mask_crc(sum)));
        assert_ne!(sum, mask_crc(sum));
    }
}
