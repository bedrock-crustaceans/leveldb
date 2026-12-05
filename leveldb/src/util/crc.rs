#[cfg(test)]
pub(crate) fn crc32(data: impl AsRef<[u8]>) -> u32 {
    let mut digest = digest();
    digest.update(data.as_ref());
    digest.finalize()
}

pub(crate) struct Digest {
    inner: crc_fast::Digest,
}

impl Digest {
    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    pub fn finalize(self) -> u32 {
        let [a, b, c, d, ..] = self.inner.finalize().to_le_bytes();
        u32::from_le_bytes([a, b, c, d])
    }
}

pub(crate) fn digest() -> Digest {
    Digest {
        inner: crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi),
    }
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
        let mut split = digest();
        split.update(b"hello ");
        split.update(b"world");
        assert_eq!(crc32(b"hello world"), split.finalize());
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
