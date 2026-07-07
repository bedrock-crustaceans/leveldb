pub(crate) fn crc32(data: impl AsRef<[u8]>) -> u32 {
    crc32c::crc32c(data.as_ref())
}

pub(crate) struct Digest {
    hasher: crc32c::Crc32cHasher,
}

impl Digest {
    pub fn update(&mut self, data: &[u8]) {
        use std::hash::Hasher;
        self.hasher.write(data);
    }

    pub fn finalize(self) -> u32 {
        use std::hash::Hasher;
        self.hasher.finish() as u32
    }
}

pub(crate) fn digest() -> Digest {
    Digest {
        hasher: crc32c::Crc32cHasher::new(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // C++: CRC.StandardResults (rfc3720 section B.4)
    #[test]
    fn test_cpp_port_standard_results() {
        let buf = [0u8; 32];
        assert_eq!(0x8a9136aa, crc32(&buf));

        let buf = [0xffu8; 32];
        assert_eq!(0x62a8ab43, crc32(&buf));

        let mut buf = [0u8; 32];
        for i in 0..32 {
            buf[i] = i as u8;
        }
        assert_eq!(0x46dd794e, crc32(&buf));

        let mut buf = [0u8; 32];
        for i in 0..32 {
            buf[i] = (31 - i) as u8;
        }
        assert_eq!(0x113fdb5c, crc32(&buf));

        let data: [u8; 48] = [
            0x01, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x14, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x14,
            0x00, 0x00, 0x00, 0x18, 0x28, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert_eq!(0xd9963a56, crc32(&data));
    }

    // C++: CRC.Values
    #[test]
    fn test_cpp_port_values() {
        assert_ne!(crc32(b"a"), crc32(b"foo"));
    }

    // C++: CRC.Extend
    #[test]
    fn test_cpp_port_extend() {
        assert_eq!(
            crc32(b"hello world"),
            crc32c::crc32c_append(crc32(b"hello "), b"world")
        );
    }

    // C++: CRC.Mask -- mask/unmask live in log.rs (mask_crc/unmask_crc) in
    // this port and are already tested there (test_crc_mask_crc).
}
