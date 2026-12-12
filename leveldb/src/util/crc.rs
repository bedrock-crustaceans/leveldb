const MASK_OFFSET: u32 = 0xa282_ead8;

/// A running CRC-32C.
#[derive(Default)]
pub(crate) struct Digest(u32);

impl Digest {
    pub fn update(&mut self, data: &[u8]) {
        self.0 = crc32c::crc32c_append(self.0, data);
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
mod tests {
    use super::*;

    #[test]
    fn crc32c_reference_values() {
        let ascending: Vec<u8> = (0..32).collect();
        let descending: Vec<u8> = (0..32).rev().collect();
        let cases: [(&[u8], u32); 4] = [
            (&[0; 32], 0x8a91_36aa),
            (&[0xff; 32], 0x62a8_ab43),
            (&ascending, 0x46dd_794e),
            (&descending, 0x113f_db5c),
        ];
        for (data, expected) in cases {
            assert_eq!(crc32(data), expected);
        }
        assert_eq!(crc32(b"123456789"), 0xe306_9283);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn digest_matches_one_shot() {
        let mut d = digest();
        d.update(b"hello ");
        d.update(b"world");
        assert_eq!(d.finalize(), crc32(b"hello world"));
        assert_ne!(crc32(b"a"), crc32(b"foo"));
    }

    #[test]
    fn mask_fixed_vectors() {
        assert_eq!(mask_crc(0), MASK_OFFSET);
        assert_eq!(
            mask_crc(0x8000_0000),
            0x0001_0000_u32.wrapping_add(MASK_OFFSET)
        );
        assert_eq!(mask_crc(1), 0x0002_0000_u32.wrapping_add(MASK_OFFSET));
        assert_eq!(mask_crc(0xe306_9283), 0xc78a_b0e5);
    }

    #[test]
    fn mask_round_trips() {
        for crc in [0, 1, 0xdead_beef, u32::MAX, crc32(b"abcde")] {
            assert_eq!(unmask_crc(mask_crc(crc)), crc);
            assert_ne!(mask_crc(crc), crc);
        }
    }
}
