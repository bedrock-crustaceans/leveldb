use std::ops::Deref;

const INLINE_CAPACITY: usize = 32;

pub(super) enum KeyBuf {
    Inline {
        bytes: [u8; INLINE_CAPACITY],
        len: usize,
    },
    Heap(Vec<u8>),
}

impl KeyBuf {
    pub(super) fn new() -> KeyBuf {
        KeyBuf::Inline {
            bytes: [0; INLINE_CAPACITY],
            len: 0,
        }
    }

    pub(super) fn clear(&mut self) {
        self.truncate(0);
    }

    pub(super) fn truncate(&mut self, len: usize) {
        match self {
            KeyBuf::Inline { len: held, .. } => *held = (*held).min(len),
            KeyBuf::Heap(vec) => vec.truncate(len),
        }
    }

    pub(super) fn extend_from_slice(&mut self, part: &[u8]) {
        match self {
            KeyBuf::Inline { bytes, len } => {
                let end = len.saturating_add(part.len());
                if let Some(room) = bytes.get_mut(*len..end) {
                    room.iter_mut()
                        .zip(part)
                        .for_each(|(slot, byte)| *slot = *byte);
                    *len = end;
                    return;
                }
                let mut vec = Vec::with_capacity(end.saturating_mul(2));
                vec.extend_from_slice(bytes.get(..*len).unwrap_or_default());
                vec.extend_from_slice(part);
                *self = KeyBuf::Heap(vec);
            }
            KeyBuf::Heap(vec) => vec.extend_from_slice(part),
        }
    }

    pub(super) fn into_vec(self) -> Vec<u8> {
        match self {
            KeyBuf::Inline { bytes, len } => bytes.get(..len).unwrap_or_default().to_vec(),
            KeyBuf::Heap(vec) => vec,
        }
    }
}

impl Deref for KeyBuf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            KeyBuf::Inline { bytes, len } => bytes.get(..*len).unwrap_or_default(),
            KeyBuf::Heap(vec) => vec,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_short_keys_stay_inline_and_long_keys_spill_keeping_their_bytes() {
        let mut key = KeyBuf::new();
        key.extend_from_slice(&[1; 20]);
        key.extend_from_slice(&[2; 12]);
        assert!(matches!(key, KeyBuf::Inline { .. }));
        assert_eq!(key.len(), 32);
        key.extend_from_slice(&[3]);
        assert!(matches!(key, KeyBuf::Heap(_)));
        assert_eq!(&key[..20], &[1; 20]);
        assert_eq!(&key[20..32], &[2; 12]);
        assert_eq!(key.last(), Some(&3));
        key.truncate(5);
        assert_eq!(&*key, &[1; 5]);
        key.extend_from_slice(&[9; 40]);
        assert_eq!(key.len(), 45);
        key.clear();
        assert!(key.is_empty());
        assert_eq!(key.into_vec(), Vec::<u8>::new());
    }

    #[test]
    fn test_truncate_beyond_the_length_keeps_the_key() {
        let mut key = KeyBuf::new();
        key.extend_from_slice(b"abc");
        key.truncate(10);
        assert_eq!(&*key, b"abc");
        assert_eq!(key.into_vec(), b"abc".to_vec());
    }
}
