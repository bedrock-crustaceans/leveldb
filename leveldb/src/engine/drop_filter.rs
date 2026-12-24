use crate::util::cmp::Comparator;
use crate::util::error::{Error, ErrorKind, Result};
use crate::util::key_types::{InternalKey, ParsedInternalKey, UserKey, ValueType};
use crate::util::types::SequenceNumber;
use std::cmp::Ordering;

pub(super) struct DropFilter {
    smallest_seq: SequenceNumber,
    paranoid: bool,
    current_ukey: Option<Vec<u8>>,
    last_seq_for_key: SequenceNumber,
    last_unknown: Option<Vec<u8>>,
}

impl DropFilter {
    pub(super) fn new(smallest_seq: SequenceNumber, paranoid: bool) -> DropFilter {
        DropFilter {
            smallest_seq,
            paranoid,
            current_ukey: None,
            last_seq_for_key: SequenceNumber::MAX,
            last_unknown: None,
        }
    }

    pub(super) fn should_drop(
        &mut self,
        cmp: &dyn Comparator,
        key: InternalKey<'_>,
        is_base_level: impl FnOnce(UserKey<'_>) -> bool,
    ) -> Result<bool> {
        let Ok(ParsedInternalKey {
            user_key,
            seq,
            value_type,
        }) = key.parse()
        else {
            if key.tag().is_none() && self.paranoid {
                return Err(Error::new(
                    ErrorKind::Corruption,
                    "internal key shorter than 8 bytes",
                ));
            }
            self.last_seq_for_key = SequenceNumber::MAX;
            self.current_ukey = None;
            let repeated = self.last_unknown.as_deref().is_some_and(|last| {
                let last = InternalKey::from_bytes(last);
                last.tag() == key.tag()
                    && cmp.compare(last.user_key().as_bytes(), key.user_key().as_bytes())
                        == Ordering::Equal
            });
            if !repeated {
                self.last_unknown = Some(key.as_bytes().to_vec());
            }
            return Ok(repeated || key.tag().is_none());
        };
        let same = self
            .current_ukey
            .as_deref()
            .is_some_and(|current| cmp.compare(user_key.as_bytes(), current) == Ordering::Equal);
        if !same {
            let current = self.current_ukey.get_or_insert_with(Vec::new);
            current.clear();
            current.extend_from_slice(user_key.as_bytes());
            self.last_seq_for_key = SequenceNumber::MAX;
        }
        let repeated = same && seq == self.last_seq_for_key;
        let drop = repeated
            || self.last_seq_for_key <= self.smallest_seq
            || (value_type == ValueType::Deletion
                && seq <= self.smallest_seq
                && is_base_level(user_key));
        self.last_seq_for_key = seq;
        Ok(drop)
    }
}

#[cfg(test)]
mod tests;
