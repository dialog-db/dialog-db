//! What a scan of a range of values under one attribute may pass over.

use dialog_search_tree::Relevance;

use crate::key::varkey::value_payload_len;
use crate::selector::Constrained;
use crate::{Selector, VALUE_KEY_TAG, encode_bytes};

/// The keys of the value index under one attribute, or every key.
///
/// The value index sorts by value, then attribute, then entity, so a range
/// of values holds the facts of every other attribute whose values are in
/// it. Where a subtree begins and ends within one value, its keys run through
/// that value's attributes in order, and one that begins past the attribute
/// asked for, or ends before it, holds none of its facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnderAttribute {
    /// The attribute asked for, encoded as the index's keys hold it.
    attribute: Option<Vec<u8>>,
    /// Whether the caller reads the range to its end
    /// ([`Selector::read_whole`]).
    whole: bool,
}

impl UnderAttribute {
    /// What a scan for `selector` is after: the facts of its attribute where
    /// it names one and a range of values, and otherwise whatever its key
    /// range holds.
    pub fn of(selector: &Selector<Constrained>) -> Self {
        let ranges = selector.value().is_none()
            && (selector.value_lower().is_some()
                || selector.value_upper().is_some()
                || selector.value_prefix().is_some());
        let attribute = selector.attribute().filter(|_| ranges);
        let whole = match (selector.value_lower(), selector.value_upper()) {
            (Some(lower), Some(upper)) => lower.whole && upper.whole,
            _ => false,
        };
        UnderAttribute {
            attribute: attribute.map(|attribute| {
                let mut encoded = Vec::new();
                encode_bytes(attribute.as_str().as_bytes(), &mut encoded);
                encoded
            }),
            whole,
        }
    }
}

/// Where the attribute of the value index's key `key` begins, or `None` for
/// another index's key, or one cut short before its value ends.
fn attribute_at(key: &[u8]) -> Option<usize> {
    let (&tag, &value_type) = (key.first()?, key.get(1)?);
    if tag != VALUE_KEY_TAG {
        return None;
    }
    let at = 2 + value_payload_len(value_type, key, 2)?;
    (at <= key.len()).then_some(at)
}

impl Relevance for UnderAttribute {
    fn may_hold(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> bool {
        let (Some(attribute), Some(from), Some(to)) = (&self.attribute, from, to) else {
            return true;
        };
        let Some(at) = attribute_at(from) else {
            return true;
        };
        // A text that goes on past a zero begins as the one that ends there
        // does, so `to` is read as a key of its own.
        if attribute_at(to) != Some(at) || from[..at] != to[..at] {
            return true;
        }
        let (from, to) = (&from[at..], &to[at..]);
        // Past the attribute's last key, or up to its first and no further.
        let past = from > attribute.as_slice() && !from.starts_with(attribute);
        let before = to <= attribute.as_slice();
        !past && !before
    }

    fn selects(&self) -> bool {
        self.attribute.is_some()
    }

    fn reads_whole(&self) -> bool {
        self.whole
    }
}
