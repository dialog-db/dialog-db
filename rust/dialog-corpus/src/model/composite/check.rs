//! Whether bytes are a composite's canonical encoding, told in one pass over
//! them: no tree is built and nothing is written again.
//!
//! The encoder writes the table as every scalar the content holds, once,
//! sorted by bytes (here: sorted strictly, each used, each the encoding of its
//! value), then each body with its entries sorted by key, scalars before
//! nested composites and scalars by their atom's place (here: the order is
//! checked as it is met), every varint minimal (`read_varint` refuses any
//! other), every sequence's offsets present exactly when it holds more than
//! [`SCAN_LIMIT`] items, in the narrowest width, each where its item is, and
//! its size the bytes it spans. Bytes that pass all of that are the bytes the
//! encoder writes for them, and bytes that do not are not.
//!
//! One thing is left open: two composites nested beside each other, in a set
//! or under one key, stand in the order of the bytes each has on its own,
//! which are not here to compare. [`Shown::Beside`] says there are some, and
//! [`in_order`](super::encode::in_order) looks at their order.

use std::str::from_utf8;

use super::encode::{TOKEN_REF, looked, scalar, step};
use super::layout::{LAYOUT, MAP, SET, Seq, TABLE, layout_of, read_varint, seq, slot_end};
use super::{MAX_DEPTH, SCAN_LIMIT};
use crate::{ValueDataType, decode_value};

/// What one pass shows of bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shown {
    /// They are a composite's canonical encoding.
    Canonical,
    /// They are, if the composites nested beside each other in them stand in
    /// their order.
    Beside,
    /// They are not.
    Not,
}

/// What one pass over `bytes` shows of them.
pub(super) fn canonical(bytes: &[u8]) -> Shown {
    if layout_of(bytes) != LAYOUT {
        return Shown::Not;
    }
    let Some(table) = seq(bytes, 0).filter(|table| table.kind == TABLE) else {
        return Shown::Not;
    };
    let Some(count) = items_canonical(bytes, &table) else {
        return Shown::Not;
    };
    // The atoms, sorted strictly, each the encoding of its value.
    let mut at = table.items;
    let mut previous: Option<&[u8]> = None;
    for _ in 0..count {
        let Some(end) = slot_end(bytes, at, table.end) else {
            return Shown::Not;
        };
        let Some(atom) = bytes.get(at..end) else {
            return Shown::Not;
        };
        looked(atom.len());
        if previous.is_some_and(|previous| previous >= atom) || !atom_canonical(atom) {
            return Shown::Not;
        }
        previous = Some(atom);
        at = end;
    }
    if at != table.end {
        return Shown::Not;
    }
    // Every atom used, as the encoder's table holds only what is used.
    let mut found = Found {
        used: Used::new(count),
        beside: false,
    };
    match body(bytes, table.end, count, &mut found, 0) {
        Some(end) if end == bytes.len() && found.used.all() => match found.beside {
            true => Shown::Beside,
            false => Shown::Canonical,
        },
        _ => Shown::Not,
    }
}

/// What the pass over a body finds.
struct Found {
    used: Used,
    /// Whether two composites are nested beside each other.
    beside: bool,
}

/// Which atoms a body refers to: a word of bits for up to 64 of them, more
/// in a vector, so a small composite allocates nothing.
enum Used {
    Few(u64, usize),
    Many(Vec<bool>),
}

impl Used {
    fn new(count: usize) -> Self {
        if count <= 64 {
            Used::Few(0, count)
        } else {
            Used::Many(vec![false; count])
        }
    }

    fn mark(&mut self, index: usize) {
        match self {
            Used::Few(bits, _) => *bits |= 1 << index,
            Used::Many(used) => {
                if let Some(slot) = used.get_mut(index) {
                    *slot = true;
                }
            }
        }
    }

    fn all(&self) -> bool {
        match self {
            Used::Few(bits, count) => *count == 0 || *bits == u64::MAX >> (64 - *count),
            Used::Many(used) => used.iter().all(|used| *used),
        }
    }
}

/// The body at `at`, a map, a tuple, a list or a set, checked: where it ends, or
/// `None` when it is not canonical. A set's members are ordered as
/// a key's values are, each once.
fn body(bytes: &[u8], at: usize, atoms: usize, found: &mut Found, depth: usize) -> Option<usize> {
    if depth >= MAX_DEPTH {
        return None;
    }
    let body = seq(bytes, at).filter(|body| body.kind != TABLE)?;
    items_canonical(bytes, &body)?;
    let mut cursor = body.items;
    // The last entry's key and what its value was: an atom's place, or a
    // nested composite.
    let mut last: Option<(usize, Option<usize>)> = None;
    // The last member of a set, as `last` holds a value.
    let mut member: Option<Option<usize>> = None;
    for _ in 0..body.count {
        step();
        let (key, slot) = if body.kind == MAP {
            let (key, slot) = read_varint(bytes, cursor)?;
            if key >= atoms {
                return None;
            }
            found.used.mark(key);
            (Some(key), slot)
        } else {
            (None, cursor)
        };
        let (value, end) = match *bytes.get(slot)? {
            TOKEN_REF => {
                let (index, end) = read_varint(bytes, slot + 1)?;
                if index >= atoms || end > body.end {
                    return None;
                }
                found.used.mark(index);
                (Some(index), end)
            }
            kind if kind == ValueDataType::Composite.byte() => {
                (None, self::body(bytes, slot + 1, atoms, found, depth + 1)?)
            }
            _ => return None,
        };
        if let Some(key) = key {
            if let Some((last_key, last_value)) = last
                && !(key > last_key || key == last_key && after(last_value, value, found))
            {
                return None;
            }
            last = Some((key, value));
        } else if body.kind == SET {
            if let Some(previous) = member
                && !after(previous, value, found)
            {
                return None;
            }
            member = Some(value);
        }
        cursor = end;
    }
    (cursor == body.end).then_some(body.end)
}

/// Whether a value under one key, `value`, comes strictly after the one
/// before it, `last`, as the encoder orders them: scalars first, by their
/// atom's place; a nested composite after them. Of two nested composites
/// this only notes that they are there.
fn after(last: Option<usize>, value: Option<usize>, found: &mut Found) -> bool {
    match (last, value) {
        (Some(last), Some(value)) => value > last,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => {
            found.beside = true;
            true
        }
    }
}

/// Whether a sequence's offsets are as the encoder writes them: present
/// exactly when it holds more than [`SCAN_LIMIT`] items, in the narrowest
/// width that holds the last, each where its item is. The count, if so.
fn items_canonical(bytes: &[u8], seq: &Seq) -> Option<usize> {
    if seq.count <= SCAN_LIMIT || seq.count < 2 {
        return (seq.width == 0).then_some(seq.count);
    }
    // The items' starts, read by stepping: a map's by its entries.
    let mut at = seq.items;
    let mut last = 0;
    for index in 0..seq.count {
        if seq.offset(bytes, index) != Some(at) {
            return None;
        }
        last = at - seq.items;
        at = item_end(bytes, seq, at)?;
    }
    let width = if last < 1 << 8 {
        1
    } else if last < 1 << 16 {
        2
    } else {
        4
    };
    (seq.width == width).then_some(seq.count)
}

/// Where the item at `at` of `seq` ends.
fn item_end(bytes: &[u8], seq: &Seq, at: usize) -> Option<usize> {
    let slot = if seq.kind == MAP {
        read_varint(bytes, at)?.1
    } else {
        at
    };
    slot_end(bytes, slot, seq.end)
}

/// Whether `atom`, a type byte and a scalar's encoding, is the encoding its
/// value is written in, keyed under the type it is keyed under. Text with
/// no zero byte is checked where it is; any other atom is decoded and
/// written again.
fn atom_canonical(atom: &[u8]) -> bool {
    let Some((&kind, payload)) = atom.split_first() else {
        return false;
    };
    if kind > ValueDataType::Number.byte() {
        return false;
    }
    if kind == ValueDataType::String.byte()
        && let Some((&0, text)) = payload.split_last()
        && !text.contains(&0)
    {
        return from_utf8(text).is_ok();
    }
    match decode_value(ValueDataType::from(kind), payload) {
        Some((value, [])) => scalar(&value).is_ok_and(|written| written == atom),
        _ => false,
    }
}
