//! Writing the canonical layout.

#[cfg(test)]
pub(super) mod plain;

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::ops::{Deref, Range};

use super::layout::{LIST, MAP, SET, TABLE, TUPLE, head, varint};
use super::{CompositeError, MAX_DEPTH, SCAN_LIMIT};
use crate::{NUMBER_BAND, Value, ValueDataType, encode_key_value};

/// A scalar slot in a composite body refers to its atom in the table by its
/// place there.
pub(super) const TOKEN_REF: u8 = ValueDataType::ATOM_REFERENCE;

/// The bytes a slot holds a key or a scalar in. Most are a few bytes (a
/// field's name, a small number, a short text), and those are held in
/// place: a composite's content is one of these for each key and scalar
/// it uses, each time it uses one, and an allocation for each is most of
/// what putting the content together would cost.
#[derive(Clone)]
pub(super) enum Atom {
    /// No more than [`Atom::SHORT`] bytes, and how many.
    Short([u8; Atom::SHORT], u8),
    /// More.
    Long(Vec<u8>),
}

impl Atom {
    /// The most bytes an atom holds in place.
    const SHORT: usize = 30;
}

impl From<&[u8]> for Atom {
    fn from(bytes: &[u8]) -> Self {
        if bytes.len() <= Self::SHORT {
            let mut held = [0; Self::SHORT];
            held[..bytes.len()].copy_from_slice(bytes);
            Atom::Short(held, bytes.len() as u8)
        } else {
            Atom::Long(bytes.to_vec())
        }
    }
}

impl From<Vec<u8>> for Atom {
    fn from(bytes: Vec<u8>) -> Self {
        if bytes.len() <= Self::SHORT {
            Atom::from(bytes.as_slice())
        } else {
            Atom::Long(bytes)
        }
    }
}

impl Deref for Atom {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Atom::Short(held, len) => &held[..usize::from(*len)],
            Atom::Long(bytes) => bytes,
        }
    }
}

impl PartialEq for Atom {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl Debug for Atom {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        Debug::fmt(&**self, formatter)
    }
}

/// A composite's content, its keys and scalar values already in the bytes a
/// slot holds them in.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Node {
    /// Entries, each a key's slot and a value, in any order and repeated.
    Map(Vec<(Atom, Node)>),
    /// Items in order, of a tuple.
    Tuple(Vec<Node>),
    /// Items in order, of a list.
    List(Vec<Node>),
    /// Members, in any order and repeated.
    Set(Vec<Node>),
    /// A scalar value: its type byte and its order-preserving encoding.
    Slot(Atom),
}

/// The slot a scalar value is held in: its type byte (every number in the
/// band) and its order-preserving encoding.
pub(super) fn scalar(value: &Value) -> Result<Vec<u8>, CompositeError> {
    match value {
        Value::Float(float) if float.is_nan() => Err(CompositeError::NotANumber),
        Value::Composite(_) => Err(CompositeError::CompositeKey),
        value => {
            let mut slot = vec![u8::from(value.data_type().band(NUMBER_BAND))];
            encode_key_value(value, NUMBER_BAND, &mut slot);
            Ok(slot)
        }
    }
}

thread_local! {
    /// Where [`atom`] writes a scalar before it is held, so that one
    /// held in place is never allocated for.
    static WRITTEN: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// The slot a scalar value is held in, as [`scalar`] gives it.
pub(super) fn atom(value: &Value) -> Result<Atom, CompositeError> {
    match value {
        Value::Float(float) if float.is_nan() => Err(CompositeError::NotANumber),
        Value::Composite(_) => Err(CompositeError::CompositeKey),
        value => Ok(WRITTEN.with_borrow_mut(|slot| {
            slot.clear();
            slot.push(u8::from(value.data_type().band(NUMBER_BAND)));
            encode_key_value(value, NUMBER_BAND, slot);
            Atom::from(slot.as_slice())
        })),
    }
}

/// The node a value is in a composite: a nested composite as its content.
pub(super) fn node(value: &Value) -> Result<Node, CompositeError> {
    match value {
        Value::Composite(composite) => Ok(composite.node()),
        value => atom(value).map(Node::Slot),
    }
}

impl Node {
    pub(super) fn depth(&self) -> usize {
        match self {
            Node::Slot(_) => 0,
            Node::Map(entries) => 1 + entries.iter().map(|(_, v)| v.depth()).max().unwrap_or(0),
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                1 + items.iter().map(Node::depth).max().unwrap_or(0)
            }
        }
    }

    /// Visits every key and scalar the node uses, each time it uses
    /// one: a map's entries in the order held, a key before its value,
    /// and items in order. [`Writer`] writes the slots in this order.
    fn tokens<'a>(&'a self, visit: &mut impl FnMut(&'a [u8])) {
        match self {
            Node::Map(entries) => {
                for (key, value) in entries {
                    visit(key);
                    value.tokens(visit);
                }
            }
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                items.iter().for_each(|item| item.tokens(visit))
            }
            Node::Slot(bytes) => visit(bytes),
        }
    }
}

/// The canonical bytes of `node`, a map, a tuple, a list or a set, refusing one nested
/// deeper than [`MAX_DEPTH`].
pub(super) fn canonical(node: &Node) -> Result<Vec<u8>, CompositeError> {
    if node.depth() > MAX_DEPTH {
        return Err(CompositeError::TooDeep);
    }
    let bytes = encode(node, SCAN_LIMIT);
    // Every count, size and offset is at most the length, so a length that
    // fits in a `u32` is one every reader reads back.
    if u32::try_from(bytes.len()).is_err() {
        return Err(CompositeError::TooLarge);
    }
    Ok(bytes)
}

/// `node` written with offsets in every sequence of more than `limit`
/// items. [`SCAN_LIMIT`] gives the canonical bytes; another limit gives a
/// layout every reader reads but [`Composite::from_bytes`](super::Composite::from_bytes)
/// refuses, which only measurement uses.
///
/// The bytes are those of [`plain::encode`](self::plain), which says what
/// they are and is kept for the tests to compare with. This writes them
/// with a few allocations for the whole node, where that makes several
/// for each slot.
pub(super) fn encode(node: &Node, limit: usize) -> Vec<u8> {
    // Every key and scalar, each numbered the first time it is used, and
    // the number of each use in the order the uses are written. The first
    // few are found again by looking through them, which costs less than
    // a hash map does to make; past them, by hash.
    const FEW: usize = 8;
    let mut numbered: Option<HashMap<&[u8], usize>> = None;
    let mut atoms: Vec<&[u8]> = Vec::new();
    let mut uses: Vec<usize> = Vec::new();
    node.tokens(&mut |bytes| {
        let number = match &mut numbered {
            Some(numbered) => *numbered.entry(bytes).or_insert_with(|| {
                atoms.push(bytes);
                atoms.len() - 1
            }),
            None => match atoms.iter().position(|atom| *atom == bytes) {
                Some(number) => number,
                None => {
                    atoms.push(bytes);
                    if atoms.len() > FEW {
                        numbered = Some(
                            atoms
                                .iter()
                                .enumerate()
                                .map(|(number, atom)| (*atom, number))
                                .collect(),
                        );
                    }
                    atoms.len() - 1
                }
            },
        };
        uses.push(number);
    });
    // The table holds them sorted by bytes: where each number lands.
    let mut sorted: Vec<usize> = (0..atoms.len()).collect();
    sorted.sort_unstable_by(|left, right| atoms[*left].cmp(atoms[*right]));
    let mut places = vec![0; atoms.len()];
    for (place, number) in sorted.iter().enumerate() {
        places[*number] = place;
    }
    let table: Vec<&[u8]> = sorted.iter().map(|number| atoms[*number]).collect();
    let mut out = Vec::new();
    write_seq(TABLE, &table, limit, &mut out);
    let mut writer = Writer {
        uses: uses.iter().map(|number| places[*number]),
        limit,
        out,
        spare: Vec::new(),
        parts: Vec::new(),
    };
    writer.body(node);
    debug_assert!(writer.uses.next().is_none(), "every use was written");
    writer.out
}

/// One item of the sequence being written: the key's place for a map's
/// entry, where the item's bytes are, and what its value is.
struct Part<'a> {
    key: usize,
    bytes: Range<usize>,
    value: &'a Node,
}

/// Writes a node's body after its table.
struct Writer<'a, U> {
    /// The table place of each key and scalar, in the order
    /// [`Node::tokens`] visits them.
    uses: U,
    limit: usize,
    out: Vec<u8>,
    /// Bytes set aside while a sequence's items are put in order or its
    /// head is put before them.
    spare: Vec<u8>,
    /// The items of every sequence being written, the innermost last.
    parts: Vec<Part<'a>>,
}

impl<'a, U: Iterator<Item = usize>> Writer<'a, U> {
    fn place(&mut self) -> usize {
        self.uses
            .next()
            .expect("a use for every key and scalar the node holds")
    }

    /// A map's, a tuple's, a list's or a set's sequence. Its items are written
    /// where it starts, each as it is reached; a map's and a set's are
    /// then put in order, each once; and its head is put before them.
    fn body(&mut self, node: &'a Node) {
        let start = self.out.len();
        let first = self.parts.len();
        let kind = match node {
            Node::Slot(_) => unreachable!("a composite is a map, a tuple, a list or a set"),
            Node::Tuple(items) => {
                self.items(items);
                TUPLE
            }
            Node::List(items) => {
                self.items(items);
                LIST
            }
            Node::Set(members) => {
                self.items(members);
                self.arrange(start, first);
                SET
            }
            Node::Map(entries) => {
                for (_, value) in entries {
                    let at = self.out.len();
                    let key = self.place();
                    varint(key, &mut self.out);
                    self.slot(value);
                    self.parts.push(Part {
                        key,
                        bytes: at..self.out.len(),
                        value,
                    });
                }
                self.arrange(start, first);
                MAP
            }
        };
        self.head(kind, start, first);
        self.parts.truncate(first);
    }

    fn items(&mut self, items: &'a [Node]) {
        for value in items {
            let at = self.out.len();
            self.slot(value);
            self.parts.push(Part {
                key: 0,
                bytes: at..self.out.len(),
                value,
            });
        }
    }

    fn slot(&mut self, node: &'a Node) {
        match node {
            Node::Slot(_) => {
                self.out.push(TOKEN_REF);
                let place = self.place();
                varint(place, &mut self.out);
            }
            nested => {
                self.out.push(ValueDataType::Composite.byte());
                self.body(nested);
            }
        }
    }

    /// Puts the items written from `start`, the parts from `first`, in
    /// the order a map's entries and a set's members are held in: by
    /// key, then by value, an item written twice held once.
    fn arrange(&mut self, start: usize, first: usize) {
        let parts = &mut self.parts[first..];
        parts.sort_by(|left, right| {
            left.key
                .cmp(&right.key)
                .then_with(|| order(left.value, right.value))
        });
        // Equal items under one table are equal bytes.
        let out = &self.out;
        let settled = parts.windows(2).all(|pair| {
            pair[0].bytes.end == pair[1].bytes.start
                && out[pair[0].bytes.clone()] != out[pair[1].bytes.clone()]
        }) && parts.first().is_none_or(|part| part.bytes.start == start);
        if settled {
            return;
        }
        self.spare.clear();
        self.spare.extend_from_slice(&self.out[start..]);
        self.out.truncate(start);
        let mut kept = first;
        for at in first..self.parts.len() {
            let from = self.parts[at].bytes.clone();
            let bytes = &self.spare[from.start - start..from.end - start];
            if kept > first && self.out[self.parts[kept - 1].bytes.clone()] == *bytes {
                continue;
            }
            let to = self.out.len();
            self.out.extend_from_slice(bytes);
            self.parts[kept].bytes = to..self.out.len();
            kept += 1;
        }
        self.parts.truncate(kept);
    }

    /// Puts before the items written from `start`, the parts from
    /// `first`, what [`write_seq`] writes before a sequence's items.
    fn head(&mut self, kind: u8, start: usize, first: usize) {
        let parts = &self.parts[first..];
        let count = parts.len();
        let total = self.out.len() - start;
        let width = offset_width(
            count,
            parts.last().map_or(0, |last| last.bytes.start - start),
            self.limit,
        );
        self.spare.clear();
        self.spare.push(head(kind, width));
        varint(count, &mut self.spare);
        let offsets = if width == 0 { 0 } else { width * (count - 1) };
        varint(offsets + total, &mut self.spare);
        if width > 0 {
            for part in &parts[1..] {
                let offset = part.bytes.start - start;
                self.spare
                    .extend_from_slice(&offset.to_be_bytes()[size_of::<usize>() - width..]);
            }
        }
        let before = self.spare.len();
        self.out.resize(self.out.len() + before, 0);
        self.out.copy_within(start..start + total, start + before);
        self.out[start..start + before].copy_from_slice(&self.spare);
    }
}

/// The order of two values under one key, or of two members of a set: a
/// scalar's slot bytes, and a
/// nested composite by its canonical bytes on its own, so the order does not
/// depend on the table of the composite that holds them.
fn order(left_node: &Node, right_node: &Node) -> Ordering {
    match (left_node, right_node) {
        (Node::Slot(a), Node::Slot(b)) => a[..].cmp(&b[..]),
        (Node::Slot(a), _) => [a[0]].cmp(&[ValueDataType::Composite.byte()]),
        (_, Node::Slot(b)) => [ValueDataType::Composite.byte()].cmp(&[b[0]]),
        (left, right) => {
            let mut a = vec![ValueDataType::Composite.byte()];
            a.extend(encode(left, SCAN_LIMIT));
            let mut b = vec![ValueDataType::Composite.byte()];
            b.extend(encode(right, SCAN_LIMIT));
            a.cmp(&b)
        }
    }
}

/// How wide each offset of a sequence of `count` items is written, the
/// last of which starts `last` bytes after the first: the narrowest
/// width that holds `last`, or none for a sequence of no more than
/// `limit` items.
fn offset_width(count: usize, last: usize, limit: usize) -> usize {
    if count > limit && count > 1 {
        if last < 1 << 8 {
            1
        } else if last < 1 << 16 {
            2
        } else {
            4
        }
    } else {
        0
    }
}

/// `head · count · size · offsets · items`: offsets, each of the narrowest
/// width that holds the last, when there are more than `limit` items.
pub(super) fn write_seq<T: AsRef<[u8]>>(kind: u8, items: &[T], limit: usize, out: &mut Vec<u8>) {
    let count = items.len();
    let mut starts = Vec::with_capacity(count);
    let mut total = 0usize;
    for item in items {
        starts.push(total);
        total += item.as_ref().len();
    }
    let width = offset_width(count, starts.last().copied().unwrap_or(0), limit);
    out.push(head(kind, width));
    varint(count, out);
    let offsets = if width == 0 { 0 } else { width * (count - 1) };
    varint(offsets + total, out);
    if width > 0 {
        for start in &starts[1..] {
            out.extend_from_slice(&start.to_be_bytes()[size_of::<usize>() - width..]);
        }
    }
    for item in items {
        out.extend_from_slice(item.as_ref());
    }
}
