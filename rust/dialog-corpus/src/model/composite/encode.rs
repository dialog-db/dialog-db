//! Writing the canonical layout.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use super::layout::{LIST, MAP, SET, TABLE, TUPLE, head, varint};
use super::{CompositeError, MAX_DEPTH, SCAN_LIMIT};
use crate::{NUMBER_BAND, Value, ValueDataType, encode_key_value};

/// A scalar slot in a composite body refers to its atom in the table by its
/// place there.
pub(super) const TOKEN_REF: u8 = ValueDataType::ATOM_REFERENCE;

/// A composite's content, its keys and scalar values already in the bytes a
/// slot holds them in.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Node {
    /// Entries, each a key's slot and a value, in any order and repeated.
    Map(Vec<(Vec<u8>, Node)>),
    /// Items in order, of a tuple.
    Tuple(Vec<Node>),
    /// Items in order, of a list.
    List(Vec<Node>),
    /// Members, in any order and repeated.
    Set(Vec<Node>),
    /// A scalar value: its type byte and its order-preserving encoding.
    Slot(Vec<u8>),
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

/// The node a value is in a composite: a nested composite as its content.
pub(super) fn node(value: &Value) -> Result<Node, CompositeError> {
    match value {
        Value::Composite(composite) => Ok(composite.node()),
        value => scalar(value).map(Node::Slot),
    }
}

impl Node {
    fn depth(&self) -> usize {
        match self {
            Node::Slot(_) => 0,
            Node::Map(entries) => 1 + entries.iter().map(|(_, v)| v.depth()).max().unwrap_or(0),
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                1 + items.iter().map(Node::depth).max().unwrap_or(0)
            }
        }
    }

    fn tokens<'a>(&'a self, into: &mut BTreeSet<&'a [u8]>) {
        match self {
            Node::Map(entries) => {
                for (key, value) in entries {
                    into.insert(key);
                    value.tokens(into);
                }
            }
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                items.iter().for_each(|item| item.tokens(into))
            }
            Node::Slot(bytes) => {
                into.insert(bytes);
            }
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
pub(super) fn encode(node: &Node, limit: usize) -> Vec<u8> {
    let mut keys = BTreeSet::new();
    node.tokens(&mut keys);
    let index: BTreeMap<&[u8], usize> = keys
        .iter()
        .enumerate()
        .map(|(at, key)| (*key, at))
        .collect();
    let table: Vec<Vec<u8>> = keys.iter().map(|key| key.to_vec()).collect();
    let mut out = Vec::new();
    write_seq(TABLE, &table, limit, &mut out);
    body(node, &index, limit, &mut out);
    out
}

/// A map's, a tuple's, a list's or a set's sequence, naming keys by their place in
/// `index`. A set's members are sorted as a key's values are, each
/// once.
fn body(node: &Node, index: &BTreeMap<&[u8], usize>, limit: usize, out: &mut Vec<u8>) {
    match node {
        Node::Slot(_) => unreachable!("a composite is a map, a tuple, a list or a set"),
        Node::Tuple(items) | Node::List(items) => {
            let kind = match node {
                Node::List(_) => LIST,
                _ => TUPLE,
            };
            let items: Vec<Vec<u8>> = items.iter().map(|item| slot(item, index, limit)).collect();
            write_seq(kind, &items, limit, out);
        }
        Node::Set(members) => {
            let mut held: Vec<(Vec<u8>, &Node)> = members
                .iter()
                .map(|member| (slot(member, index, limit), member))
                .collect();
            held.sort_by(|a, b| order(a.1, b.1));
            // Equal members under one table are equal slots.
            held.dedup_by(|a, b| a.0 == b.0);
            let items: Vec<Vec<u8>> = held.into_iter().map(|(slot, _)| slot).collect();
            write_seq(SET, &items, limit, out);
        }
        Node::Map(entries) => {
            let mut held: Vec<(usize, Vec<u8>, &Node)> = entries
                .iter()
                .map(|(key, value)| (index[key.as_slice()], slot(value, index, limit), value))
                .collect();
            held.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| order(a.2, b.2)));
            // Equal values under one table are equal slots.
            held.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
            let items: Vec<Vec<u8>> = held
                .into_iter()
                .map(|(key, slot, _)| {
                    let mut item = Vec::with_capacity(slot.len() + 2);
                    varint(key, &mut item);
                    item.extend_from_slice(&slot);
                    item
                })
                .collect();
            write_seq(MAP, &items, limit, out);
        }
    }
}

/// The order of two values under one key, or of two members of a set: a
/// scalar's slot bytes, and a
/// nested composite by its canonical bytes on its own, so the order does not
/// depend on the table of the composite that holds them.
fn order(left_node: &Node, right_node: &Node) -> Ordering {
    match (left_node, right_node) {
        (Node::Slot(a), Node::Slot(b)) => a.cmp(b),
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

fn slot(node: &Node, index: &BTreeMap<&[u8], usize>, limit: usize) -> Vec<u8> {
    match node {
        Node::Slot(bytes) => {
            let mut out = vec![TOKEN_REF];
            varint(index[bytes.as_slice()], &mut out);
            out
        }
        nested => {
            let mut out = vec![ValueDataType::Composite.byte()];
            body(nested, index, limit, &mut out);
            out
        }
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
    let width = if count > limit && count > 1 {
        let last = starts[count - 1];
        if last < 1 << 8 {
            1
        } else if last < 1 << 16 {
            2
        } else {
            4
        }
    } else {
        0
    };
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
