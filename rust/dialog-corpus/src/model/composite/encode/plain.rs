//! The layout written plainly: what [`encode`](super::encode) writes,
//! said in the fewest steps. A table of every key and scalar, sorted,
//! then the body, each slot and each item written on its own and the
//! items of a map or a set sorted and written once.
//!
//! The tests hold the encoder to it.

use std::collections::{BTreeMap, BTreeSet};

use super::super::layout::{LIST, MAP, SET, TABLE, TUPLE, varint};
use super::{Node, TOKEN_REF, order, write_seq};
use crate::ValueDataType;

/// `node` written with offsets in every sequence of more than `limit`
/// items.
pub(in super::super) fn encode(node: &Node, limit: usize) -> Vec<u8> {
    let mut keys: BTreeSet<&[u8]> = BTreeSet::new();
    node.tokens(&mut |key| {
        keys.insert(key);
    });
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
        Node::Tuple(items) => {
            let items: Vec<Vec<u8>> = items.iter().map(|item| slot(item, index, limit)).collect();
            write_seq(TUPLE, &items, limit, out);
        }
        Node::List(items) => {
            let items: Vec<Vec<u8>> = items.iter().map(|item| slot(item, index, limit)).collect();
            write_seq(LIST, &items, limit, out);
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
                .map(|(key, value)| (index[&key[..]], slot(value, index, limit), value))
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

fn slot(node: &Node, index: &BTreeMap<&[u8], usize>, limit: usize) -> Vec<u8> {
    match node {
        Node::Slot(bytes) => {
            let mut out = vec![TOKEN_REF];
            varint(index[&bytes[..]], &mut out);
            out
        }
        nested => {
            let mut out = vec![ValueDataType::Composite.byte()];
            body(nested, index, limit, &mut out);
            out
        }
    }
}
