//! Writing the canonical layout.

use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;
use std::ops::Range;
use std::sync::Arc;

use super::layout::{LIST, MAP, SET, TABLE, TUPLE, head, varint};
use super::{CompositeError, MAX_DEPTH, SCAN_LIMIT};
use crate::{NUMBER_BAND, Value, ValueDataType, encode_key_value};

/// A scalar slot in a composite body refers to its atom in the table by its
/// place there.
pub(super) const TOKEN_REF: u8 = ValueDataType::ATOM_REFERENCE;

/// A scalar in the bytes a slot holds it in: its type byte and its
/// order-preserving encoding. A composite can name one scalar many times, so
/// what is read out of a composite shares the bytes it has there: to name a
/// scalar costs the same however long it is.
#[derive(Clone, Debug)]
pub(crate) enum Atom {
    /// One made for a value.
    Made(Vec<u8>),
    /// One in the table of the composite whose buffer this is.
    Held(Arc<[u8]>, Range<usize>),
}

impl Atom {
    /// Its bytes. Each call counts as a look at all of them, so it is made
    /// once for a scalar and not for each reference to it.
    pub(super) fn bytes(&self) -> &[u8] {
        let bytes = self.slice();
        looked(bytes.len());
        bytes
    }

    fn slice(&self) -> &[u8] {
        match self {
            Atom::Made(bytes) => bytes,
            Atom::Held(buffer, range) => &buffer[range.clone()],
        }
    }

    /// Where its bytes are, which is the same for two references to one
    /// scalar of a composite.
    fn place(&self) -> (usize, usize) {
        let bytes = self.slice();
        (bytes.as_ptr().addr(), bytes.len())
    }
}

impl From<Vec<u8>> for Atom {
    fn from(bytes: Vec<u8>) -> Self {
        Atom::Made(bytes)
    }
}

impl PartialEq for Atom {
    fn eq(&self, other: &Self) -> bool {
        self.bytes() == other.bytes()
    }
}

/// A composite's content, its keys and scalar values already in the bytes a
/// slot holds them in.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Node {
    /// Entries, each a key's slot and a value, in any order and repeated.
    Map(Vec<(Atom, Node)>),
    /// Items in order, of a tuple.
    Tuple(Vec<Node>),
    /// Items in order, of a list.
    List(Vec<Node>),
    /// Members, in any order and repeated.
    Set(Vec<Node>),
    /// A scalar value.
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

/// The node a value is in a composite: a nested composite as its content.
pub(super) fn node(value: &Value) -> Result<Node, CompositeError> {
    match value {
        Value::Composite(composite) => Ok(composite.node()),
        value => scalar(value).map(|atom| Node::Slot(atom.into())),
    }
}

impl Node {
    fn is_nested(&self) -> bool {
        !matches!(self, Node::Slot(_))
    }

    /// Whether this is of the composite type `kind`.
    pub(super) fn is(&self, kind: ValueDataType) -> bool {
        match (kind, self) {
            (ValueDataType::Map, node) => matches!(node, Node::Map(_)),
            (ValueDataType::CompositeRecord, Node::Map(entries)) => entries
                .iter()
                .all(|(key, _)| key.slice().first() == Some(&ValueDataType::Symbol.byte())),
            (ValueDataType::CompositeRecord, _) => false,
            (ValueDataType::Tuple, node) => matches!(node, Node::Tuple(_)),
            (ValueDataType::List, node) => matches!(node, Node::List(_) | Node::Set(_)),
            _ => self.is_nested(),
        }
    }

    pub(super) fn depth(&self) -> usize {
        match self {
            Node::Slot(_) => 0,
            Node::Map(entries) => 1 + entries.iter().map(|(_, v)| v.depth()).max().unwrap_or(0),
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                1 + items.iter().map(Node::depth).max().unwrap_or(0)
            }
        }
    }

    /// Adds each scalar it names, a key or a value, once for each time.
    fn atoms<'a>(&'a self, into: &mut Vec<&'a Atom>) {
        match self {
            Node::Map(entries) => {
                for (key, value) in entries {
                    into.push(key);
                    value.atoms(into);
                }
            }
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                items.iter().for_each(|item| item.atoms(into))
            }
            Node::Slot(atom) => into.push(atom),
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
    let mut named = Vec::new();
    node.atoms(&mut named);
    let (atoms, places) = table(named);
    let mut encoder = Encoder {
        sequences: Vec::new(),
        sizes: Vec::new(),
        ranks: vec![0; atoms.len()],
        ranked: ONE_BYTE,
        tables: ONE_BYTE,
        atoms,
        places,
    };
    let (root, _) = encoder.hold(node, false);
    let mut out = Vec::new();
    write_seq(TABLE, &encoder.atoms, limit, &mut out);
    encoder.write(root, limit, &mut out);
    out
}

/// Where a scalar's bytes are, as [`Atom::place`] has it, and its place in the
/// table.
type Place = ((usize, usize), usize);

/// The table of the scalars `named`, in order and each once, and the place in
/// it of each by where its bytes are. The bytes of a scalar are looked at once
/// for each place they are at, and to sort, and not for each time it is named.
fn table(mut named: Vec<&Atom>) -> (Vec<&[u8]>, Vec<Place>) {
    named.sort_unstable_by_key(|atom| atom.place());
    named.dedup_by_key(|atom| atom.place());
    let mut sorted: Vec<(&[u8], (usize, usize))> = named
        .into_iter()
        .map(|atom| (atom.bytes(), atom.place()))
        .collect();
    let compare = |a: &[u8], b: &[u8]| {
        looked(a.len().min(b.len()));
        a.cmp(b)
    };
    sorted.sort_unstable_by(|(a, _), (b, _)| compare(a, b));
    let mut atoms: Vec<&[u8]> = Vec::with_capacity(sorted.len());
    let mut places = Vec::with_capacity(sorted.len());
    for (bytes, place) in sorted {
        if atoms.last().is_none_or(|last| compare(last, bytes).is_ne()) {
            atoms.push(bytes);
        }
        places.push((place, atoms.len() - 1));
    }
    places.sort_unstable();
    (atoms, places)
}

/// The table under which every place is written in one byte: any of at most
/// [`ONE_BYTE_ATOMS`] atoms. A sequence has one size under all of them.
const ONE_BYTE: usize = 0;
const ONE_BYTE_ATOMS: usize = 1 << 7;

/// A value in a sequence: an atom by its place among all of them, or a
/// sequence by its place in [`Encoder::sequences`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    Atom(usize),
    Nested(usize),
}

/// A value in a sequence, under its key when the sequence is a map.
#[derive(Clone, Copy, Debug)]
struct Item {
    key: Option<usize>,
    part: Part,
}

/// A sequence with its items in the order they are written in, each once
/// where the sequence is a set or a map.
#[derive(Debug)]
struct Sequence {
    kind: u8,
    items: Vec<Item>,
}

/// How a sequence is written under one table.
#[derive(Clone, Copy, Debug)]
struct Size {
    /// The table, or `None` before the first.
    table: Option<usize>,
    /// The bytes of its offsets and its items.
    size: usize,
    /// The width of each offset.
    width: usize,
}

/// The table a nested composite has on its own: the atoms in it.
#[derive(Debug, Default)]
struct Own {
    atoms: BTreeSet<usize>,
    /// How many bytes the atoms are.
    bytes: usize,
    /// How many items the composite holds, at every level.
    items: usize,
    /// The number of this table, given when it is first needed. Two that are
    /// found to hold the same atoms share one.
    table: Cell<Option<usize>>,
}

impl Own {
    fn insert(&mut self, atom: usize, atoms: &[&[u8]]) {
        step();
        if self.atoms.insert(atom) {
            self.bytes += atoms[atom].len();
            self.table.set(None);
        }
    }
}

/// Orders the parts of a composite and writes them.
///
/// It visits a part, or one of the atoms under it, once for each level at
/// worst, so at most [`MAX_DEPTH`] times, and a logarithm of times more to
/// sort. Do not count on less: nearly every value costs its parts alone, and
/// one can be made that costs the bound, over [`ONE_BYTE_ATOMS`] atoms (see
/// below). A visit does not depend on how long an atom is: an atom's bytes
/// are looked at to sort the table and to write it, and not where it is named.
///
/// Two composites beside each other in a set, or under one key, are ordered
/// by the canonical bytes each has on its own, so by its own table and not
/// by the one around it. Neither is written to find that order. The two are
/// walked beside each other as far as their bytes would agree, which is no
/// further than the smaller one goes:
///
/// - The atoms each holds are gathered from what is nested in it, the fewer
///   added to the more, so an atom moves at most a logarithm of times.
/// - A size stands before what it measures, so the walk needs the sizes of
///   the sequences it is in. Those are measured once for a table. Up to
///   [`ONE_BYTE_ATOMS`] atoms every table gives the same ones. Past that a
///   composite is measured again only where one beside it holds exactly the
///   atoms it holds, and they are not the atoms it was last measured with.
///   That can be so at every level, and is the bound above.
struct Encoder<'a> {
    /// Every atom, in order.
    atoms: Vec<&'a [u8]>,
    /// The place of each, by where its bytes are.
    places: Vec<Place>,
    sequences: Vec<Sequence>,
    /// How each sequence is written, under the table it was last measured
    /// with.
    sizes: Vec<Size>,
    /// The place of each atom in the table `ranked`.
    ranks: Vec<usize>,
    ranked: usize,
    /// The number the last table was given.
    tables: usize,
}

impl Encoder<'_> {
    /// Adds `node` with everything nested in it, and answers with the atoms
    /// it holds when it is one to `order`.
    fn hold(&mut self, node: &Node, order: bool) -> (usize, Option<Own>) {
        let (kind, mut items) = match node {
            Node::Slot(_) => unreachable!("a composite is a map, a tuple, a list or a set"),
            Node::Tuple(items) => (TUPLE, self.items(items, order)),
            Node::List(items) => (LIST, self.items(items, order)),
            Node::Set(members) => {
                let nested = members.iter().filter(|member| member.is_nested()).count();
                (SET, self.items(members, order || nested > 1))
            }
            Node::Map(entries) => {
                let mut nested: BTreeMap<usize, usize> = BTreeMap::new();
                for (key, _) in entries.iter().filter(|(_, value)| value.is_nested()) {
                    *nested.entry(self.place(key)).or_default() += 1;
                }
                let items = entries.iter().map(|(key, value)| {
                    let key = self.place(key);
                    let beside = nested.get(&key).is_some_and(|count| *count > 1);
                    let (part, own) = self.part(value, order || beside);
                    (
                        Item {
                            key: Some(key),
                            part,
                        },
                        own,
                    )
                });
                (MAP, items.collect())
            }
        };
        if matches!(kind, MAP | SET) {
            items.sort_by(|(a, own_a), (b, own_b)| {
                let keys = a.key.cmp(&b.key);
                keys.then_with(|| self.order((a.part, own_a), (b.part, own_b)))
            });
            items.dedup_by(|(a, own_a), (b, own_b)| {
                a.key == b.key && self.order((a.part, own_a), (b.part, own_b)) == Ordering::Equal
            });
        }
        let own = order.then(|| self.gather(&mut items));
        self.sequences.push(Sequence {
            kind,
            items: items.into_iter().map(|(item, _)| item).collect(),
        });
        self.sizes.push(Size {
            table: None,
            size: 0,
            width: 0,
        });
        (self.sequences.len() - 1, own)
    }

    fn items(&mut self, nodes: &[Node], order: bool) -> Vec<(Item, Option<Own>)> {
        let items = nodes.iter().map(|node| {
            let (part, own) = self.part(node, order);
            (Item { key: None, part }, own)
        });
        items.collect()
    }

    fn part(&mut self, node: &Node, order: bool) -> (Part, Option<Own>) {
        step();
        match node {
            Node::Slot(atom) => (Part::Atom(self.place(atom)), None),
            nested => {
                let (at, own) = self.hold(nested, order);
                (Part::Nested(at), own)
            }
        }
    }

    /// The place of `atom` among all of them.
    fn place(&self, atom: &Atom) -> usize {
        let place = atom.place();
        let at = self.places.binary_search_by_key(&place, |(held, _)| *held);
        let at = at.expect("every atom of a composite is gathered before it is written");
        self.places[at].1
    }

    /// The atoms of a sequence of `items`: those of the nested composite with
    /// the most, and the others added to them.
    fn gather(&self, items: &mut [(Item, Option<Own>)]) -> Own {
        let nested = items.iter_mut().filter_map(|(_, own)| own.as_mut());
        let mut all = nested
            .max_by_key(|own| own.atoms.len())
            .map(take)
            .unwrap_or_default();
        all.items += items.len();
        for (item, own) in items {
            let own = own.take().unwrap_or_default();
            all.items += own.items;
            let own = own.atoms.into_iter().chain(item.key);
            for atom in own.chain(match item.part {
                Part::Atom(atom) => Some(atom),
                Part::Nested(_) => None,
            }) {
                all.insert(atom, &self.atoms);
            }
        }
        all
    }

    /// The order of two values under one key, or of two members of a set: a
    /// scalar's slot bytes, and a nested composite by its canonical bytes on
    /// its own, so the order does not depend on the table of the composite
    /// that holds them.
    fn order(&mut self, a: (Part, &Option<Own>), b: (Part, &Option<Own>)) -> Ordering {
        const NESTED: u8 = ValueDataType::Composite.byte();
        step();
        match (a, b) {
            ((Part::Atom(a), _), (Part::Atom(b), _)) => a.cmp(&b),
            ((Part::Atom(a), _), _) => self.atoms[a][0].cmp(&NESTED),
            (_, (Part::Atom(b), _)) => NESTED.cmp(&self.atoms[b][0]),
            ((Part::Nested(a), Some(own_a)), (Part::Nested(b), Some(own_b))) => {
                self.order_tables(own_a, own_b).then_with(|| {
                    let table = self.table(own_a, own_b);
                    self.order_bodies(a, b, table)
                })
            }
            _ => unreachable!("composites beside each other have their atoms gathered"),
        }
    }

    /// The order of the bytes of two tables: a head, how many atoms, their
    /// size, the offsets and the atoms.
    fn order_tables(&self, a: &Own, b: &Own) -> Ordering {
        let sized = |own: &Own| {
            let count = own.atoms.len();
            let last = own.atoms.last().map_or(0, |last| self.atoms[*last].len());
            let width = width(count, own.bytes - last, SCAN_LIMIT);
            (head(TABLE, width), count, offsets(count, width) + own.bytes)
        };
        let ((head_a, count_a, size_a), (head_b, count_b, size_b)) = (sized(a), sized(b));
        let heads = head_a
            .cmp(&head_b)
            .then_with(|| order_varints(count_a, count_b))
            .then_with(|| order_varints(size_a, size_b));
        if heads.is_ne() {
            return heads;
        }
        // As many atoms on both sides: up to the first that differ, so do
        // the offsets not.
        let differ = |(a, b): &(&usize, &usize)| {
            step();
            a != b
        };
        let Some((from_a, from_b)) = a.atoms.iter().zip(&b.atoms).find(differ) else {
            return Ordering::Equal;
        };
        let lengths = |own: &Own, from: usize| {
            let rest = own.atoms.range(from..);
            let rest = rest.map(|atom| self.atoms[*atom].len());
            rest.inspect(|_| step()).collect::<Vec<_>>()
        };
        let (rest_a, rest_b) = (lengths(a, *from_a), lengths(b, *from_b));
        // Offsets are as wide on both sides, and written from the high byte.
        let by_offsets = || {
            let (mut start_a, mut start_b) = (0, 0);
            // The last atom ends where no offset says.
            let starts = rest_a.iter().zip(&rest_b).take(rest_a.len() - 1);
            let mut starts = starts.map(|(a, b)| {
                start_a += a;
                start_b += b;
                start_a.cmp(&start_b)
            });
            starts
                .find(|order| order.is_ne())
                .unwrap_or(Ordering::Equal)
        };
        let offset = head_a != head(TABLE, 0);
        let offsets = offset.then(by_offsets).unwrap_or(Ordering::Equal);
        // The atoms stand in their order, and none begins another, so the
        // first two that differ say which bytes are less: by their places,
        // since they can be long and many are ordered by the same two.
        offsets.then_with(|| from_a.cmp(from_b))
    }

    /// The number of the table `a` and `b` both have, with the places of its
    /// atoms at hand.
    fn table(&mut self, a: &Own, b: &Own) -> usize {
        if a.atoms.len() <= ONE_BYTE_ATOMS {
            return ONE_BYTE;
        }
        // The larger of the two keeps the sizes it was measured with.
        let (more, less) = if a.items < b.items { (b, a) } else { (a, b) };
        let table = more.table.get().or(less.table.get()).unwrap_or_else(|| {
            self.tables += 1;
            self.tables
        });
        more.table.set(Some(table));
        less.table.set(Some(table));
        if self.ranked != table {
            for (rank, atom) in a.atoms.iter().enumerate() {
                step();
                self.ranks[*atom] = rank;
            }
            self.ranked = table;
        }
        table
    }

    /// The place of `atom` in the table `table`, or for [`ONE_BYTE`] a number
    /// that orders as it does.
    fn rank(&self, atom: usize, table: usize) -> usize {
        match table {
            ONE_BYTE => atom,
            _ => self.ranks[atom],
        }
    }

    /// The order of the bytes of two sequences under one table.
    fn order_bodies(&mut self, a: usize, b: usize, table: usize) -> Ordering {
        let (size_a, size_b) = (
            self.measure(a, table, SCAN_LIMIT),
            self.measure(b, table, SCAN_LIMIT),
        );
        let (count_a, count_b) = (self.sequences[a].items.len(), self.sequences[b].items.len());
        let heads = head(self.sequences[a].kind, size_a.width)
            .cmp(&head(self.sequences[b].kind, size_b.width))
            .then_with(|| order_varints(count_a, count_b))
            .then_with(|| order_varints(size_a.size, size_b.size));
        if heads.is_ne() {
            return heads;
        }
        if size_a.width > 0 {
            let (mut start_a, mut start_b) = (0, 0);
            for at in 0..count_a - 1 {
                step();
                start_a += self.item_len(self.sequences[a].items[at], table);
                start_b += self.item_len(self.sequences[b].items[at], table);
                if start_a != start_b {
                    return start_a.cmp(&start_b);
                }
            }
        }
        for at in 0..count_a {
            step();
            let (a, b) = (self.sequences[a].items[at], self.sequences[b].items[at]);
            let places = |a: usize, b: usize| match table {
                ONE_BYTE => a.cmp(&b),
                _ => order_varints(self.rank(a, table), self.rank(b, table)),
            };
            if let (Some(a), Some(b)) = (a.key, b.key)
                && a != b
            {
                return places(a, b);
            }
            let order = match (a.part, b.part) {
                (Part::Atom(a), Part::Atom(b)) => places(a, b),
                (Part::Atom(_), Part::Nested(_)) => TOKEN_REF.cmp(&ValueDataType::Composite.byte()),
                (Part::Nested(_), Part::Atom(_)) => ValueDataType::Composite.byte().cmp(&TOKEN_REF),
                (Part::Nested(a), Part::Nested(b)) => self.order_bodies(a, b, table),
            };
            if order.is_ne() {
                return order;
            }
        }
        Ordering::Equal
    }

    /// How the sequence at `at` is written under `table`, and how all that is
    /// nested in it is.
    fn measure(&mut self, at: usize, table: usize, limit: usize) -> Size {
        if self.sizes[at].table == Some(table) {
            return self.sizes[at];
        }
        let count = self.sequences[at].items.len();
        let (mut total, mut last) = (0, 0);
        for index in 0..count {
            step();
            let item = self.sequences[at].items[index];
            if let Part::Nested(nested) = item.part {
                self.measure(nested, table, limit);
            }
            last = total;
            total += self.item_len(item, table);
        }
        let width = width(count, last, limit);
        self.sizes[at] = Size {
            table: Some(table),
            size: offsets(count, width) + total,
            width,
        };
        self.sizes[at]
    }

    /// How many bytes `item` is written in under `table`, what is nested in it
    /// measured already.
    fn item_len(&self, item: Item, table: usize) -> usize {
        let place = |atom: usize| match table {
            ONE_BYTE => 1,
            _ => varint_len(self.ranks[atom]),
        };
        let value = match item.part {
            Part::Atom(atom) => place(atom),
            Part::Nested(at) => {
                let Size { size, .. } = self.sizes[at];
                1 + varint_len(self.sequences[at].items.len()) + varint_len(size) + size
            }
        };
        item.key.map_or(0, place) + 1 + value
    }

    /// Writes the sequence at `root`, which holds every atom, after the table
    /// of them.
    fn write(&mut self, root: usize, limit: usize, out: &mut Vec<u8>) {
        // A measure is kept for the limit canonical bytes have.
        let table = match self.atoms.len() <= ONE_BYTE_ATOMS && limit == SCAN_LIMIT {
            true => ONE_BYTE,
            false => {
                self.tables += 1;
                self.tables
            }
        };
        self.ranks = (0..self.atoms.len()).collect();
        self.ranked = table;
        let Size { size, .. } = self.measure(root, table, limit);
        // The head, a count and a size stand before what is measured.
        out.reserve_exact(size + 1 + 2 * MAX_VARINT);
        self.write_body(root, table, out);
    }

    fn write_body(&self, at: usize, table: usize, out: &mut Vec<u8>) {
        let Sequence { kind, items } = &self.sequences[at];
        let Size { size, width, .. } = self.sizes[at];
        out.push(head(*kind, width));
        varint(items.len(), out);
        varint(size, out);
        if width > 0 {
            let mut start = 0;
            for item in &items[..items.len() - 1] {
                start += self.item_len(*item, table);
                write_offset(start, width, out);
            }
        }
        for item in items {
            step();
            if let Some(key) = item.key {
                varint(key, out);
            }
            match item.part {
                Part::Atom(atom) => {
                    out.push(TOKEN_REF);
                    varint(atom, out);
                }
                Part::Nested(nested) => {
                    out.push(ValueDataType::Composite.byte());
                    self.write_body(nested, table, out);
                }
            }
        }
    }
}

/// The most bytes a varint here is written in.
const MAX_VARINT: usize = 5;

/// How many bytes [`varint`] writes `n` in.
fn varint_len(n: usize) -> usize {
    (n.checked_ilog2().unwrap_or(0) / 7 + 1) as usize
}

/// The order of the bytes [`varint`] writes `a` and `b` in, which is not the
/// order of the two: the low bits are written first.
fn order_varints(mut a: usize, mut b: usize) -> Ordering {
    let byte = |n: usize| (n & 0x7f) | usize::from(n > 0x7f) << 7;
    while a != b {
        let order = byte(a).cmp(&byte(b));
        if order.is_ne() {
            return order;
        }
        a >>= 7;
        b >>= 7;
    }
    Ordering::Equal
}

/// How wide each offset of a sequence of `count` items is written, the last
/// of which starts at `last`: 0 where it is written with none, for at most
/// `limit` items.
fn width(count: usize, last: usize, limit: usize) -> usize {
    match last {
        _ if count <= limit || count < 2 => 0,
        ..0x100 => 1,
        0x100..0x1_0000 => 2,
        _ => 4,
    }
}

/// How many bytes the offsets of `count` items are, each `width` wide. The
/// first has none.
fn offsets(count: usize, width: usize) -> usize {
    width * count.saturating_sub(1)
}

fn write_offset(start: usize, width: usize, out: &mut Vec<u8>) {
    out.extend_from_slice(&start.to_be_bytes()[size_of::<usize>() - width..]);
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
    let width = width(count, starts.last().copied().unwrap_or(0), limit);
    let offsets = offsets(count, width);
    out.reserve(1 + 2 * MAX_VARINT + offsets + total);
    out.push(head(kind, width));
    varint(count, out);
    varint(offsets + total, out);
    if width > 0 {
        for start in &starts[1..] {
            write_offset(*start, width, out);
        }
    }
    for item in items {
        out.extend_from_slice(item.as_ref());
    }
}

#[cfg(any(test, feature = "helpers"))]
thread_local! {
    /// How many parts this thread has visited to write composites, so a test
    /// can say what writing one costs.
    static STEPS: Cell<usize> = const { Cell::new(0) };
    /// How many bytes of scalars this thread has looked at, to copy or to
    /// compare them.
    static LOOKED: Cell<usize> = const { Cell::new(0) };
}

/// How many bytes of scalars this thread has looked at to write composites so
/// far, each once for each time.
#[cfg(any(test, feature = "helpers"))]
pub(crate) fn scalar_bytes() -> usize {
    LOOKED.with(Cell::get)
}

/// Counts `bytes` bytes of a scalar looked at.
pub(super) fn looked(bytes: usize) {
    #[cfg(any(test, feature = "helpers"))]
    LOOKED.with(|count| count.set(count.get() + bytes));
    #[cfg(not(any(test, feature = "helpers")))]
    let _ = bytes;
}

/// How many parts this thread has visited to write composites so far.
#[cfg(any(test, feature = "helpers"))]
pub(crate) fn steps() -> usize {
    STEPS.with(Cell::get)
}

/// Counts one part visited.
fn step() {
    #[cfg(any(test, feature = "helpers"))]
    STEPS.with(|count| count.set(count.get() + 1));
}
