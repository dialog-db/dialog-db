//! The walks that need a composite's scalars and not the bytes it is written
//! in: its reference, its hash, whether it is another one, and what is left
//! of it without some of its parts.
//!
//! A composite can name one scalar many times. Each walk looks at the bytes of
//! a long one once, and goes by its place in the table after that, so it takes
//! time in proportion to the composite's bytes.

use std::array;
use std::hash::Hasher;
use std::iter;
use std::ops::Range;
use std::sync::Arc;

use merkle_reference::{Reference, Type};

use super::encode::{Atom, Node, Taken, looked, node, scalar};
use super::layout::{LIST, MAP, SET, Seq, TUPLE, read_varint, seq, slot_end};
use super::{Composite, CompositeError, CompositeKind, SCAN_LIMIT};
use crate::identity::{COMPOSITE, LIST as LIST_TYPE, SET as SET_TYPE};
use crate::{Value, ValueDataType, decode_value};

/// The most bytes of a scalar that are looked at again at every name of it: to
/// remember what a longer one gave is worth its cost, and for one of this
/// length or less it is not.
const SHORT: usize = 64;

/// A composite's table, which finds a scalar without a look at its bytes: by
/// the offsets where it has them, and by where each starts, found once, where
/// it does not.
pub(super) struct Table<'a> {
    composite: &'a Composite,
    table: Option<Seq>,
    starts: [usize; SCAN_LIMIT + 1],
}

/// A part of a sequence: the place of its key, in a map, where its slot starts
/// and where it ends.
struct Part {
    key: Option<usize>,
    slot: usize,
    end: usize,
}

impl<'a> Table<'a> {
    pub(super) fn of(composite: &'a Composite) -> Self {
        let table = composite.table();
        let mut starts = [0; SCAN_LIMIT + 1];
        if let Some(table) = table.as_ref().filter(|table| table.width == 0) {
            let mut at = Some(table.items);
            starts = array::from_fn(|index| {
                let start = at.unwrap_or(table.end);
                if index < table.count {
                    at = at.and_then(|at| slot_end(&composite.buffer, at, table.end));
                    looked(at.map_or(0, |end| end - start));
                }
                start
            });
        }
        Table {
            composite,
            table,
            starts,
        }
    }

    /// Where the atom at `index` is in the buffer.
    pub(super) fn range(&self, index: usize) -> Option<Range<usize>> {
        let table = self.table.as_ref().filter(|table| index < table.count)?;
        let buffer = &self.composite.buffer;
        if table.width > 0 {
            let end = table.offset(buffer, index + 1).unwrap_or(table.end);
            Some(table.offset(buffer, index)?..end)
        } else if table.count <= SCAN_LIMIT {
            Some(self.starts[index]..self.starts[index + 1])
        } else {
            self.composite.key_range(index)
        }
    }

    /// The bytes of the atom at `index`, which counts as a look at them.
    fn atom(&self, index: usize) -> Option<&'a [u8]> {
        let bytes = self.composite.buffer.get(self.range(index)?)?;
        looked(bytes.len());
        Some(bytes)
    }

    /// How many atoms it holds: no more than there are bytes, whatever a table
    /// nothing checked claims.
    fn len(&self) -> usize {
        let count = self.table.as_ref().map_or(0, |table| table.count);
        count.min(self.composite.buffer.len())
    }

    /// The part of `body` at `at`.
    fn part(&self, body: &Seq, at: usize) -> Option<Part> {
        let buffer = &self.composite.buffer;
        let (key, slot) = match body.kind {
            MAP => read_varint(buffer, at).map(|(key, slot)| (Some(key), slot))?,
            _ => (None, at),
        };
        let end = slot_end(buffer, slot, body.end)?;
        Some(Part { key, slot, end })
    }

    /// Where the body of the composite in the slot at `slot` starts, or `None`
    /// for a slot that names an atom.
    fn nested(&self, slot: usize) -> Option<usize> {
        let kind = *self.composite.buffer.get(slot)?;
        (kind == ValueDataType::Composite.byte()).then_some(slot + 1)
    }
}

/// What a walk found for each long scalar, by its place in the table: empty
/// until the first is found.
struct Found<T>(Vec<Option<T>>);

impl<T: Copy> Found<T> {
    fn none() -> Self {
        Found(Vec::new())
    }

    fn at(&self, index: usize) -> Option<T> {
        self.0.get(index).copied().flatten()
    }

    fn keep(&mut self, table: &Table<'_>, index: usize, found: T) {
        if self.0.is_empty() {
            self.0.resize(table.len(), None);
        }
        if let Some(held) = self.0.get_mut(index) {
            *held = Some(found);
        }
    }

    /// What `find` finds in the atom at `index`, found once for a long one.
    fn get(
        &mut self,
        table: &Table<'_>,
        index: usize,
        find: impl FnOnce(&[u8]) -> Option<T>,
    ) -> Option<T> {
        if let Some(found) = self.at(index) {
            return Some(found);
        }
        let atom = table.atom(index)?;
        let found = find(atom)?;
        if atom.len() > SHORT {
            self.keep(table, index, found);
        }
        Some(found)
    }
}

/// The reference of the scalar `atom` holds.
fn referred(atom: &[u8]) -> Option<Reference> {
    let (kind, bytes) = atom.split_first()?;
    let (value, _) = decode_value(ValueDataType::from(*kind), bytes)?;
    Some(value.reference())
}

struct References<'a> {
    table: Table<'a>,
    found: Found<Reference>,
}

impl References<'_> {
    fn atom(&mut self, index: usize) -> Option<Reference> {
        self.found.get(&self.table, index, referred)
    }

    /// The part of `body` at `at`: the place of its key, the reference of its
    /// value, and where it ends.
    fn part(&mut self, body: &Seq, at: usize) -> Option<(Option<usize>, Reference, usize)> {
        let part = self.table.part(body, at)?;
        let value = match self.table.nested(part.slot) {
            Some(nested) => self.body(nested)?,
            None => {
                let index = self.table.composite.atom_index(part.slot, part.end)?;
                self.atom(index)?
            }
        };
        Some((part.key, value, part.end))
    }

    /// The reference of the sequence at `at`, of the parts before the first
    /// that does not read: every part of a composite that was checked does.
    fn body(&mut self, at: usize) -> Option<Reference> {
        let body = seq(&self.table.composite.buffer, at)?;
        let mut items = Vec::new();
        // A key's entries stand together.
        let mut entries: Vec<(usize, Vec<Reference>)> = Vec::new();
        let mut at = body.items;
        while at < body.end {
            let Some((key, value, end)) = self.part(&body, at) else {
                break;
            };
            match (key, entries.last_mut()) {
                (None, _) => items.push(value),
                (Some(key), Some((last, values))) if *last == key => values.push(value),
                (Some(key), _) => entries.push((key, vec![value])),
            }
            at = end;
        }
        Some(match body.kind {
            TUPLE => Type::LIST.list(items),
            LIST => LIST_TYPE.list(items),
            SET => SET_TYPE.set(items),
            _ => {
                let mut named = Vec::with_capacity(entries.len());
                for (key, values) in entries {
                    let value = match values.as_slice() {
                        [one] => *one,
                        _ => Type::SET.set(values),
                    };
                    if let Some(key) = self.atom(key) {
                        named.push((key, value));
                    }
                }
                COMPOSITE.map(named)
            }
        })
    }
}

/// Hashes the content, so two views over different tables hash alike: a long
/// scalar by its bytes where it is first met, and after that by which one it
/// was. All of it goes to the hasher given, whose key a peer does not know. A
/// scalar hashed on its own with a known key would let a peer find two that
/// collide, and make as many composites of the two with one hash as it likes.
struct Hashes<'a, H> {
    table: Table<'a>,
    /// Which of the long scalars met each is, from 1.
    found: Found<u64>,
    met: u64,
    state: &'a mut H,
}

impl<H: Hasher> Hashes<'_, H> {
    fn atom(&mut self, index: usize) -> Option<()> {
        let length = self.table.range(index)?.len();
        self.state.write_usize(length);
        if length <= SHORT {
            self.state.write(self.table.atom(index)?);
        } else {
            match self.found.at(index) {
                Some(met) => self.state.write_u64(met),
                None => {
                    self.state.write_u64(0);
                    self.state.write(self.table.atom(index)?);
                    self.met += 1;
                    self.found.keep(&self.table, index, self.met);
                }
            }
        }
        Some(())
    }

    fn body(&mut self, at: usize) -> Option<()> {
        let body = seq(&self.table.composite.buffer, at)?;
        self.state.write_u8(body.kind);
        self.state.write_usize(body.count);
        let mut at = body.items;
        while at < body.end {
            let part = self.table.part(&body, at)?;
            if let Some(key) = part.key {
                self.atom(key)?;
            }
            match self.table.nested(part.slot) {
                Some(nested) => self.body(nested)?,
                None => {
                    let index = self.table.composite.atom_index(part.slot, part.end)?;
                    self.atom(index)?;
                }
            }
            at = part.end;
        }
        Some(())
    }
}

/// Compares two composites part by part.
struct Pair<'a> {
    left: Table<'a>,
    right: Table<'a>,
    /// Whether they are views of one buffer, where a scalar has one place.
    shared: bool,
    /// The place in the right table of each long scalar of the left one that
    /// was found in both. A table holds a scalar once, so it has one.
    found: Found<usize>,
}

impl Pair<'_> {
    fn atoms(&mut self, left: usize, right: usize) -> bool {
        if self.shared {
            return left == right;
        }
        if let Some(found) = self.found.at(left) {
            return found == right;
        }
        let (Some(a), Some(b)) = (self.left.range(left), self.right.range(right)) else {
            return false;
        };
        // The first two that differ end the walk, so only equal ones are
        // looked at more than once.
        if a.len() != b.len() || self.left.atom(left) != self.right.atom(right) {
            return false;
        }
        if a.len() > SHORT {
            self.found.keep(&self.left, left, right);
        }
        true
    }

    fn bodies(&mut self, left: usize, right: usize) -> Option<bool> {
        if self.shared && left == right {
            return Some(true);
        }
        let (a, b) = (self.left.composite, self.right.composite);
        let (these, those) = (seq(&a.buffer, left)?, seq(&b.buffer, right)?);
        if these.kind != those.kind || these.count != those.count {
            return Some(false);
        }
        let (mut at, mut beside) = (these.items, those.items);
        while at < these.end && beside < those.end {
            let one = self.left.part(&these, at)?;
            let other = self.right.part(&those, beside)?;
            if let (Some(one), Some(other)) = (one.key, other.key)
                && !self.atoms(one, other)
            {
                return Some(false);
            }
            let same = match (self.left.nested(one.slot), self.right.nested(other.slot)) {
                (Some(one), Some(other)) => self.bodies(one, other)?,
                (None, None) => {
                    let one = a.atom_index(one.slot, one.end)?;
                    let other = b.atom_index(other.slot, other.end)?;
                    self.atoms(one, other)
                }
                _ => false,
            };
            if !same {
                return Some(false);
            }
            (at, beside) = (one.end, other.end);
        }
        Some(at == these.end && beside == those.end)
    }
}

impl Composite {
    /// Its identity: for a map, a map under `composite:` from each key's
    /// reference to its value's, or to the `set:` of its values' when it
    /// holds several; for a tuple, the `list:` of its items' references;
    /// for a list, the [`LIST`](crate::identity::LIST) of its items';
    /// for a set, the [`SET`](crate::identity::SET) of its members'.
    pub fn reference(&self) -> Reference {
        let mut references = References {
            table: Table::of(self),
            found: Found::none(),
        };
        references
            .body(self.body)
            .unwrap_or_else(|| COMPOSITE.map(Vec::<(Reference, Reference)>::new()))
    }

    /// Hashes its content, whatever buffer holds it.
    pub(super) fn hash_into<H: Hasher>(&self, state: &mut H) {
        let mut hashes = Hashes {
            table: Table::of(self),
            found: Found::none(),
            met: 0,
            state,
        };
        hashes.body(self.body);
    }

    /// Whether two composites hold the same content, whatever buffers hold
    /// them: compared part by part, never written again.
    pub(super) fn same(&self, other: &Self) -> bool {
        // One view of one buffer is itself: a value bound to a variable and
        // compared with what it was bound from is this.
        if self.body == other.body && Arc::ptr_eq(&self.buffer, &other.buffer) {
            return true;
        }
        if self.is_root() && other.is_root() {
            return self.buffer == other.buffer;
        }
        let mut pair = Pair {
            left: Table::of(self),
            right: Table::of(other),
            shared: Arc::ptr_eq(&self.buffer, &other.buffer),
            found: Found::none(),
        };
        pair.bodies(self.body, other.body).unwrap_or(false)
    }

    /// The type each key is held under ([`Value::stratum`], so every number is
    /// a number), in canonical order, a key once for each value it holds: none
    /// for one that is no map. No key is decoded.
    pub fn key_types(&self) -> impl Iterator<Item = ValueDataType> + '_ {
        let table = Table::of(self);
        let body = self.seq().filter(|body| body.kind == MAP);
        let mut at = body.as_ref().map_or(0, |body| body.items);
        iter::from_fn(move || {
            let body = body.as_ref().filter(|body| at < body.end)?;
            let part = table.part(body, at)?;
            at = part.end;
            let kind = self.buffer.get(table.range(part.key?)?.start)?;
            Some(ValueDataType::from(*kind))
        })
    }

    /// A tuple or a list without its first `count` items: `None` for a set or
    /// a map, and for one that holds fewer. Made without decoding the items,
    /// as collecting them would, each with a copy of the scalar it names.
    pub fn after(&self, count: usize) -> Option<Self> {
        self.between(count, 0)
    }

    /// A tuple or a list without its first `first` items and its last `last`,
    /// as [`after`](Self::after) makes it.
    pub fn between(&self, first: usize, last: usize) -> Option<Self> {
        if !matches!(self.kind(), CompositeKind::Tuple | CompositeKind::List) {
            return None;
        }
        let end = self.len().checked_sub(last)?;
        let kept = end.checked_sub(first)?;
        let body = self.seq()?;
        let table = Table::of(self);
        // Where the item `count` after the one at `from`, itself `index`, is.
        let start = |from: usize, index: usize, count: usize| match index + count {
            at if at == body.count => Some(body.end),
            at if body.width > 0 => body.offset(&self.buffer, at),
            _ => (0..count).try_fold(from, |at, _| Some(table.part(&body, at)?.end)),
        };
        let from = start(body.items, 0, first)?;
        let to = start(from, first, kept)?;
        let own = match body.kind {
            TUPLE => Node::Tuple(Vec::new()),
            _ => Node::List(Vec::new()),
        };
        self.joined(own, iter::once(from..to)).ok()
    }

    /// `own` with the parts of this composite in `spans` after its own.
    fn joined<I>(&self, own: Node, spans: I) -> Result<Self, CompositeError>
    where
        I: IntoIterator<Item = Range<usize>>,
    {
        let of = self.clone();
        let spans = spans.into_iter().collect();
        Self::of(&Node::Joined(Box::new(own), Taken { of, spans }))
    }

    /// Where all its parts are.
    fn span(&self) -> Range<usize> {
        self.seq().map_or(0..0, |body| body.items..body.end)
    }

    /// A tuple or a list with `items` before its own: refused, as
    /// [`CompositeError::Malformed`], for a set or a map. Its own items are
    /// not decoded.
    pub fn preceded_by<I>(&self, items: I) -> Result<Self, CompositeError>
    where
        I: IntoIterator<Item = Value>,
    {
        let own = items.into_iter().map(|item| node(&item));
        let own = own.collect::<Result<Vec<_>, _>>()?;
        let own = match self.kind() {
            CompositeKind::Tuple => Node::Tuple(own),
            CompositeKind::List => Node::List(own),
            _ => return Err(CompositeError::Malformed),
        };
        self.joined(own, iter::once(self.span()))
    }

    /// A map without the entries of `keys`: `None` for one that is no map. Its
    /// entries are not decoded.
    pub fn without<'k, I>(&self, keys: I) -> Option<Self>
    where
        I: IntoIterator<Item = &'k Value>,
    {
        // The places of the keys, so no key of an entry is compared.
        let mut left_out: Vec<usize> = Vec::new();
        for key in keys {
            left_out.extend(self.key_index(&scalar(key).ok()?));
        }
        let table = Table::of(self);
        let body = self.seq().filter(|body| body.kind == MAP)?;
        let mut at = body.items;
        let mut kept: Vec<Range<usize>> = Vec::new();
        while at < body.end {
            let part = table.part(&body, at)?;
            if !left_out.contains(&part.key?) {
                match kept.last_mut() {
                    Some(last) if last.end == at => last.end = part.end,
                    _ => kept.push(at..part.end),
                }
            }
            at = part.end;
        }
        self.joined(Node::Map(Vec::new()), kept).ok()
    }

    /// A map with `entries` beside its own: refused, as
    /// [`CompositeError::Malformed`], for one that is no map. Its own entries
    /// are not decoded.
    pub fn with<I>(&self, entries: I) -> Result<Self, CompositeError>
    where
        I: IntoIterator<Item = (Value, Value)>,
    {
        if !self.is_map() {
            return Err(CompositeError::Malformed);
        }
        let mut own = Vec::new();
        for (key, value) in entries {
            own.push((Atom::from(scalar(&key)?), node(&value)?));
        }
        self.joined(Node::Map(own), iter::once(self.span()))
    }

    /// Whether it is a map that holds a value under `key`.
    pub fn has(&self, key: &Value) -> bool {
        self.first_span(key).is_some()
    }
}
