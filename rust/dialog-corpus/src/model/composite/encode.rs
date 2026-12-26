//! Writing the canonical layout.

use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::swap;
use std::ops::Range;
use std::rc::Rc;
use std::sync::Arc;

use super::layout::{LIST, MAP, Parts, SET, Slot, TABLE, TUPLE, head, seq, varint};
use super::walk::Table;
use super::{Composite, CompositeError, MAX_DEPTH, SCAN_LIMIT};
use crate::{NUMBER_BAND, Value, ValueDataType, encode_key_value};

/// A scalar slot in a composite body refers to its atom in the table by its
/// place there.
pub(super) const TOKEN_REF: u8 = ValueDataType::ATOM_REFERENCE;

/// A scalar in the bytes a slot holds it in: its type byte and its
/// order-preserving encoding.
#[derive(Clone, Debug)]
pub(crate) enum Atom {
    /// Encoded on its own.
    Made(Vec<u8>),
    /// As the buffer of a composite holds it, and where in it. Each name of one
    /// scalar of a composite is the one place there, so it is looked at once.
    Held(Arc<[u8]>, Range<usize>),
}

impl Atom {
    /// Its bytes.
    pub(super) fn bytes(&self) -> &[u8] {
        match self {
            Atom::Made(bytes) => bytes,
            Atom::Held(buffer, range) => &buffer[range.clone()],
        }
    }
}

impl From<Vec<u8>> for Atom {
    fn from(bytes: Vec<u8>) -> Self {
        Atom::Made(bytes)
    }
}

/// A composite's content, its keys and scalar values already in the bytes a
/// slot holds them in. A composite that is written already is not taken apart
/// for it: what is nested in another stays in the buffer it is in.
#[derive(Clone, Debug)]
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
    /// A composite, as the buffer it is in has it.
    Held(Composite),
    /// A map, a tuple or a list, and after its own parts some of another one
    /// of its kind. It is what is written, and nested in nothing.
    Joined(Box<Node>, Taken),
}

/// Some of the entries or items of a composite.
#[derive(Clone, Debug)]
pub(crate) struct Taken {
    pub(super) of: Composite,
    /// Where they are in its buffer, in order.
    pub(super) spans: Vec<Range<usize>>,
}

impl Taken {
    /// Each part taken: its key and its value, as places in the table and the
    /// buffer of the composite it is of.
    fn parts(&self) -> impl Iterator<Item = (Option<usize>, Slot)> + '_ {
        let keyed = self.of.is_map();
        let spans = self.spans.iter();
        spans.flat_map(move |span| Parts::new(&self.of.buffer, keyed, span.clone()))
    }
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

/// The node a value is in a composite.
pub(super) fn node(value: &Value) -> Result<Node, CompositeError> {
    match value {
        Value::Composite(composite) => Ok(Node::Held(composite.clone())),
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
            (_, Node::Slot(_)) => false,
            (kind, Node::Held(composite)) => kind.holds(&Value::Composite(composite.clone())),
            (kind, Node::Joined(own, taken)) => {
                own.is(kind) && Node::Held(taken.of.clone()).is(kind)
            }
            (ValueDataType::Map, node) => matches!(node, Node::Map(_)),
            (ValueDataType::CompositeRecord, Node::Map(entries)) => entries
                .iter()
                .all(|(key, _)| key.bytes().first() == Some(&ValueDataType::Symbol.byte())),
            (ValueDataType::CompositeRecord, _) => false,
            (ValueDataType::Tuple, node) => matches!(node, Node::Tuple(_)),
            (ValueDataType::List, node) => matches!(node, Node::List(_) | Node::Set(_)),
            _ => true,
        }
    }

    /// How deep it nests, a scalar not at all. No scalar is decoded.
    pub(super) fn depth(&self) -> usize {
        let deepest = |items: &[Node]| items.iter().map(Node::depth).max().unwrap_or(0);
        match self {
            Node::Slot(_) => 0,
            Node::Map(entries) => 1 + entries.iter().map(|(_, v)| v.depth()).max().unwrap_or(0),
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => 1 + deepest(items),
            Node::Held(composite) => depth(composite, composite.body),
            Node::Joined(own, taken) => {
                let nested = taken.parts().map(|(_, slot)| match slot {
                    Slot::Atom(_) => 1,
                    Slot::Nested(at) => 1 + depth(&taken.of, at),
                });
                nested.fold(own.depth(), usize::max)
            }
        }
    }

    /// This with the parts of its outermost composite made, so that more can
    /// stand beside them: a composite written already is taken apart one level
    /// down, and its scalars and what is nested in it stay in its buffer. No
    /// scalar is decoded.
    pub(super) fn opened(self) -> Node {
        let Node::Held(composite) = self else {
            return self;
        };
        let (kind, _, parts) = parts(&composite, composite.body);
        let table = Table::of(&composite);
        let atom = |index: usize| {
            let range = table.range(index);
            let range = range.expect("a table holds what its composite names");
            Atom::Held(composite.buffer.clone(), range)
        };
        let made = |slot: Slot| match slot {
            Slot::Atom(index) => Node::Slot(atom(index)),
            Slot::Nested(body) => Node::Held(Composite {
                buffer: composite.buffer.clone(),
                body,
            }),
        };
        if kind == MAP {
            let entries = parts.filter_map(|(key, slot)| Some((atom(key?), made(slot))));
            return Node::Map(entries.collect());
        }
        let items = parts.map(|(_, slot)| made(slot)).collect();
        match kind {
            TUPLE => Node::Tuple(items),
            LIST => Node::List(items),
            _ => Node::Set(items),
        }
    }
}

/// How deep what is at `at` of the buffer of `composite` nests.
fn depth(composite: &Composite, at: usize) -> usize {
    let (_, _, parts) = parts(composite, at);
    let nested = parts.map(|(_, slot)| match slot {
        Slot::Atom(_) => 0,
        Slot::Nested(at) => depth(composite, at),
    });
    1 + nested.max().unwrap_or(0)
}

/// The canonical bytes of `node`, a map, a tuple, a list or a set, refusing one nested
/// deeper than [`MAX_DEPTH`].
pub(super) fn canonical(node: &Node) -> Result<Vec<u8>, CompositeError> {
    let mut gathered = Gathered::default();
    if gathered.node(node) > MAX_DEPTH {
        return Err(CompositeError::TooDeep);
    }
    gathered.write(node, SCAN_LIMIT)
}

/// `node` written with offsets in every sequence of more than `limit`
/// items. [`SCAN_LIMIT`] gives the canonical bytes; another limit gives a
/// layout every reader reads but [`Composite::from_bytes`](super::Composite::from_bytes)
/// refuses, which only measurement uses.
pub(super) fn encode(node: &Node, limit: usize) -> Result<Vec<u8>, CompositeError> {
    let mut gathered = Gathered::default();
    gathered.node(node);
    gathered.write(node, limit)
}

/// Whether the composites nested beside each other in `composite`, in a set or
/// under one key, stand in their order, each once. All else of its bytes is
/// canonical.
pub(super) fn in_order(composite: &Composite) -> Result<bool, CompositeError> {
    let node = Node::Held(composite.clone());
    let mut gathered = Gathered::default();
    gathered.node(&node);
    let mut encoder = gathered.encoder()?;
    let (root, _) = encoder.hold(&node, false);
    Ok(encoder.in_order(root as usize, false).is_some())
}

/// What the parts of a composite name, read before any of them is ordered or
/// written.
#[derive(Default)]
struct Gathered<'a> {
    /// The bytes of the scalars, one for each time a made part names one, and
    /// once for each composite that is written already.
    named: Vec<&'a [u8]>,
    sources: Vec<Source<'a>>,
    /// The source of each composite, by where its body is in memory.
    whole: BTreeMap<(usize, usize), usize>,
    /// The source of what a [`Node::Joined`] takes.
    taken: Option<usize>,
    /// How many numbers the items of all sequences are held in, and how many
    /// sequences there are: at most, since what is said twice is held once.
    words: usize,
    sequences: usize,
}

/// A composite that is written already, or some of the parts of one, and what
/// its names of scalars become. One that is nested many times is one source.
struct Source<'a> {
    composite: &'a Composite,
    /// The places in its own table that it names, in order, or `None` for all.
    used: Option<Vec<u32>>,
    /// The place among all the atoms of each of those.
    places: Vec<u32>,
    /// How many parts it holds at every level.
    items: usize,
    depth: usize,
    /// Its place in [`Encoder::sequences`], once it has one.
    sequence: Option<u32>,
    /// Its own table, once it is one to order.
    own: Option<Rc<Own>>,
}

impl Source<'_> {
    /// The place among all the atoms of the one at `index` of its own table.
    fn place(&self, index: usize) -> u32 {
        let at = match &self.used {
            None => index,
            Some(used) => {
                let at = used.binary_search_by_key(&index, |used| *used as usize);
                at.expect("what a composite names is gathered before it is written")
            }
        };
        self.places[at]
    }
}

/// The key of a composite in [`Gathered::whole`].
fn whole(composite: &Composite) -> (usize, usize) {
    (composite.buffer.as_ptr().addr(), composite.body)
}

/// The parts of the sequence at `at` of a composite's buffer, and its kind.
fn parts(composite: &Composite, at: usize) -> (u8, usize, Parts<'_>) {
    // Its buffer was checked by `from_bytes` or written here, which refuses
    // one past `u32::MAX` bytes, the most a varint here reads: every part of
    // it reads back.
    let body = seq(&composite.buffer, at).expect("a composite reads back as it was written");
    let parts = Parts::new(&composite.buffer, body.kind == MAP, body.items..body.end);
    (body.kind, body.count, parts)
}

impl<'a> Gathered<'a> {
    /// Adds what `node` names, and answers with how deep it nests.
    fn node(&mut self, node: &'a Node) -> usize {
        let (words, inner) = match node {
            Node::Slot(atom) => {
                self.named.push(atom.bytes());
                return 0;
            }
            Node::Held(composite) => {
                let key = whole(composite);
                let at = match self.whole.get(&key) {
                    Some(at) => *at,
                    None => {
                        let at = self.source(composite, None);
                        self.whole.insert(key, at);
                        at
                    }
                };
                return self.sources[at].depth;
            }
            Node::Joined(own, taken) => {
                let own = self.node(own);
                let at = self.source(&taken.of, Some(taken));
                self.taken = Some(at);
                return own.max(self.sources[at].depth);
            }
            Node::Map(entries) => {
                let values = entries.iter().map(|(key, value)| {
                    self.named.push(key.bytes());
                    self.node(value)
                });
                let inner = values.max();
                (2 * entries.len(), inner)
            }
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                let inner = items.iter().map(|item| self.node(item)).max();
                (items.len(), inner)
            }
        };
        self.words += words;
        self.sequences += 1;
        1 + inner.unwrap_or(0)
    }

    /// Adds the composite `composite`, or `taken` of it, and answers with its
    /// place among the sources.
    fn source(&mut self, composite: &'a Composite, taken: Option<&'a Taken>) -> usize {
        let whole = taken.is_none() && composite.is_root();
        let mut walked = Walked {
            composite,
            used: (!whole).then(Vec::new),
            items: 0,
            words: 0,
            sequences: 0,
        };
        let depth = match taken {
            None => walked.body(composite.body),
            Some(taken) => {
                let keyed = composite.is_map();
                walked.sequences += 1;
                walked.parts(keyed, taken.parts())
            }
        };
        self.words += walked.words;
        self.sequences += walked.sequences;
        let used = walked.used.map(|mut used| {
            used.sort_unstable();
            used.dedup();
            used.shrink_to_fit();
            used
        });
        let source = Source {
            composite,
            used,
            places: Vec::new(),
            items: walked.items,
            depth,
            sequence: None,
            own: None,
        };
        source.each_atom(|bytes| self.named.push(bytes));
        self.sources.push(source);
        self.sources.len() - 1
    }

    /// Writes `node`, which this was gathered of.
    fn write(self, node: &Node, limit: usize) -> Result<Vec<u8>, CompositeError> {
        let mut encoder = self.encoder()?;
        let (root, _) = encoder.hold(node, false);
        encoder.write(root as usize, limit)
    }

    /// The encoder of what this was gathered of.
    fn encoder(mut self) -> Result<Encoder<'a>, CompositeError> {
        let (atoms, places) = table(self.named);
        // Each takes two bytes or more to write, and every count, size and
        // offset is at most the length, which is one a `u32` holds.
        let numbered = u32::try_from(self.words).is_ok()
            && [atoms.len(), self.sequences]
                .iter()
                .all(|count| *count < NESTED as usize);
        if !numbered {
            return Err(CompositeError::TooLarge);
        }
        for source in &mut self.sources {
            let mut named = Vec::with_capacity(source.named());
            source.each_atom(|bytes| named.push(place(&places, bytes)));
            source.places = named;
        }
        Ok(Encoder {
            sequences: Vec::with_capacity(self.sequences),
            items: Vec::with_capacity(self.words),
            ranks: vec![0; atoms.len()],
            ranked: ONE_BYTE,
            tables: ONE_BYTE,
            atoms,
            places,
            sources: self.sources,
            whole: self.whole,
            taken: self.taken,
        })
    }
}

/// What the walk of a composite that is written already counts.
struct Walked<'a> {
    composite: &'a Composite,
    /// The places in its table that are named, one for each time, where they
    /// may not be all of it.
    used: Option<Vec<u32>>,
    items: usize,
    words: usize,
    sequences: usize,
}

impl Walked<'_> {
    /// Walks the body at `at`, and answers with how deep it nests.
    fn body(&mut self, at: usize) -> usize {
        let (kind, _, parts) = parts(self.composite, at);
        self.sequences += 1;
        self.parts(kind == MAP, parts)
    }

    fn parts(&mut self, keyed: bool, parts: impl Iterator<Item = (Option<usize>, Slot)>) -> usize {
        let mut inner = 0;
        for (key, slot) in parts {
            step();
            self.items += 1;
            self.words += 1 + usize::from(keyed);
            let atom = match slot {
                Slot::Atom(atom) => Some(atom),
                Slot::Nested(at) => {
                    inner = inner.max(self.body(at));
                    None
                }
            };
            if let Some(used) = &mut self.used {
                // A checked place is below the table's count, a `u32`.
                used.extend(key.into_iter().chain(atom).map(|index| index as u32));
            }
        }
        1 + inner
    }
}

impl<'a> Source<'a> {
    /// How many scalars it names, each once.
    fn named(&self) -> usize {
        match &self.used {
            Some(used) => used.len(),
            None => self.composite.table().map_or(0, |table| table.count),
        }
    }

    /// Calls `each` with the bytes of every scalar it names, in order.
    fn each_atom(&self, mut each: impl FnMut(&'a [u8])) {
        let table = Table::of(self.composite);
        for at in 0..self.named() {
            let index = self.used.as_ref().map_or(at, |used| used[at] as usize);
            let range = table.range(index);
            each(&self.composite.buffer[range.expect("a table holds what its composite names")]);
        }
    }
}

/// Where a scalar's bytes start in memory, which is the same for two names of
/// one scalar of a composite, and its place in the table.
type Place = (usize, u32);

/// The table of the scalars `named`, in order and each once, and the place in
/// it of each by where its bytes are. The bytes of a scalar are looked at once
/// for each place they are at, and to sort, and not for each time it is named.
fn table(mut named: Vec<&[u8]>) -> (Vec<&[u8]>, Vec<Place>) {
    // Each has a byte that says its type, so no two start at one place.
    named.sort_unstable_by_key(|bytes| bytes.as_ptr().addr());
    named.dedup_by_key(|bytes| bytes.as_ptr().addr());
    named.iter().for_each(|bytes| looked(bytes.len()));
    let compare = |a: &[u8], b: &[u8]| {
        looked(a.len().min(b.len()));
        a.cmp(b)
    };
    named.sort_unstable_by(|a, b| compare(a, b));
    let mut places = Vec::with_capacity(named.len());
    let mut last: Option<(&[u8], u32)> = None;
    named.retain(|bytes| {
        let at = match last {
            Some((held, at)) if compare(held, bytes).is_eq() => at,
            // One past the most a `u32` holds is refused before it is used.
            Some((_, at)) => at.saturating_add(1),
            None => 0,
        };
        places.push((bytes.as_ptr().addr(), at));
        let new = last.is_none_or(|(_, held)| held != at);
        last = Some((bytes, at));
        new
    });
    places.sort_unstable();
    (named, places)
}

/// The place in the table of the scalar whose bytes are `bytes`.
fn place(places: &[Place], bytes: &[u8]) -> u32 {
    let start = bytes.as_ptr().addr();
    let at = places.binary_search_by_key(&start, |(held, _)| *held);
    places[at.expect("every atom of a composite is gathered before it is written")].1
}

/// The table under which every place is written in one byte: any of at most
/// [`ONE_BYTE_ATOMS`] atoms. A sequence has one size under all of them.
const ONE_BYTE: u32 = 1;
const ONE_BYTE_ATOMS: usize = 1 << 7;
/// The table of a sequence that was not measured.
const UNMEASURED: u32 = 0;

/// A value in a sequence: an atom by its place among all of them, or a
/// sequence by its place in [`Encoder::sequences`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    Atom(usize),
    Nested(usize),
}

/// The bit of a number that says it is the place of a sequence, and not of an
/// atom.
const NESTED: u32 = 1 << 31;

/// A value in a sequence, under its key when the sequence is a map: a
/// composite can hold as many as half the bytes it is written in, so each is
/// held in as few bytes as say it.
#[derive(Clone, Copy, Debug)]
struct Item {
    /// The place of its key, or [`Item::NO_KEY`].
    key: u32,
    /// The place of an atom, or that of a sequence and [`NESTED`].
    part: u32,
}

impl Item {
    const NO_KEY: u32 = u32::MAX;

    fn key(self) -> Option<usize> {
        (self.key != Self::NO_KEY).then_some(self.key as usize)
    }

    fn part(self) -> Part {
        match self.part & NESTED {
            0 => Part::Atom(self.part as usize),
            _ => Part::Nested((self.part & !NESTED) as usize),
        }
    }
}

/// A sequence with its items in the order they are written in, each once
/// where the sequence is a set or a map, and how it is written under the table
/// it was last measured with.
#[derive(Clone, Copy, Debug)]
struct Sequence {
    kind: u8,
    /// The width of each offset.
    width: u8,
    /// Where its items start in [`Encoder::items`].
    start: u32,
    count: u32,
    /// The bytes of its offsets and its items: `u32::MAX` for that many or
    /// more, which is refused.
    size: u32,
    /// The table, or [`UNMEASURED`].
    table: u32,
}

/// How many numbers an item of a sequence of `kind` is held in.
fn words(kind: u8) -> usize {
    match kind {
        MAP => 2,
        _ => 1,
    }
}

/// The table a nested composite has on its own: the atoms in it.
#[derive(Clone, Debug, Default)]
struct Own {
    atoms: BTreeSet<u32>,
    /// How many bytes the atoms are.
    bytes: usize,
    /// How many items the composite holds, at every level.
    items: usize,
    /// The number of this table, given when it is first needed. Two that are
    /// found to hold the same atoms share one.
    table: Cell<Option<u32>>,
}

impl Own {
    fn insert(&mut self, atom: u32, atoms: &[&[u8]]) {
        step();
        if self.atoms.insert(atom) {
            self.bytes += atoms[atom as usize].len();
            self.table.set(None);
        }
    }

    /// The table of a composite that holds `items` items, and `places` of
    /// `atoms`.
    fn of(places: impl IntoIterator<Item = u32>, items: usize, atoms: &[&[u8]]) -> Self {
        let places = places.into_iter().inspect(|_| step());
        let held: BTreeSet<u32> = places.collect();
        Own {
            bytes: held.iter().map(|atom| atoms[*atom as usize].len()).sum(),
            atoms: held,
            items,
            table: Cell::new(None),
        }
    }
}

/// An item, and the table of its value where that is nested and one to order.
type Held = (Item, Option<Rc<Own>>);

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
///
/// A composite that is written already is read from its buffer and not taken
/// apart, and is held once however often it is nested: its items are in their
/// order, so only their places among the atoms and the sizes are new.
struct Encoder<'a> {
    /// Every atom, in order.
    atoms: Vec<&'a [u8]>,
    /// The place of each, by where its bytes are.
    places: Vec<Place>,
    sources: Vec<Source<'a>>,
    whole: BTreeMap<(usize, usize), usize>,
    taken: Option<usize>,
    sequences: Vec<Sequence>,
    /// The items of every sequence, those of one beside each other: the place
    /// of the key, in a map, and an [`Item::part`].
    items: Vec<u32>,
    /// The place of each atom in the table `ranked`.
    ranks: Vec<u32>,
    ranked: u32,
    /// The number the last table was given.
    tables: u32,
}

impl Encoder<'_> {
    /// Adds `node` with everything nested in it, and answers with the atoms
    /// it holds when it is one to `order`.
    fn hold(&mut self, node: &Node, order: bool) -> (u32, Option<Rc<Own>>) {
        match node {
            Node::Slot(_) => unreachable!("a composite is a map, a tuple, a list or a set"),
            Node::Tuple(items) => {
                let items = self.items(items, order);
                self.finish(TUPLE, items, order)
            }
            Node::List(items) => {
                let items = self.items(items, order);
                self.finish(LIST, items, order)
            }
            Node::Set(members) => {
                let nested = members.iter().filter(|member| member.is_nested()).count();
                let items = self.items(members, order || nested > 1);
                self.finish(SET, items, order)
            }
            Node::Map(entries) => self.map(entries, None, order),
            Node::Held(composite) => self.held(composite, order),
            Node::Joined(own, taken) => match own.as_ref() {
                Node::Map(entries) => self.map(entries, Some(taken), order),
                Node::Tuple(items) => (self.join(TUPLE, items, taken), None),
                Node::List(items) => (self.join(LIST, items, taken), None),
                _ => unreachable!("parts are taken after those of a map, a tuple or a list"),
            },
        }
    }

    /// Adds a composite that is written already.
    fn held(&mut self, composite: &Composite, order: bool) -> (u32, Option<Rc<Own>>) {
        let source = self.whole[&whole(composite)];
        let sequence = match self.sources[source].sequence {
            Some(sequence) => sequence,
            None => {
                let sequence = self.expand(source, composite.body);
                self.sources[source].sequence = Some(sequence);
                sequence
            }
        };
        let own = order.then(|| {
            let atoms = &self.atoms;
            let Source {
                places, items, own, ..
            } = &mut self.sources[source];
            let made = || Rc::new(Own::of(places.iter().copied(), *items, atoms));
            own.get_or_insert_with(made).clone()
        });
        (sequence, own)
    }

    /// Adds the sequence at `at` in the buffer of `source`.
    fn expand(&mut self, source: usize, at: usize) -> u32 {
        let (kind, count, parts) = parts(self.sources[source].composite, at);
        let start = self.items.len();
        // What is nested in it comes after it.
        self.items.resize(start + count * words(kind), 0);
        self.fill(source, start, parts);
        self.push(kind, start, count)
    }

    /// Writes the items `parts` of `source` from `at` on.
    fn fill(
        &mut self,
        source: usize,
        mut at: usize,
        parts: impl Iterator<Item = (Option<usize>, Slot)>,
    ) {
        for (key, slot) in parts {
            step();
            if let Some(key) = key {
                self.items[at] = self.sources[source].place(key);
                at += 1;
            }
            self.items[at] = self.slot(source, &slot);
            at += 1;
        }
    }

    /// The [`Item::part`] of a slot of `source`.
    fn slot(&mut self, source: usize, slot: &Slot) -> u32 {
        match slot {
            Slot::Atom(atom) => self.sources[source].place(*atom),
            Slot::Nested(at) => self.expand(source, *at) | NESTED,
        }
    }

    fn push(&mut self, kind: u8, start: usize, count: usize) -> u32 {
        self.sequences.push(Sequence {
            kind,
            width: 0,
            // As many as were counted before, which a `u32` holds.
            start: start as u32,
            count: count as u32,
            size: 0,
            table: UNMEASURED,
        });
        self.sequences.len() as u32 - 1
    }

    /// Adds a tuple or a list of `items` with those `taken` after them.
    fn join(&mut self, kind: u8, items: &[Node], taken: &Taken) -> u32 {
        let own = self.items(items, false);
        let start = self.items.len();
        self.items.extend(own.iter().map(|(item, _)| item.part));
        let at = self.items.len();
        let count = own.len() + taken.parts().count();
        self.items.resize(start + count, 0);
        self.fill(self.source_taken(), at, taken.parts());
        self.push(kind, start, count)
    }

    fn source_taken(&self) -> usize {
        self.taken
            .expect("what is taken of a composite is gathered before it is written")
    }

    /// Adds a map of `entries` and those `taken` beside them.
    fn map(
        &mut self,
        entries: &[(Atom, Node)],
        taken: Option<&Taken>,
        order: bool,
    ) -> (u32, Option<Rc<Own>>) {
        let mut nested: BTreeMap<u32, usize> = BTreeMap::new();
        for (key, _) in entries.iter().filter(|(_, value)| value.is_nested()) {
            *nested.entry(place(&self.places, key.bytes())).or_default() += 1;
        }
        let mut items: Vec<Held> = Vec::with_capacity(entries.len());
        let source = taken.map(|taken| (taken, self.source_taken()));
        if let Some((taken, source)) = source {
            let mut count = 0;
            for (key, slot) in taken.parts() {
                count += 1;
                if let (Some(key), Slot::Nested(_)) = (key, slot) {
                    *nested.entry(self.sources[source].place(key)).or_default() += 1;
                }
            }
            items.reserve_exact(count);
        }
        let beside = |key: u32| nested.get(&key).is_some_and(|count| *count > 1);
        for (key, value) in entries {
            let key = place(&self.places, key.bytes());
            let (part, own) = self.part(value, order || beside(key));
            items.push((Item { key, part }, own));
        }
        if let Some((taken, source)) = source {
            for (key, slot) in taken.parts() {
                step();
                let key = key.expect("an entry of a map has a key");
                let key = self.sources[source].place(key);
                let own = match slot {
                    Slot::Nested(at) if order || beside(key) => Some(self.own(source, at)),
                    _ => None,
                };
                let part = self.slot(source, &slot);
                items.push((Item { key, part }, own));
            }
        }
        self.finish(MAP, items, order)
    }

    /// The table of the composite at `at` in the buffer of `source` on its
    /// own.
    fn own(&self, source: usize, at: usize) -> Rc<Own> {
        let source = &self.sources[source];
        let mut walked = Walked {
            composite: source.composite,
            used: Some(Vec::new()),
            items: 0,
            words: 0,
            sequences: 0,
        };
        walked.body(at);
        let used = walked.used.into_iter().flatten();
        let places = used.map(|index| source.place(index as usize));
        Rc::new(Own::of(places, walked.items, &self.atoms))
    }

    /// Adds the sequence of `items`, in their order and each once where it is
    /// a map or a set, and answers with the atoms it holds when it is one to
    /// `order`.
    fn finish(&mut self, kind: u8, mut items: Vec<Held>, order: bool) -> (u32, Option<Rc<Own>>) {
        if matches!(kind, MAP | SET) {
            items.sort_by(|(a, own_a), (b, own_b)| {
                let keys = a.key.cmp(&b.key);
                keys.then_with(|| self.order((*a, own_a), (*b, own_b)))
            });
            items.dedup_by(|(a, own_a), (b, own_b)| {
                a.key == b.key && self.order((*a, own_a), (*b, own_b)) == Ordering::Equal
            });
        }
        let own = order.then(|| Rc::new(self.gather(&mut items)));
        let start = self.items.len();
        for (item, _) in &items {
            if kind == MAP {
                self.items.push(item.key);
            }
            self.items.push(item.part);
        }
        (self.push(kind, start, items.len()), own)
    }

    fn items(&mut self, nodes: &[Node], order: bool) -> Vec<Held> {
        let items = nodes.iter().map(|node| {
            let (part, own) = self.part(node, order);
            let key = Item::NO_KEY;
            (Item { key, part }, own)
        });
        items.collect()
    }

    /// The [`Item::part`] of `node`, and the atoms it holds when it is nested
    /// and one to `order`.
    fn part(&mut self, node: &Node, order: bool) -> (u32, Option<Rc<Own>>) {
        step();
        match node {
            Node::Slot(atom) => (place(&self.places, atom.bytes()), None),
            nested => {
                let (at, own) = self.hold(nested, order);
                (at | NESTED, own)
            }
        }
    }

    /// The atoms of a sequence of `items`: those of the nested composite with
    /// the most, and the others added to them.
    fn gather(&self, items: &mut [Held]) -> Own {
        let nested = items.iter_mut().filter(|(_, own)| own.is_some());
        let mut all = nested
            .max_by_key(|(_, own)| own.as_ref().map_or(0, |own| own.atoms.len()))
            .and_then(|(_, own)| own.take())
            .map(Rc::unwrap_or_clone)
            .unwrap_or_default();
        all.items += items.len();
        for (item, own) in items {
            if let Some(own) = own.take() {
                all.items += own.items;
                for atom in &own.atoms {
                    all.insert(*atom, &self.atoms);
                }
            }
            if item.key().is_some() {
                all.insert(item.key, &self.atoms);
            }
            if let Part::Atom(_) = item.part() {
                all.insert(item.part, &self.atoms);
            }
        }
        all
    }

    /// Whether the composites nested beside each other in the sequence at `at`
    /// stand in their order, each once, at every level: `None` where they do
    /// not, or the atoms it holds when it is one to `order`. It keeps those of
    /// one item beside those of the items before it, and not of every item.
    fn in_order(&mut self, at: usize, order: bool) -> Option<Option<Rc<Own>>> {
        let Sequence { kind, count, .. } = self.sequences[at];
        let sorted = matches!(kind, MAP | SET);
        let beside = |a: &Item, b: &Item| {
            let nested = |item: &Item| matches!(item.part(), Part::Nested(_));
            sorted && a.key == b.key && nested(a) && nested(b)
        };
        let mut all = Own::default();
        let mut last: Option<Held> = None;
        let mut next = (count > 0).then(|| self.item(at, 0));
        for index in 1..=count as usize {
            step();
            let Some(item) = next else { break };
            next = (index < count as usize).then(|| self.item(at, index));
            let after = last.as_ref().is_some_and(|(last, _)| beside(last, &item));
            let own = match item.part() {
                Part::Atom(_) => None,
                Part::Nested(nested) => {
                    let before = next.as_ref().is_some_and(|next| beside(&item, next));
                    self.in_order(nested, order || after || before)?
                }
            };
            if let Some((last, own_last)) = &last
                && after
                && self.order((*last, own_last), (item, &own)).is_ge()
            {
                return None;
            }
            if let Some(last) = last.replace((item, own))
                && order
            {
                self.add(&mut all, last);
            }
        }
        Some(order.then(|| {
            last.into_iter().for_each(|last| self.add(&mut all, last));
            Rc::new(all)
        }))
    }

    /// Adds an item to the atoms of those before it: the fewer to the more.
    fn add(&self, all: &mut Own, (item, own): Held) {
        if let Some(own) = own {
            let mut own = Rc::unwrap_or_clone(own);
            if own.atoms.len() > all.atoms.len() {
                swap(&mut own, all);
            }
            all.items += own.items;
            for atom in &own.atoms {
                all.insert(*atom, &self.atoms);
            }
        }
        all.items += 1;
        if item.key().is_some() {
            all.insert(item.key, &self.atoms);
        }
        if let Part::Atom(_) = item.part() {
            all.insert(item.part, &self.atoms);
        }
    }

    /// The item at `index` of the sequence at `at`.
    fn item(&self, at: usize, index: usize) -> Item {
        let Sequence { kind, start, .. } = self.sequences[at];
        let at = start as usize + index * words(kind);
        match kind {
            MAP => Item {
                key: self.items[at],
                part: self.items[at + 1],
            },
            _ => Item {
                key: Item::NO_KEY,
                part: self.items[at],
            },
        }
    }

    /// The order of two values under one key, or of two members of a set: a
    /// scalar's slot bytes, and a nested composite by its canonical bytes on
    /// its own, so the order does not depend on the table of the composite
    /// that holds them.
    fn order(
        &mut self,
        (a, own_a): (Item, &Option<Rc<Own>>),
        (b, own_b): (Item, &Option<Rc<Own>>),
    ) -> Ordering {
        const COMPOSITE: u8 = ValueDataType::Composite.byte();
        step();
        match (a.part(), b.part()) {
            (Part::Atom(a), Part::Atom(b)) => a.cmp(&b),
            (Part::Atom(a), _) => self.atoms[a][0].cmp(&COMPOSITE),
            (_, Part::Atom(b)) => COMPOSITE.cmp(&self.atoms[b][0]),
            // One that is written already is held once.
            (Part::Nested(a), Part::Nested(b)) if a == b => Ordering::Equal,
            (Part::Nested(a), Part::Nested(b)) => {
                let (Some(own_a), Some(own_b)) = (own_a, own_b) else {
                    unreachable!("composites beside each other have their atoms gathered");
                };
                self.order_tables(own_a, own_b).then_with(|| {
                    let table = self.table(own_a, own_b);
                    self.order_bodies(a, b, table)
                })
            }
        }
    }

    /// The order of the bytes of two tables: a head, how many atoms, their
    /// size, the offsets and the atoms.
    fn order_tables(&self, a: &Own, b: &Own) -> Ordering {
        let length = |atom: &u32| self.atoms[*atom as usize].len();
        let sized = |own: &Own| {
            let count = own.atoms.len();
            let last = own.atoms.last().map_or(0, length);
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
        let differ = |(a, b): &(&u32, &u32)| {
            step();
            a != b
        };
        let Some((from_a, from_b)) = a.atoms.iter().zip(&b.atoms).find(differ) else {
            return Ordering::Equal;
        };
        // Offsets are as wide on both sides, and written from the high byte.
        // The last atom ends where no offset says.
        let by_offsets = || {
            let (mut start_a, mut start_b) = (0, 0);
            let (rest_a, rest_b) = (a.atoms.range(from_a..), b.atoms.range(from_b..));
            let (last_a, last_b) = (a.atoms.last(), b.atoms.last());
            for (a, b) in rest_a.zip(rest_b) {
                step();
                if Some(a) == last_a || Some(b) == last_b {
                    break;
                }
                start_a += length(a);
                start_b += length(b);
                if start_a != start_b {
                    return start_a.cmp(&start_b);
                }
            }
            Ordering::Equal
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
    fn table(&mut self, a: &Own, b: &Own) -> u32 {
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
            for (rank, atom) in (0..).zip(&a.atoms) {
                step();
                self.ranks[*atom as usize] = rank;
            }
            self.ranked = table;
        }
        table
    }

    /// The place of `atom` in the table `table`, or for [`ONE_BYTE`] a number
    /// that orders as it does.
    fn rank(&self, atom: usize, table: u32) -> usize {
        match table {
            ONE_BYTE => atom,
            _ => self.ranks[atom] as usize,
        }
    }

    /// The order of the bytes of two sequences under one table.
    fn order_bodies(&mut self, a: usize, b: usize, table: u32) -> Ordering {
        if a == b {
            return Ordering::Equal;
        }
        let these = self.measure(a, table, SCAN_LIMIT);
        let those = self.measure(b, table, SCAN_LIMIT);
        let heads = head(these.kind, these.width.into())
            .cmp(&head(those.kind, those.width.into()))
            .then_with(|| order_varints(these.count as usize, those.count as usize))
            .then_with(|| order_varints(these.size as usize, those.size as usize));
        if heads.is_ne() {
            return heads;
        }
        let count = these.count as usize;
        if these.width > 0 {
            let (mut start_a, mut start_b) = (0, 0);
            for at in 0..count - 1 {
                step();
                start_a += self.item_len(self.item(a, at), table);
                start_b += self.item_len(self.item(b, at), table);
                if start_a != start_b {
                    return start_a.cmp(&start_b);
                }
            }
        }
        for at in 0..count {
            step();
            let (a, b) = (self.item(a, at), self.item(b, at));
            let places = |a: usize, b: usize| match table {
                ONE_BYTE => a.cmp(&b),
                _ => order_varints(self.rank(a, table), self.rank(b, table)),
            };
            if let (Some(a), Some(b)) = (a.key(), b.key())
                && a != b
            {
                return places(a, b);
            }
            let order = match (a.part(), b.part()) {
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

    /// The sequence at `at` as it is written under `table`, all that is nested
    /// in it measured too.
    fn measure(&mut self, at: usize, table: u32, limit: usize) -> Sequence {
        let sequence = self.sequences[at];
        if sequence.table == table {
            return sequence;
        }
        let count = sequence.count as usize;
        let (mut total, mut last) = (0u64, 0);
        for index in 0..count {
            step();
            let item = self.item(at, index);
            if let Part::Nested(nested) = item.part() {
                self.measure(nested, table, limit);
            }
            last = total;
            total += self.item_len(item, table);
        }
        // What is past the most a `u32` holds is as wide as that is.
        let last = usize::try_from(last).unwrap_or(usize::MAX);
        let width = width(count, last, limit);
        let size = total + offsets(count, width) as u64;
        self.sequences[at] = Sequence {
            table,
            size: u32::try_from(size).unwrap_or(u32::MAX),
            width: width as u8,
            ..sequence
        };
        self.sequences[at]
    }

    /// How many bytes `item` is written in under `table`, what is nested in it
    /// measured already.
    fn item_len(&self, item: Item, table: u32) -> u64 {
        let place = |atom: usize| match table {
            ONE_BYTE => 1,
            _ => varint_len(self.ranks[atom] as usize),
        };
        let value = match item.part() {
            Part::Atom(atom) => place(atom) as u64,
            Part::Nested(at) => {
                let Sequence { size, count, .. } = self.sequences[at];
                let sized = varint_len(count as usize) + varint_len(size as usize);
                1 + sized as u64 + u64::from(size)
            }
        };
        item.key().map_or(0, place) as u64 + 1 + value
    }

    /// Writes the table of all atoms and after it the sequence at `root`,
    /// which holds every one of them.
    fn write(&mut self, root: usize, limit: usize) -> Result<Vec<u8>, CompositeError> {
        // A measure is kept for the limit canonical bytes have.
        let table = match self.atoms.len() <= ONE_BYTE_ATOMS && limit == SCAN_LIMIT {
            true => ONE_BYTE,
            false => {
                self.tables += 1;
                self.tables
            }
        };
        for (rank, at) in (0..).zip(&mut self.ranks) {
            *at = rank;
        }
        self.ranked = table;
        let size = self.measure(root, table, limit).size as usize;
        let (width, atoms) = measured(&self.atoms, limit);
        // The heads, a count and a size of each stand before what is measured.
        let around = 2 * (1 + 2 * MAX_VARINT);
        let most = [size, offsets(self.atoms.len(), width), atoms, around]
            .iter()
            .try_fold(0usize, |all, part| all.checked_add(*part));
        // A size of `u32::MAX` is one of that many bytes or more.
        let Some(most) = most.filter(|_| size < u32::MAX as usize) else {
            return Err(CompositeError::TooLarge);
        };
        let mut out = Vec::with_capacity(most);
        write_seq(TABLE, &self.atoms, limit, &mut out);
        self.write_body(root, table, &mut out);
        // Every count, size and offset is at most the length, so a length that
        // fits in a `u32` is one every reader reads back.
        match u32::try_from(out.len()) {
            Ok(_) => Ok(out),
            Err(_) => Err(CompositeError::TooLarge),
        }
    }

    fn write_body(&self, at: usize, table: u32, out: &mut Vec<u8>) {
        let Sequence {
            kind,
            count,
            size,
            width,
            ..
        } = self.sequences[at];
        let (count, width) = (count as usize, usize::from(width));
        out.push(head(kind, width));
        varint(count, out);
        varint(size as usize, out);
        if width > 0 {
            let mut start = 0;
            for index in 0..count - 1 {
                start += self.item_len(self.item(at, index), table);
                write_offset(start as usize, width, out);
            }
        }
        for index in 0..count {
            step();
            let item = self.item(at, index);
            if let Some(key) = item.key() {
                varint(key, out);
            }
            match item.part() {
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

/// How wide each offset of the sequence of `items` is, and how many bytes the
/// items are.
fn measured<T: AsRef<[u8]>>(items: &[T], limit: usize) -> (usize, usize) {
    let total: usize = items.iter().map(|item| item.as_ref().len()).sum();
    let last = items.last().map_or(0, |last| last.as_ref().len());
    (width(items.len(), total - last, limit), total)
}

/// `head · count · size · offsets · items`: offsets, each of the narrowest
/// width that holds the last, when there are more than `limit` items.
pub(super) fn write_seq<T: AsRef<[u8]>>(kind: u8, items: &[T], limit: usize, out: &mut Vec<u8>) {
    let count = items.len();
    let (width, total) = measured(items, limit);
    let offsets = offsets(count, width);
    out.reserve(1 + 2 * MAX_VARINT + offsets + total);
    out.push(head(kind, width));
    varint(count, out);
    varint(offsets + total, out);
    if width > 0 {
        let mut start = 0;
        for item in &items[..count - 1] {
            start += item.as_ref().len();
            write_offset(start, width, out);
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
pub(super) fn step() {
    #[cfg(any(test, feature = "helpers"))]
    STEPS.with(|count| count.set(count.get() + 1));
}
