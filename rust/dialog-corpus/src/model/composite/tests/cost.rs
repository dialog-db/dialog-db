//! What writing a composite costs, and that the bytes are the ones the layout
//! defines.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use super::super::encode::{
    self, Atom, Node, TOKEN_REF, canonical, scalar, scalar_bytes, steps, write_seq,
};
use super::super::layout::{LIST, MAP, SET, TABLE, TUPLE, varint};
use super::*;

/// The layout by its definition: each part written on its own and copied into
/// what holds it, and two composites beside each other written each time they
/// are compared. Its cost doubles with each level that has two.
mod definition {
    use super::*;

    pub(super) fn encode(node: &Node, limit: usize) -> Vec<u8> {
        let mut keys = BTreeSet::new();
        tokens(node, &mut keys);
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

    fn tokens<'a>(node: &'a Node, into: &mut BTreeSet<&'a [u8]>) {
        match node {
            Node::Map(entries) => {
                for (key, value) in entries {
                    into.insert(key.bytes());
                    tokens(value, into);
                }
            }
            Node::Tuple(items) | Node::List(items) | Node::Set(items) => {
                items.iter().for_each(|item| tokens(item, into))
            }
            Node::Slot(atom) => {
                into.insert(atom.bytes());
            }
            Node::Held(_) | Node::Joined(..) => unreachable!("taken apart"),
        }
    }

    /// A map's, a tuple's, a list's or a set's sequence, naming keys by their place in
    /// `index`. A set's members are sorted as a key's values are, each
    /// once.
    fn body(node: &Node, index: &BTreeMap<&[u8], usize>, limit: usize, out: &mut Vec<u8>) {
        match node {
            Node::Slot(_) | Node::Held(_) | Node::Joined(..) => {
                unreachable!("a map, a tuple, a list or a set, taken apart")
            }
            Node::Tuple(items) | Node::List(items) => {
                let kind = match node {
                    Node::List(_) => LIST,
                    _ => TUPLE,
                };
                let items: Vec<Vec<u8>> =
                    items.iter().map(|item| slot(item, index, limit)).collect();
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
                    .map(|(key, value)| (index[key.bytes()], slot(value, index, limit), value))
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
            (Node::Slot(a), Node::Slot(b)) => a.bytes().cmp(b.bytes()),
            (Node::Slot(a), _) => [a.bytes()[0]].cmp(&[ValueDataType::Composite.byte()]),
            (_, Node::Slot(b)) => [ValueDataType::Composite.byte()].cmp(&[b.bytes()[0]]),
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
            Node::Slot(atom) => {
                let mut out = vec![TOKEN_REF];
                varint(index[atom.bytes()], &mut out);
                out
            }
            nested => {
                let mut out = vec![ValueDataType::Composite.byte()];
                body(nested, index, limit, &mut out);
                out
            }
        }
    }
}

fn named(value: &Value) -> Atom {
    scalar(value).expect("a scalar").into()
}

fn atom(value: Value) -> Node {
    Node::Slot(named(&value))
}

fn number(n: usize) -> Node {
    atom(natural(n as u128))
}

/// `nodes` in another order.
fn shuffled(random: &mut Seeded, mut nodes: Vec<Node>) -> Vec<Node> {
    for at in (1..nodes.len()).rev() {
        nodes.swap(at, random.below(at + 1));
    }
    nodes
}

/// A composite over the atoms `from` to `from + atoms`, nested to `depth`,
/// its members often alike: a member is often another one with little
/// changed, so many share a table and differ late.
fn alike(random: &mut Seeded, from: usize, atoms: usize, depth: usize) -> Node {
    let mut nodes = Vec::new();
    for _ in 0..random.below(5) {
        nodes.push(number(from + random.below(atoms)));
    }
    if random.below(3) == 0 {
        // All of them, so that two hold the same ones.
        nodes.extend((from..from + atoms).map(number));
    }
    if depth > 0 {
        for _ in 0..random.below(4) {
            let one = alike(random, from, atoms, depth - 1);
            if random.below(2) == 0 {
                nodes.push(changed(random, &one, from, atoms));
            }
            nodes.push(one);
        }
    }
    let nodes = shuffled(random, nodes);
    sequence(random, nodes, from)
}

fn sequence(random: &mut Seeded, nodes: Vec<Node>, from: usize) -> Node {
    match random.below(5) {
        0 => Node::Tuple(nodes),
        1 => Node::List(nodes),
        2 | 3 => Node::Set(nodes),
        _ => {
            let keyed = nodes.into_iter().map(|node| {
                let key = natural((from + random.below(2)) as u128);
                (named(&key), node)
            });
            Node::Map(keyed.collect())
        }
    }
}

fn changed(random: &mut Seeded, node: &Node, from: usize, atoms: usize) -> Node {
    let mut change = |nodes: &[Node]| {
        let mut nodes = nodes.to_vec();
        match (random.below(4), nodes.len()) {
            (_, 0) => nodes.push(number(from + random.below(atoms))),
            (0, held) => nodes[random.below(held)] = number(from + random.below(atoms)),
            (1, held) => nodes.push(nodes[random.below(held)].clone()),
            (2, _) => nodes = shuffled(random, nodes),
            (_, held) => {
                let at = random.below(held);
                if nodes[at].is(ValueDataType::Composite) {
                    nodes[at] = changed(random, &nodes[at], from, atoms);
                }
            }
        }
        nodes
    };
    match node {
        Node::Slot(_) | Node::Held(_) | Node::Joined(..) => node.clone(),
        Node::Tuple(nodes) => Node::Tuple(change(nodes)),
        Node::List(nodes) => Node::List(change(nodes)),
        Node::Set(nodes) => Node::Set(change(nodes)),
        Node::Map(entries) => {
            let nodes: Vec<Node> = entries.iter().map(|(_, value)| value.clone()).collect();
            let keys = entries.iter().map(|(key, _)| key.clone());
            Node::Map(keys.zip(change(&nodes)).collect())
        }
    }
}

/// `composite` taken apart, down to its scalars.
fn apart(composite: &Composite) -> Node {
    let node = |value: Value| match value {
        Value::Composite(composite) => apart(&composite),
        value => atom(value),
    };
    match composite.kind() {
        CompositeKind::Map => {
            let entries = composite.entries();
            Node::Map(entries.map(|(k, v)| (named(&k), node(v))).collect())
        }
        CompositeKind::Tuple => Node::Tuple(composite.items().map(node).collect()),
        CompositeKind::List => Node::List(composite.items().map(node).collect()),
        CompositeKind::Set => Node::Set(composite.items().map(node).collect()),
    }
}

/// `node` with some of what is nested in it written already: on its own, or
/// in a buffer that holds other scalars too, and more than one of them there.
fn partly_written(random: &mut Seeded, node: &Node, within: &mut Vec<Composite>) -> Node {
    let mut part = |node: &Node| {
        if !node.is(ValueDataType::Composite) || random.below(3) == 0 {
            return partly_written(random, node, within);
        }
        let made = Composite::of(&partly_written(random, node, within)).unwrap();
        let held = match random.below(3) {
            0 => made,
            1 => viewed(&made),
            _ => {
                // The same part of a buffer again, or beside others in one.
                let all = within.iter().chain([&made]).cloned();
                let all = Composite::tuple(all.map(Value::Composite)).unwrap();
                let views = all.items().filter_map(|item| match item {
                    Value::Composite(view) => Some(view),
                    _ => None,
                });
                *within = views.collect();
                within.last().unwrap().clone()
            }
        };
        if within.len() > 3 {
            within.remove(0);
        }
        assert!(held == made_again(node));
        Node::Held(held)
    };
    match node {
        Node::Slot(_) | Node::Held(_) | Node::Joined(..) => node.clone(),
        Node::Tuple(nodes) => Node::Tuple(nodes.iter().map(part).collect()),
        Node::List(nodes) => Node::List(nodes.iter().map(part).collect()),
        Node::Set(nodes) => Node::Set(nodes.iter().map(part).collect()),
        Node::Map(entries) => {
            let entries = entries.iter();
            Node::Map(entries.map(|(k, v)| (k.clone(), part(v))).collect())
        }
    }
}

fn made_again(node: &Node) -> Composite {
    Composite::from_bytes(&definition::encode(node, SCAN_LIMIT)).unwrap()
}

/// What is nested gives the same bytes whether it is taken apart or written
/// already, on its own or as a part of another one, once or many times.
#[dialog_common::test]
fn it_writes_the_same_of_parts_written_already() {
    for (atoms, depth, seeds) in [(3, 4, 1_500), (20, 3, 800), (129, 2, 150), (300, 2, 80)] {
        for seed in 1..=seeds {
            let mut random = Seeded(seed * 11 + atoms as u64);
            let from = random.below(3) * 100;
            let node = alike(&mut random, from, atoms, depth);
            let written = partly_written(&mut random, &node, &mut Vec::new());
            for limit in [SCAN_LIMIT, 1] {
                assert_eq!(
                    encode::encode(&written, limit).unwrap(),
                    definition::encode(&node, limit),
                    "atoms {atoms} seed {seed} limit {limit}: {node:?}"
                );
            }
        }
    }
}

/// The parts of a composite put after others give the bytes that all of them
/// give together, where some of the two are the same and one is nested in the
/// other.
#[dialog_common::test]
fn it_writes_the_same_of_parts_taken_from_another() {
    for seed in 1..=1_500 {
        let mut random = Seeded(seed);
        let (_, one) = generate(&mut random, 3, false);
        let one = match random.below(2) {
            0 => viewed(&one),
            _ => one,
        };
        let whole = Value::Composite(one.clone());
        if one.is_map() {
            let some = one.entries().filter(|_| random.below(2) == 0);
            let mut more: Vec<_> = some.collect();
            // Under a key it has, itself and what else it holds.
            for (key, value) in one.entries().collect::<Vec<_>>() {
                more.push((natural(1), value));
                more.push((key, whole.clone()));
            }
            let all = one.entries().chain(more.clone());
            assert_eq!(one.with(more).unwrap(), Composite::map(all).unwrap());
        } else if !one.is_set() {
            let mut first: Vec<_> = one.items().take(2).collect();
            first.push(whole);
            let all = first.clone().into_iter().chain(one.items());
            let all = match one.is_tuple() {
                true => Composite::tuple(all),
                false => Composite::list(all),
            };
            assert_eq!(one.preceded_by(first), all);
        }
    }
}

/// The bytes, and with them the order and the identity of what is nested, are
/// the ones the definition gives, on values whose parts are often alike.
#[dialog_common::test]
fn it_writes_what_the_definition_writes() {
    for (atoms, depth, seeds) in [
        // A table whose places are one byte each, and ones past that.
        (3, 4, 4_000),
        (20, 3, 2_000),
        (127, 2, 300),
        (129, 2, 300),
        (300, 2, 150),
    ] {
        for seed in 1..=seeds {
            let mut random = Seeded(seed * 7 + atoms as u64);
            let from = random.below(3) * 100;
            let node = alike(&mut random, from, atoms, depth);
            for limit in [SCAN_LIMIT, 1] {
                assert_eq!(
                    encode::encode(&node, limit).unwrap(),
                    definition::encode(&node, limit),
                    "atoms {atoms} seed {seed} limit {limit}: {node:?}"
                );
            }
        }
    }
    for seed in 1..=1_000 {
        let (_, composite) = generate(&mut Seeded(seed), 3, false);
        let written = definition::encode(&apart(&composite), SCAN_LIMIT);
        assert_eq!(composite.to_bytes().as_ref(), written, "seed {seed}");
    }
}

/// Two of two hundred numbers in another order, or with one more: the tables
/// agree and what is written after them does not.
#[dialog_common::test]
fn it_orders_composites_of_one_table_past_one_byte_places() {
    let mut random = Seeded(0x0dd);
    for round in 0..200 {
        let count = 120 + random.below(150);
        let numbers = || (0..count).map(number).collect::<Vec<_>>();
        let some = random.below(4);
        let mut members = Vec::new();
        for _ in 0..2 + random.below(4) {
            let mut nodes = shuffled(&mut random, numbers());
            for _ in 0..some {
                nodes.push(number(random.below(count)));
            }
            let held = random.below(count);
            let inner = nodes.split_off(held);
            nodes.push(Node::Tuple(inner));
            members.push(Node::Tuple(nodes));
        }
        // Around them a set with a number before every other one, so places
        // move from one byte to two between the levels.
        let within = Node::Set(vec![
            Node::Set(members),
            Node::Tuple(numbers()),
            Node::Tuple(vec![atom(Value::Boolean(true))]),
        ]);
        let node = Node::Set(vec![within, Node::Tuple(vec![atom(text("z"))])]);
        assert_eq!(
            encode::encode(&node, SCAN_LIMIT).unwrap(),
            definition::encode(&node, SCAN_LIMIT),
            "round {round}"
        );
    }
}

/// The atom level `at` adds, ordered before every number.
fn early(at: usize) -> Node {
    atom(Value::Bytes(vec![at as u8]))
}

/// The atoms the levels before `at` added.
fn news(at: usize) -> impl Iterator<Item = Node> {
    let flags = (0..at.min(2)).map(|at| atom(Value::Boolean(at % 2 == 0)));
    flags.chain((2..at).map(early))
}

/// `count` tuples of two of the texts, `length` bytes each, that differ in
/// their last bytes alone.
fn over_long(length: usize, count: usize) -> Node {
    let long = |at: usize| atom(text(&format!("{}{at:03}", "x".repeat(length))));
    let texts: Vec<Node> = (0..60).map(long).collect();
    let pairs = (0..count).map(|at| {
        let at = at * 7;
        Node::Tuple(vec![
            texts[at % 60].clone(),
            texts[(at / 60 + at) % 60].clone(),
        ])
    });
    Node::Set(pairs.collect())
}

/// The ways to nest that cost the most, each `levels` deep.
fn nested(levels: usize) -> Vec<(&'static str, Node)> {
    let zzz = || Node::Tuple(vec![atom(text("zzz"))]);
    let wide = |count: usize| Node::Tuple((0..count).map(number).collect());
    let around = |inner: Node, level: &dyn Fn(usize, Node) -> Node| {
        (0..levels).fold(inner, |node, at| level(at, node))
    };
    let key = |name: &str| named(&text(name));
    let ones = |count: usize| Node::Tuple(vec![number(1); count]);
    vec![
        (
            "a set of two",
            around(ones(1), &|_, node| Node::Set(vec![node, zzz()])),
        ),
        (
            "a key said twice",
            around(ones(1), &|_, node| {
                Node::Map(vec![(key("a"), node), (key("a"), zzz())])
            }),
        ),
        (
            "much under every level",
            around(wide(4_000), &|_, node| Node::Set(vec![node, zzz()])),
        ),
        (
            "the same atoms at every level",
            around(ones(4_000), &|_, node| Node::Set(vec![node, ones(2)])),
        ),
        (
            "more atoms at every level",
            around(ones(4_000), &|at, node| {
                Node::Set(vec![node, Node::Tuple(vec![number(at)])])
            }),
        ),
        (
            "the same atoms at every level, past one byte places",
            around(wide(200), &|at, node| {
                let twice = (0..200).chain([at]).map(number);
                Node::Set(vec![node, Node::Tuple(twice.collect())])
            }),
        ),
        (
            "a new atom at every level, past one byte places",
            (0..levels).fold(
                Node::Tuple((0..4_000).map(|at| number(at % 200)).collect()),
                |node, at| {
                    // The same atoms beside it, and then one before them all.
                    let same = (0..200).map(number).chain(news(at));
                    let new = atom(Value::Boolean(at % 2 == 0));
                    let new = match at {
                        0 | 1 => new,
                        _ => early(at),
                    };
                    Node::Set(vec![
                        node,
                        Node::Tuple(same.collect()),
                        Node::Tuple(vec![new]),
                    ])
                },
            ),
        ),
        (
            "many over long texts, at the core",
            // The core is a level more than the others are.
            (1..levels).fold(over_long(64, 1_000), |node, _| {
                Node::Tuple(vec![node, zzz()])
            }),
        ),
        (
            "tuples",
            around(wide(4_000), &|_, node| Node::Tuple(vec![node, zzz()])),
        ),
    ]
}

/// Two that hold as many scalars of the same length are ordered by the first
/// that differ, which can be the last byte of long ones.
#[dialog_common::test]
fn it_orders_composites_over_long_scalars() {
    for length in [1, 20, 300, 4_000] {
        for count in [9, 200] {
            let node = over_long(length, count);
            assert_eq!(
                encode::encode(&node, SCAN_LIMIT).unwrap(),
                definition::encode(&node, SCAN_LIMIT),
                "{count} over texts of {length}"
            );
        }
    }
    // As many scalars and bytes in all, of lengths that are not the same, with
    // and without offsets.
    for more in [0, 10] {
        let held = |lengths: [usize; 2], letter: &str| {
            let texts = lengths.map(|length| atom(text(&letter.repeat(length))));
            Node::Tuple(texts.into_iter().chain((0..more).map(number)).collect())
        };
        let members = [
            held([1, 400], "a"),
            held([2, 399], "a"),
            held([200, 201], "a"),
            held([1, 400], "b"),
        ];
        let node = Node::Set(members.to_vec());
        assert_eq!(
            encode::encode(&node, SCAN_LIMIT).unwrap(),
            definition::encode(&node, SCAN_LIMIT),
            "{more} more"
        );
    }
}

/// Counts the steps `run` takes.
fn counted_steps<T>(run: impl FnOnce() -> T) -> (usize, T) {
    let before = steps();
    let done = run();
    (steps() - before, done)
}

/// Making, reading and comparing a composite costs what its bytes do, however
/// deep it nests: steps are counted, not time. The one way known to cost more
/// is a new atom at every level, past one byte places: the whole is measured
/// again at each, which is once a level and not twice as often.
#[dialog_common::test]
fn it_costs_what_its_bytes_do_at_any_depth() {
    // The core is one level more, and so is the tuple around it below.
    for levels in [1, 8, 32, 100, MAX_DEPTH - 2] {
        for (name, node) in nested(levels) {
            let (made, bytes) = counted_steps(|| canonical(&node).expect("a composite"));
            let most = 4 * bytes.len() * (bytes.len().ilog2() as usize);
            assert!(
                made < most,
                "{name}, {levels} levels: made in {made} of {most}"
            );

            let (read, composite) = counted_steps(|| Composite::from_bytes(&bytes));
            let composite = composite.expect("its own bytes read back");
            assert!(
                read < most,
                "{name}, {levels} levels: read in {read} of {most}"
            );

            let around = Composite::tuple([Value::Composite(composite.clone())]).unwrap();
            let Some(Value::Composite(view)) = around.item(0) else {
                panic!("a nested composite");
            };
            let (compared, order) = counted_steps(|| view.cmp(&composite));
            assert_eq!(order, Ordering::Equal);
            assert!(
                compared < most,
                "{name}, {levels} levels: compared in {compared}"
            );

            // Bytes of another layout are refused at the same cost.
            let odd = encode::encode(&node, 1).unwrap();
            let (refused, answer) = counted_steps(|| Composite::from_bytes(&odd));
            assert_eq!(answer, Err(CompositeError::NotCanonical), "{name}");
            assert!(
                refused < most,
                "{name}, {levels} levels: refused in {refused}"
            );
        }
    }
}

/// Bytes whose sequences are without offsets are refused in as many steps as
/// they have parts: no scalar of the table is stepped to where it is named.
#[dialog_common::test]
fn it_refuses_a_long_table_without_offsets_in_steps_of_its_length() {
    const COUNT: usize = 2_000;
    let list = Composite::list((0..COUNT).map(|at| natural(at as u128))).unwrap();
    let odd = list.layout(usize::MAX);
    let (refused, answer) = counted_steps(|| Composite::from_bytes(&odd));
    assert_eq!(answer.err(), Some(CompositeError::NotCanonical));
    assert!(refused >= COUNT, "{refused}");
    assert!(refused < 10 * COUNT, "{refused}");
}

/// A value read from JSON is written once, and not again at each level.
#[dialog_common::test]
fn it_reads_json_for_what_its_bytes_cost() {
    // `serde_json` reads at most 128 levels, and a value here is three.
    for levels in [1, 8, 30] {
        for (name, node) in nested(levels) {
            let bytes = canonical(&node).expect("a composite");
            let value = Value::Composite(Composite::from_bytes(&bytes).expect("a composite"));
            let json = serde_json::to_string(&value).expect("json");
            let (read, back) = counted_steps(|| serde_json::from_str::<Value>(&json));
            assert_eq!(back.expect("a value"), value, "{name}");
            let most = 4 * bytes.len() * (bytes.len().ilog2() as usize);
            assert!(
                read < most,
                "{name}, {levels} levels: read in {read} of {most}"
            );
        }
    }
}

/// Counts the bytes of scalars `run` looks at.
fn counted_bytes<T>(run: impl FnOnce() -> T) -> (usize, T) {
    let before = scalar_bytes();
    let done = run();
    (scalar_bytes() - before, done)
}

/// A scalar named many times is looked at as often as one named once: to
/// refuse the bytes a peer sent, to read canonical ones that take the full
/// check, and to put a composite into another one.
#[dialog_common::test]
fn it_looks_at_a_scalar_once_however_often_it_is_named() {
    const LENGTH: usize = 20_000;
    let long = |at: usize| Value::String(format!("{}{at}", "x".repeat(LENGTH)));
    let looked = |times: usize| {
        // A tuple that repeats them, composites beside each other that hold
        // them, and a map that has them as keys and in its values.
        let items = || (0..times).map(|at| long(at % 3));
        let tuple = Composite::tuple(items()).unwrap();
        let pair = |at: usize| {
            let pair = [long(at % 3), natural(at as u128)];
            Value::Composite(Composite::tuple(pair).unwrap())
        };
        let set = Composite::set((0..times).map(pair)).unwrap();
        let keyed = (0..times).map(|at| (long(at % 3), pair(at)));
        let map = Composite::map(keyed).unwrap();
        [tuple, set, map].map(|composite| {
            let bytes = composite.to_bytes().into_owned();
            let odd = composite.layout(1);
            let (refused, answer) = counted_bytes(|| Composite::from_bytes(&odd));
            assert_eq!(answer.err(), Some(CompositeError::NotCanonical));
            let (read, answer) = counted_bytes(|| Composite::from_bytes(&bytes));
            assert!(answer.is_ok_and(|read| read == composite));
            let value = Value::Composite(composite);
            let (nested, _) = counted_bytes(|| Composite::tuple([value]).unwrap());
            [refused, read, nested]
        })
    };
    let (few, many) = (looked(30), looked(3_000));
    for (few, many) in few.iter().flatten().zip(many.iter().flatten()) {
        assert!(*few >= 3 * LENGTH, "{few}");
        // The numbers beside them are more, of at most 20 bytes each.
        let numbers = 3_000 * 20 * 24;
        assert!(*many < few + numbers, "{many} of {few}");
    }
}

/// A composite's reference as it is defined: of each part decoded.
fn defined(value: &Value) -> Reference {
    let Value::Composite(composite) = value else {
        return value.reference();
    };
    let items = || composite.items().map(|item| defined(&item));
    match composite.kind() {
        CompositeKind::Tuple => Type::LIST.list(items()),
        CompositeKind::List => LIST_TYPE.list(items()),
        CompositeKind::Set => SET_TYPE.set(items()),
        CompositeKind::Map => {
            let mut grouped: Vec<(Value, Vec<Reference>)> = Vec::new();
            for (key, value) in composite.entries() {
                match grouped.last_mut() {
                    Some((last, values)) if *last == key => values.push(defined(&value)),
                    _ => grouped.push((key, vec![defined(&value)])),
                }
            }
            COMPOSITE.map(grouped.into_iter().map(|(key, values)| {
                let value = match values.as_slice() {
                    [one] => *one,
                    _ => Type::SET.set(values),
                };
                (key.reference(), value)
            }))
        }
    }
}

/// `composite` as a view of a buffer that holds other scalars too.
fn viewed(composite: &Composite) -> Composite {
    let others = [
        text(""),
        text(&"y".repeat(100)),
        Value::Composite(composite.clone()),
    ];
    match Composite::tuple(others).unwrap().item(2) {
        Some(Value::Composite(view)) => view,
        other => panic!("{other:?}"),
    }
}

/// The walks that go by a scalar's place answer as those that decode each
/// part: the reference, equality and the hash of views over other tables, and
/// what is left without some parts.
#[dialog_common::test]
fn it_walks_a_composite_as_its_decoded_parts() {
    let mut composites: Vec<Composite> = (1..=300)
        .map(|seed| generate(&mut Seeded(seed), 3, false).1)
        .collect();
    let long = |at: usize| text(&format!("{}{at}", "x".repeat(60 + at)));
    for count in [0, 1, 5, 9, 20] {
        let items = || (0..count).flat_map(|at| [long(at), long(at), natural(at as u128)]);
        composites.push(Composite::tuple(items()).unwrap());
        composites.push(Composite::list(items()).unwrap());
        composites.push(Composite::set(items()).unwrap());
        let entries = (0..count).flat_map(|at| [(long(at), long(at + 1)), (long(at), long(at))]);
        composites.push(Composite::map(entries).unwrap());
    }
    for (at, composite) in composites.iter().enumerate() {
        let view = viewed(composite);
        let value = Value::Composite(composite.clone());
        assert_eq!(composite.reference(), defined(&value));
        assert_eq!(view.reference(), defined(&value));
        assert_eq!(hash(&view), hash(composite));
        assert!(view == *composite && view == viewed(composite));
        for other in composites.iter().skip(at).take(30) {
            let same = composite.to_bytes() == other.to_bytes();
            assert_eq!(view == viewed(other), same);
        }

        let kind = |kind| composite.kind() == kind;
        for count in 0..=composite.len() + 1 {
            let rest = match composite.kind() {
                _ if count > composite.len() => None,
                CompositeKind::Tuple => Composite::tuple(composite.items().skip(count)).ok(),
                CompositeKind::List => Composite::list(composite.items().skip(count)).ok(),
                _ => None,
            };
            assert_eq!(view.after(count), rest);
            if let Some(rest) = rest {
                let first = composite.items().take(count);
                assert_eq!(rest.preceded_by(first).as_ref(), Ok(composite));
            }
        }
        if !kind(CompositeKind::Map) {
            assert_eq!(view.without([]), None);
            assert_eq!(view.with([]), Err(CompositeError::Malformed));
            assert_eq!(view.key_types().count(), 0);
            continue;
        }
        assert_eq!(view.preceded_by([]), Err(CompositeError::Malformed));
        let types: Vec<_> = composite.entries().map(|(key, _)| key.stratum()).collect();
        assert_eq!(view.key_types().collect::<Vec<_>>(), types);
        for (key, _) in composite.entries() {
            assert!(view.has(&key));
            let kept = composite.entries().filter(|(held, _)| *held != key);
            let taken = composite.entries().filter(|(held, _)| *held == key);
            let rest = view.without([&key]).unwrap();
            assert_eq!(rest, Composite::map(kept).unwrap());
            assert!(!rest.has(&key));
            assert_eq!(rest.with(taken).as_ref(), Ok(composite));
        }
    }
}

/// Each walk looks at a long scalar as often for a composite that names it
/// 3,000 times as for one that names it 30 times.
#[dialog_common::test]
fn it_walks_past_a_scalar_it_has_seen() {
    const LENGTH: usize = 20_000;
    let long = |at: usize| text(&format!("{}{}", "x".repeat(LENGTH), at % 3));
    let looked = |times: usize| {
        let number = |at: usize| natural(at as u128);
        let tuple = Composite::tuple((0..times).map(long)).unwrap();
        let list = Composite::list((0..times).map(long)).unwrap();
        let map = Composite::map(
            (0..times).flat_map(|at| [(long(at), number(at)), (number(at), long(at))]),
        )
        .unwrap();
        let mut costs = Vec::new();
        for composite in [&tuple, &list, &map] {
            let (view, other) = (viewed(composite), viewed(composite));
            costs.push(counted_bytes(|| view.reference()).0);
            costs.push(counted_bytes(|| hash(&view)).0);
            costs.push(counted_bytes(|| assert!(view == other)).0);
        }
        for composite in [&tuple, &list] {
            costs.push(counted_bytes(|| composite.after(1).unwrap()).0);
            costs.push(counted_bytes(|| composite.preceded_by([number(1)]).unwrap()).0);
        }
        costs.push(counted_bytes(|| map.without([&number(1)]).unwrap()).0);
        costs.push(counted_bytes(|| map.with([(text("a"), number(1))]).unwrap()).0);
        costs
    };
    let (few, many) = (looked(30), looked(3_000));
    for (few, many) in few.iter().zip(&many) {
        assert!(*few >= 3 * LENGTH, "{few}");
        // The numbers beside them are more, of at most 20 bytes each.
        let numbers = 3_000 * 20 * 24;
        assert!(*many < few + numbers, "{many} of {few}");
    }
}

/// Two long scalars that one hash with a known key takes for the same make no
/// two composites hash alike: a peer can look for such a pair ahead of time,
/// and tuples of the two were then as many as it liked under one hash.
#[dialog_common::test]
fn it_hashes_apart_composites_of_scalars_that_collide() {
    let pair = ["57c32f08dfb79863", "d1a1e24e3b767694"]
        .map(|end| text(&format!("{}{end}", "x".repeat(48))));
    let mut hashes = BTreeSet::new();
    for choice in 0..1024usize {
        let items = (0..10).map(|place| pair[choice >> place & 1].clone());
        hashes.insert(hash(&Composite::tuple(items).unwrap()));
    }
    assert_eq!(hashes.len(), 1024);
}
