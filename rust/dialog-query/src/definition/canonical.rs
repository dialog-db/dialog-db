//! The one value a rule is written as, whatever its author called its
//! variables and in whatever order they wrote its parts.
//!
//! First each part that can be said in several ways is said in one:
//!
//! - A number with a type is the one the type has: a float the nearest, so
//!   `(float 9007199254740993)` is `(float 9007199254740992)`.
//! - A composite with no variable in it is a constant: `[1 2]` is `'[1 2]`.
//! - A comparison has a constant after what is none, and else is `<` or `<=`.
//!   Of the other sides of an `=` the one with the lesser reference is first,
//!   with each variable in it `?`.
//! - A premise is said once, and a variable that is named once, in a premise,
//!   is `_`. A layer stays a variable where the premise must hold and picks
//!   one of the values (all but `dialog/claim-many`): it picks one in each layer, and
//!   with `_` one of all of them. A variable in a set keeps its name too: it
//!   is what tells its member from another, and two members that are `_` are
//!   one.
//! - `:deduced _` is left out.
//! - A number tied to a variable by `=` stands in the place of the variable,
//!   with the type the variable has in that place, and the `=` is left out:
//!   `{:is (integer ?0)}` beside `(?0 = 4)` is `{:is (integer 4)}`. So is an
//!   `=` of a number with itself. The variable stays where it stands anywhere
//!   that is no place of a number: as an entity, a layer, a key or a rest,
//!   under `option`, in a set, in what each part after `...` is, in a fold, in
//!   a type or a kind of node alone, with a type of no number, or under
//!   `dialog/claim-max` or `dialog/claim-min`, which pick first and compare after. It stays
//!   too where it is tied to two numbers, where its type is said in the
//!   `=`, and where no premise would be left that must hold.
//!
//! Another constant that `=` ties, and two variables it ties, are not put in
//! place yet (#1526).
//!
//! A set has no order, so what is left to decide is the names of the
//! variables. They are `?0`, `?1`, … by what each does in the rule. This is
//! part of the format: another implementation has to number them the same way.
//! `R(v)` is the reference of a value, and `h(p…)` the reference of the bytes
//! `p…` one after another, each of them a reference.
//!
//! 1. A member of `:when`, `:assert` or `:retract` is a premise. Its shape is
//!    `S = R((key member))`, where `key` is the text of the key it is under
//!    and each variable in it is `?`.
//! 2. A variable stands in a premise at a path, the tuple of the steps to it:
//!    the index of an item, or the key of an entry. Where the key is a
//!    variable, the step to the key is `?=` and to its value `?`. Its place is
//!    `P = h(S, R(path))`.
//! 3. Its first colour is `h(P…)` over its places, sorted.
//! 4. In a round each place gives `h(P, c(y)…)`, over the variables `y` of
//!    that premise in the order of `R(path)`, and the next colour is
//!    `h(c, …)` over these, sorted. No round is taken where each variable has a
//!    colour to itself. Else one is, and another after each that leaves more
//!    colours than there were. The colours of the last round are kept, also
//!    where it leaves no more.
//! 5. The variables with a colour to themselves come first, in the order of
//!    their colours. The others fall into pieces: two are in one where a
//!    premise holds both. Each piece is put in order by itself, from here on
//!    with only its own variables counted, and the pieces follow in the order
//!    of what they say.
//! 6. What an order of variables says is `h(…)`, sorted, over the premises
//!    that hold one of them: `h(S, …)` over the variables of the premise in the
//!    order of `R(path)`, one of the order as `R(n)`, its index in it, and any
//!    other as its colour.
//! 7. A piece that is all there is to order, with no colour to itself in it,
//!    is tried. Each variable of the least colour that several have is set
//!    apart in turn: its colour becomes `h(R("!"), c)`, it goes on from 4 with
//!    rounds over the piece alone, and then from 5. Of the orders this gives,
//!    the one that says the least is taken, said with the colours from before.
//! 8. The variables are numbered in the order this ends in.
//!
//! An `=` whose sides are the same but for their variables has no first side.
//! In a path into either, the index of the side is 0: the first step, or under
//! `unless` the second. A place in one has the variables of its own side before
//! those of the other, and in 6, where there is no place to start from, the
//! lesser of the two orders is taken. Once the variables have their numbers,
//! the side with the lesser reference is first.
//!
//! A set in a premise has no order, so its members are told apart as variables
//! are. Where a member of a set holds a variable, the premise (each side of an
//! `=` as above) and the member are variables too in all of this, and are left
//! out of the numbers in 8. The premise holds itself at the place `h(S, R("#"))`
//! and not what is in the member. The member is a premise of its own, of the
//! shape `S' = h(S, R(path), R(member))`, the path the one to the set and each
//! variable in the member `?`: it holds what the set stands in at `R(0)`, itself
//! at `R(1)`, and each variable at the path to it from the member. A member of a
//! set in it is one such again, with the member in the premise's place.
//!
//! Colours and references are ordered as bytes. Two orders that say the same
//! give one value, so of the variables that can be exchanged [`Graph`] tries
//! one.
//!
//! A rule is refused where numbering it takes too much: where [`Graph`] looks
//! at more than 262,144 variables ([`BOUND`]) to number the canonical value
//! itself. Each step counts a premise it looks at as all the variables it
//! holds, one held twice counted twice: the rounds of 4, the pieces of 5, what
//! is said in 6, and in 7 also the search for variables that can be exchanged.
//!
//! How much that search takes rests on the order it meets the variables in,
//! and so on their names. In the canonical value they have the names the
//! format gave them, so the count is one number for one rule: no name and no
//! order an author chose decides whether it is refused. It also makes the
//! order of the search, as [`Graph`] has it, part of the format from the day a
//! stored rule is numbered by it. Until then it can change freely, so a faster
//! search belongs before that day (#1630).
//!
//! An author's own names are numbered first, to know the canonical value. That
//! is stopped only by what the rounds look at, in 7 those of one variable for
//! all whose orders say the same. No name changes that number, and it is never
//! more than the count that decides, so a rule it stops is refused by any name.
//! It can take longer than the bound allows, on the machine of the author
//! alone: who is given a rule has its canonical value, and
//! [`Definition::read_canonical`] keeps to the bound.

use super::number::{Atom, BOUND, Graph, Numbered};
use super::settle::settled;
use super::word::{self, symbol, word};
use super::{CanonicalError, Definition, WriteError};
use crate::corpus::{Composite, CompositeKind, Draft, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;

pub(super) type Colour = [u8; 32];

pub(super) fn reference(value: &Value) -> Colour {
    *value.reference().as_bytes()
}

/// `h(parts…)`
pub(super) fn joined<'a>(parts: impl IntoIterator<Item = &'a Colour>) -> Colour {
    reference(&Value::Bytes(
        parts.into_iter().flatten().copied().collect::<Vec<u8>>(),
    ))
}

impl Definition {
    /// The one value of the rule this is. Another that differs from it in the
    /// names of its variables, in the order of its parts, or in a way to say
    /// one of them that the module names, has the same.
    pub fn canonical(&self) -> Result<Value, CanonicalError> {
        let value = settled(self)?.write()?;
        let (value, shared) = numbered(&value, usize::MAX)?;
        if shared {
            numbered(&value, BOUND)?;
        }
        Ok(value)
    }

    /// The definition that has `value` as its canonical value, which is how a
    /// rule that someone else wrote is read. It refuses any other value of a
    /// rule. To say so it goes over the value a few times, which takes as long
    /// as the value is large, and numbers it within the bound.
    pub fn read_canonical(value: &Value) -> Result<Self, CanonicalError> {
        let definition = Self::read(value)?;
        let settled = settled(&definition)?.write()?;
        if numbered(&settled, BOUND)?.0 != *value {
            return Err(CanonicalError::Other);
        }
        Ok(definition)
    }
}

/// `value` with its variables numbered, and whether some of them had to be
/// told apart by more than their colours. All that is done looks at no more
/// than `most`.
pub(super) fn numbered(value: &Value, most: usize) -> Result<(Value, bool), CanonicalError> {
    let rule = Rule::new(value)?;
    let Numbered { order, shared } = rule.graph.number(most)?;
    Ok((rule.written(value, &order)?, shared))
}

/// How the parts of a value are read.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// A list is a form of the grammar.
    Plain,
    /// Under a quasiquote: a list is data, whatever it opens with.
    Quoted,
}

/// A variable's name and the steps to it, to what stands in its place.
type Named<'a> = &'a mut dyn FnMut(&str, &[Value]) -> Result<Draft, WriteError>;

/// `value`, a member of a set of a definition, with each variable replaced.
fn renamed(
    value: &Value,
    mode: Mode,
    path: &mut Vec<Value>,
    name: Named<'_>,
) -> Result<Draft, WriteError> {
    let Value::Composite(composite) = value else {
        return match word(value).and_then(|word| word.strip_prefix('?')) {
            Some(variable) => name(variable, path),
            None => Ok(Draft::Value(value.clone())),
        };
    };
    if composite.is_map() {
        let mut entries = Vec::new();
        for (key, held) in composite.entries() {
            // A key that is a variable is found as `?=` and its entry as `?`:
            // no other key is either.
            let variable = word(&key).and_then(word::variable).map(str::to_string);
            let (key, step) = match variable {
                Some(variable) => {
                    path.push(step_of_key("?=")?);
                    let renamed = name(&variable, path)?.value()?;
                    path.pop();
                    (renamed, step_of_key("?")?)
                }
                None => (key.clone(), key),
            };
            path.push(step);
            entries.push((key, renamed(&held, mode, path, name)?));
            path.pop();
        }
        return Ok(Draft::Map(entries));
    }
    let items: Vec<Value> = composite.items().collect();
    let opens = items.first().and_then(word);
    let inside = match (mode, opens) {
        _ if !composite.is_list() => mode,
        (Mode::Plain, Some(word::QUOTE)) => return Ok(Draft::Value(value.clone())),
        (Mode::Plain, Some(word::QUASIQUOTE)) => Mode::Quoted,
        _ => mode,
    };
    let mut replaced = Vec::with_capacity(items.len());
    for (at, item) in items.iter().enumerate() {
        path.push(match composite.is_set() {
            // Its place among the others rests on the names in it, so what it
            // is beside them comes with it, and the reader of the path takes
            // the place for no more than one member apart from another.
            true => step_of_member(at, item)?,
            false => Value::UnsignedInt(at as u128),
        });
        replaced.push(renamed(item, inside, path, name)?);
        path.pop();
    }
    Ok(match composite.kind() {
        CompositeKind::List => Draft::List(replaced),
        CompositeKind::Set => Draft::Set(replaced),
        _ => Draft::Tuple(replaced),
    })
}

fn step_of_key(word: &str) -> Result<Value, WriteError> {
    symbol(word).ok_or_else(|| WriteError::Name(word.to_string()))
}

/// The step to `member`, the one at `at` of a set: a tuple of its place and of
/// its reference with each variable as `?`. No other step is a tuple.
fn step_of_member(at: usize, member: &Value) -> Result<Value, WriteError> {
    let blank = renamed(member, Mode::Quoted, &mut Vec::new(), &mut |_, _| blank())?;
    let shape = Value::Bytes(reference(&blank.value()?).to_vec());
    let step = Composite::tuple([Value::UnsignedInt(at as u128), shape])?;
    Ok(Value::Composite(step))
}

/// The shape and the place of a step [`step_of_member`] made.
fn member_step(step: &Value) -> Option<(Value, Value)> {
    let Value::Composite(step) = step else {
        return None;
    };
    let mut parts = step.items();
    Some((parts.next()?, parts.next()?))
}

/// The value of a definition with each member of its sets as `change` makes
/// it, given the key it is under.
fn changed(
    value: &Value,
    mut change: impl FnMut(&Value, &Value) -> Result<Draft, WriteError>,
) -> Result<Draft, WriteError> {
    let Value::Composite(form) = value else {
        return Ok(Draft::Value(value.clone()));
    };
    let mut parts = Vec::new();
    for part in form.items() {
        let Value::Composite(body) = &part else {
            parts.push(Draft::Value(part));
            continue;
        };
        let mut entries = Vec::new();
        for (key, held) in body.entries() {
            let held = match &held {
                // What is no set of members, `:names`, has no variable.
                Value::Composite(set) if set.is_set() => Draft::Set(
                    set.items()
                        .map(|member| change(&key, &member))
                        .collect::<Result<_, _>>()?,
                ),
                _ => Draft::Value(held),
            };
            entries.push((key, held));
        }
        parts.push(Draft::Map(entries));
    }
    Ok(Draft::List(parts))
}

/// The reference of `value` with each variable in it as `?`.
pub(super) fn blanked(value: &Value) -> Result<Colour, WriteError> {
    let blank = renamed(value, Mode::Plain, &mut Vec::new(), &mut |_, _| blank())?;
    Ok(reference(&blank.value()?))
}

fn blank() -> Result<Draft, WriteError> {
    let blank = symbol("?").map(Draft::Value);
    blank.ok_or_else(|| WriteError::Name(String::new()))
}

/// Where the sides of `member` are, if it is an `=` whose sides differ in
/// their variables alone: under `unless`, or not.
fn twins(member: &Value) -> Result<Option<usize>, WriteError> {
    let parts = |value: &Value| match value {
        Value::Composite(held) if held.is_list() => held.items().collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    let (depth, held) = match parts(member).as_slice() {
        [opens, held] if word(opens) == Some(word::UNLESS) => (1, parts(held)),
        _ => (0, parts(member)),
    };
    Ok(match held.as_slice() {
        [left, is, right] if word::is_equality(is) && blanked(left)? == blanked(right)? => {
            Some(depth)
        }
        _ => None,
    })
}

/// A member that [`twins`] holds of, numbered, with its sides in one order.
fn ordered(member: Draft) -> Result<Draft, WriteError> {
    let Draft::List(mut parts) = member else {
        return Ok(member);
    };
    match parts.len() {
        2 => {
            let held = parts.pop().map(ordered).transpose()?;
            parts.extend(held);
        }
        3 if reference(&parts[2].value()?) < reference(&parts[0].value()?) => parts.swap(0, 2),
        _ => {}
    }
    Ok(Draft::List(parts))
}

/// A rule as what its variables are told apart by.
struct Rule {
    /// The names its author gave them. A variable is its index here, and what
    /// comes after them in the graph is no variable ([`Node::Holder`]).
    variables: Vec<String>,
    graph: Graph,
    /// Which members of the sets [`twins`] holds of, in the order they are in.
    twins: Vec<bool>,
}

/// A place in an atom: its side, the reference of the path to it, and what
/// stands there.
type Slot = (usize, Colour, Node);

/// What stands in the places of a rule: a variable, by its name, or, where a
/// set holds variables, a premise (or a side of one) or a member, by the
/// premise's number and the steps to it.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Node {
    Variable(String),
    Holder(usize, usize, Vec<Colour>),
}

/// The atoms of the premise that is the `number`th: itself, of the shape
/// `shape`, and one for each member of a set in it that leads to a variable.
/// `slots` are its variables, each with its side and the steps to it.
fn atoms_of(
    number: usize,
    shape: Colour,
    slots: Vec<(usize, Vec<Value>, String)>,
) -> Result<Vec<(Colour, Vec<Slot>)>, WriteError> {
    let path = |steps: Vec<Value>| -> Result<Colour, WriteError> {
        Ok(reference(&Value::Composite(Composite::tuple(steps)?)))
    };
    let mut whole: Vec<Slot> = Vec::new();
    let mut members: BTreeMap<Node, (Colour, Vec<Slot>)> = BTreeMap::new();
    for (side, steps, name) in slots {
        let mut holder: Option<Node> = None;
        let mut met: Vec<Colour> = Vec::new();
        let mut walked: Vec<Value> = Vec::new();
        for step in steps {
            let Some((_, held)) = member_step(&step) else {
                walked.push(step);
                continue;
            };
            // The premise, or its side, holds the members of its sets.
            let over = holder.unwrap_or_else(|| {
                let premise = Node::Holder(number, side, Vec::new());
                let slot = (side, reference(&Value::String("#".into())), premise.clone());
                if !whole.contains(&slot) {
                    whole.push(slot);
                }
                premise
            });
            let to = path(take(&mut walked))?;
            met.extend([to, reference(&step)]);
            let member = Node::Holder(number, side, met.clone());
            members.entry(member.clone()).or_insert_with(|| {
                let shape = joined([&shape, &to, &reference(&held)]);
                let over = (0, reference(&Value::UnsignedInt(0)), over);
                let itself = (0, reference(&Value::UnsignedInt(1)), member.clone());
                (shape, vec![over, itself])
            });
            holder = Some(member);
        }
        let to = path(walked)?;
        let variable = Node::Variable(name);
        match holder.and_then(|holder| members.get_mut(&holder)) {
            Some((_, slots)) => slots.push((0, to, variable)),
            None => whole.push((side, to, variable)),
        }
    }
    Ok([(shape, whole)]
        .into_iter()
        .chain(members.into_values())
        .collect())
}

impl Rule {
    fn new(value: &Value) -> Result<Self, WriteError> {
        let mut found: Vec<(Colour, Vec<Slot>)> = Vec::new();
        let mut twinned = Vec::new();
        changed(value, |key, member| {
            let twins = twins(member)?;
            twinned.push(twins.is_some());
            let mut slots: Vec<(usize, Vec<Value>, String)> = Vec::new();
            let blanked = renamed(member, Mode::Plain, &mut Vec::new(), &mut |name, path| {
                let mut path = path.to_vec();
                let mut side = 0;
                if let Some(at) = twins
                    && path.get(at) == Some(&Value::UnsignedInt(2))
                {
                    path[at] = Value::UnsignedInt(0);
                    side = 1;
                }
                slots.push((side, path, name.to_string()));
                blank()
            })?;
            if !slots.is_empty() {
                let shape = Draft::List(vec![Draft::Value(key.clone()), blanked]).value()?;
                found.extend(atoms_of(twinned.len(), reference(&shape), slots)?);
            }
            Ok(Draft::Value(member.clone()))
        })?;
        let nodes: BTreeSet<&Node> = found
            .iter()
            .flat_map(|(_, slots)| slots.iter().map(|(_, _, node)| node))
            .collect();
        let nodes: Vec<Node> = nodes.into_iter().cloned().collect();
        let mut atoms = Vec::new();
        for (shape, slots) in &mut found {
            slots.sort();
            let mut sides: Vec<Vec<(usize, Colour)>> = Vec::new();
            for (side, path, node) in slots {
                let Ok(node) = nodes.binary_search(node) else {
                    continue;
                };
                sides.resize(sides.len().max(*side + 1), Vec::new());
                sides[*side].push((node, joined([&*shape, &*path])));
            }
            atoms.push(Atom {
                shape: *shape,
                sides,
            });
        }
        let graph = Graph::new(nodes.len(), atoms);
        // The variables sort before the others.
        let variables = nodes.into_iter().map_while(|node| match node {
            Node::Variable(name) => Some(name),
            Node::Holder(..) => None,
        });
        Ok(Rule {
            variables: variables.collect(),
            graph,
            twins: twinned,
        })
    }

    /// `value`, which this is of, with its variables numbered in `order`.
    fn written(&self, value: &Value, order: &[usize]) -> Result<Value, WriteError> {
        let named = order.iter().filter_map(|at| self.variables.get(*at));
        let numbers: BTreeMap<&str, usize> = named
            .enumerate()
            .map(|(number, name)| (name.as_str(), number))
            .collect();
        let mut twins = self.twins.iter();
        let numbered = changed(value, |_, member| {
            let numbered = renamed(member, Mode::Plain, &mut Vec::new(), &mut |name, _| {
                let number = numbers.get(name).copied().unwrap_or_default();
                symbol(&format!("?{number}"))
                    .map(Draft::Value)
                    .ok_or_else(|| WriteError::Name(name.to_string()))
            })?;
            match twins.next() {
                Some(true) => ordered(numbered),
                _ => Ok(numbered),
            }
        })?;
        Ok(numbered.value()?)
    }
}
