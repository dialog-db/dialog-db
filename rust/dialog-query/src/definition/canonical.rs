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
//!   is `_`. A layer stays a variable: a read in it finds what each
//!   layer holds, and with `_` one elected across them. A variable in a set
//!   keeps its name too: it is what tells its member from another, and two
//!   members that are `_` are one.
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
//! set in it is one such again, with the member in the premise's place. An `=`
//! that a set holds, among the conditions of a gather, and whose sides are the
//! same but for their variables, holds the two as a set does its members.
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
use merkle_reference::{Reference, Type};
use std::collections::{BTreeMap, BTreeSet};
use std::mem::{replace, swap, take};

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
        Ok(self.canonical_parts()?.value()?)
    }

    /// [`canonical`](Self::canonical), not made yet.
    pub(super) fn canonical_parts(&self) -> Result<Draft, CanonicalError> {
        let mut parts = settled(self)?.draft()?;
        if numbered(&mut parts, usize::MAX)? {
            // Counted over the canonical value, whose sets are in its order.
            numbered(&mut opened(&parts.value()?), BOUND)?;
        }
        Ok(parts)
    }

    /// The number each variable has in [`canonical`](Self::canonical), by its
    /// name here.
    pub(crate) fn numbers(&self) -> Result<BTreeMap<String, String>, CanonicalError> {
        let mut parts = settled(self)?.draft()?;
        let names = names_in(&mut parts)?;
        let rule = Rule::new(&mut parts)?;
        let Numbered { order, .. } = rule.graph.number(usize::MAX)?;
        let named = order.into_iter().filter(|at| *at < rule.variables);
        let numbers: BTreeMap<usize, String> = (named.enumerate())
            .map(|(number, at)| (at, number.to_string()))
            .collect();
        Ok((names.into_iter().zip(&rule.places))
            .filter_map(|(name, at)| Some((name, numbers.get(at)?.clone())))
            .collect())
    }

    /// The names of its variables.
    pub(crate) fn variables(&self) -> Result<BTreeSet<String>, CanonicalError> {
        Ok(names_in(&mut opened(&self.write()?))?.into_iter().collect())
    }

    /// The definition that has `value` as its canonical value, which is how a
    /// rule that someone else wrote is read. It refuses any other value of a
    /// rule. To say so it goes over the value a few times, which takes as long
    /// as the value is large, and numbers it within the bound.
    pub fn read_canonical(value: &Value) -> Result<Self, CanonicalError> {
        let definition = Self::read(value)?;
        let mut parts = opened(&settled(&definition)?.write()?);
        numbered(&mut parts, BOUND)?;
        if parts.value()? != *value {
            return Err(CanonicalError::Other);
        }
        Ok(definition)
    }
}

/// Numbers the variables of `value`, and gives whether some of them had to be
/// told apart by more than their colours. All that is done looks at no more
/// than `most`.
///
/// It goes over the parts of a value that is not made yet: each step into one
/// that is made copies what it steps into.
pub(super) fn numbered(value: &mut Draft, most: usize) -> Result<bool, CanonicalError> {
    let rule = Rule::new(value)?;
    let Numbered { order, shared } = rule.graph.number(most)?;
    rule.write(value, &order)?;
    Ok(shared)
}

/// `value` in its parts, the members of a set in the order it holds them in.
pub(super) fn opened(value: &Value) -> Draft {
    let Value::Composite(held) = value else {
        return Draft::Value(value.clone());
    };
    let items = || held.items().map(|item| opened(&item)).collect();
    match held.kind() {
        CompositeKind::Map => {
            let entries = held.entries();
            Draft::Map(entries.map(|(key, held)| (key, opened(&held))).collect())
        }
        CompositeKind::Tuple => Draft::Tuple(items()),
        CompositeKind::List => Draft::List(items()),
        CompositeKind::Set => Draft::Set(items()),
    }
}

/// The word `draft` is, where it is one.
fn said(draft: &Draft) -> Option<&str> {
    match draft {
        Draft::Value(value) => word(value),
        _ => None,
    }
}

/// How the parts of a value are read.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// A list is a form of the grammar.
    Plain,
    /// Under a quasiquote: a list is data, whatever it opens with.
    Quoted,
}

/// A step of a path.
#[derive(Clone, Copy)]
enum Step<'a> {
    Item(usize),
    Key(&'a Value),
    /// To a key that is a variable.
    Name,
    /// To what is under such a key.
    Named,
    /// To the member of a set that is at a place in it, and has a reference
    /// with each variable as `?`. Its place among the others rests on the
    /// names in it, so what it is beside them comes with it, and the reader
    /// of the path takes the place for no more than one member apart from
    /// another.
    Member(usize, Colour),
}

impl Step<'_> {
    fn walked(self) -> Result<Walked, WriteError> {
        Ok(Walked::Step(match self {
            Step::Item(at) => Value::UnsignedInt(at as u128).reference(),
            Step::Key(key) => key.reference(),
            Step::Name => numbered_word("=")?.reference(),
            Step::Named => numbered_word("")?.reference(),
            Step::Member(at, shape) => {
                let shape = Value::Bytes(shape.to_vec());
                let held = reference(&shape);
                let step = Composite::tuple([Value::UnsignedInt(at as u128), shape])?;
                return Ok(Walked::Member(reference(&Value::Composite(step)), held));
            }
        }))
    }
}

/// The reference of a step of a path, and for the step to a member of a set
/// also the one of what the member is beside its variables.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Walked {
    Step(Reference),
    Member(Colour, Colour),
}

/// The reference of the tuple of `steps`.
fn path_of(steps: Vec<Reference>) -> Colour {
    *Type::LIST.list(steps).as_bytes()
}

/// The name of the variable `value` is.
fn variable(value: &Value) -> Option<&str> {
    word(value).and_then(|word| word.strip_prefix('?'))
}

/// What is done with a variable, given the steps to it.
type Each<'a> = &'a mut dyn FnMut(&mut Value, &[Step]) -> Result<(), WriteError>;

/// Does `each` with every variable of `value`, a member of a set of a
/// definition.
fn variables<'a>(
    value: &'a mut Draft,
    mode: Mode,
    path: &mut Vec<Step<'a>>,
    each: Each<'_>,
) -> Result<(), WriteError> {
    if let Draft::Value(held @ Value::Composite(_)) = value {
        *value = opened(held);
    }
    let mode = match value {
        Draft::List(items) if mode == Mode::Plain => match items.first().and_then(said) {
            Some(word::QUOTE) => return Ok(()),
            Some(word::QUASIQUOTE) => Mode::Quoted,
            _ => mode,
        },
        _ => mode,
    };
    match value {
        Draft::Value(held) => {
            if variable(held).is_some() {
                each(held, path)?;
            }
        }
        Draft::Map(entries) => {
            for (key, held) in entries {
                let step = match variable(key) {
                    Some(_) => {
                        path.push(Step::Name);
                        each(key, path)?;
                        path.pop();
                        Step::Named
                    }
                    None => Step::Key(key),
                };
                path.push(step);
                variables(held, mode, path, each)?;
                path.pop();
            }
        }
        Draft::Set(items) => {
            for (at, item) in items.iter_mut().enumerate() {
                // Nearly every member is a constant, which holds nothing to do
                // and needs no reference.
                if !holds_variable(item) {
                    continue;
                }
                path.push(Step::Member(at, blanked_in(item, Mode::Quoted)?));
                variables(item, mode, path, each)?;
                path.pop();
            }
        }
        Draft::Tuple(items) | Draft::List(items) => {
            // Those of a premise that no set holds are told apart by [`twins`].
            let held = path.iter().any(|step| matches!(step, Step::Member(..)));
            let sides = match held && mode == Mode::Plain && sides(items)? {
                true => Some(blanked(&items[0])?),
                false => None,
            };
            for (at, item) in items.iter_mut().enumerate() {
                path.push(match sides {
                    Some(shape) if at != 1 => Step::Member(at, shape),
                    _ => Step::Item(at),
                });
                variables(item, mode, path, each)?;
                path.pop();
            }
        }
    }
    Ok(())
}

/// The name at each place of a definition where a variable stands, in the
/// order [`members`] and [`variables`] meet them in.
fn names_in(value: &mut Draft) -> Result<Vec<String>, WriteError> {
    let mut names = Vec::new();
    for (_, member) in members(value) {
        variables(member, Mode::Plain, &mut Vec::new(), &mut |held, _| {
            names.push(variable(held).unwrap_or_default().to_string());
            Ok(())
        })?;
    }
    Ok(names)
}

/// The members of the sets of a definition, each with the key it is under.
fn members(value: &mut Draft) -> impl Iterator<Item = (&Value, &mut Draft)> {
    let parts = match value {
        Draft::List(parts) => parts.as_mut_slice(),
        _ => &mut [],
    };
    let bodies = parts.iter_mut().filter_map(|part| match part {
        Draft::Map(body) => Some(body),
        _ => None,
    });
    bodies.flatten().flat_map(|(key, held)| {
        let set = match held {
            Draft::Set(set) => set.as_mut_slice(),
            _ => &mut [],
        };
        let key = &*key;
        set.iter_mut().map(move |member| (key, member))
    })
}

/// Whether a symbol that reads as a variable stands anywhere in `value`.
fn holds_variable(value: &Draft) -> bool {
    let is_variable = |value: &Value| variable(value).is_some();
    match value {
        Draft::Value(Value::Composite(_)) => holds_variable(&opened_in(value)),
        Draft::Value(held) => is_variable(held),
        Draft::Map(entries) => entries
            .iter()
            .any(|(key, held)| is_variable(key) || holds_variable(held)),
        Draft::Tuple(items) | Draft::List(items) | Draft::Set(items) => {
            items.iter().any(holds_variable)
        }
    }
}

/// `value`, with the one it is where it is made opened.
fn opened_in(value: &Draft) -> Draft {
    match value {
        Draft::Value(held) => opened(held),
        parts => parts.clone(),
    }
}

/// The reference of `value` with each variable in it as `?`.
pub(super) fn blanked(value: &Draft) -> Result<Colour, WriteError> {
    blanked_in(value, Mode::Plain)
}

fn blanked_in(value: &Draft, mode: Mode) -> Result<Colour, WriteError> {
    let (mut value, blank) = (value.clone(), numbered_word("")?);
    variables(&mut value, mode, &mut Vec::new(), &mut |held, _| {
        *held = blank.clone();
        Ok(())
    })?;
    Ok(reference(&value.value()?))
}

/// The variable `number`.
fn numbered_word(number: &str) -> Result<Value, WriteError> {
    symbol(&format!("?{number}")).ok_or_else(|| WriteError::Name(number.to_string()))
}

/// Whether `items` are an `=` whose sides differ in their variables alone.
fn sides(items: &[Draft]) -> Result<bool, WriteError> {
    Ok(match items {
        [left, Draft::Value(is), right] => {
            word::is_equality(is) && blanked(left)? == blanked(right)?
        }
        _ => false,
    })
}

/// Where the sides of `member` are, if it is an `=` whose sides differ in
/// their variables alone: under `unless`, or not.
fn twins(member: &Draft) -> Result<Option<usize>, WriteError> {
    fn parts(value: &Draft) -> &[Draft] {
        match value {
            Draft::List(held) => held,
            _ => &[],
        }
    }
    let (depth, held) = match parts(member) {
        [opens, held] if said(opens) == Some(word::UNLESS) => (1, parts(held)),
        held => (0, held),
    };
    Ok(sides(held)?.then_some(depth))
}

/// Puts the sides of a member that [`twins`] holds of, numbered, in one order.
fn order(member: &mut Draft) -> Result<(), WriteError> {
    match member {
        Draft::List(parts) => match parts.as_mut_slice() {
            [_, held] => order(held),
            [left, _, right] => {
                if reference(&right.value()?) < reference(&left.value()?) {
                    swap(left, right);
                }
                Ok(())
            }
            _ => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Puts the sides of each `=` that a set in `value` holds, numbered, in one
/// order ([`sides`]).
fn order_held(value: &mut Draft, held: bool) -> Result<(), WriteError> {
    match value {
        Draft::List(items) => {
            if matches!(
                items.first().and_then(said),
                Some(word::QUOTE | word::QUASIQUOTE)
            ) {
                return Ok(());
            }
            for item in items.iter_mut() {
                order_held(item, held)?;
            }
            if held && sides(items)? {
                order(value)?;
            }
            Ok(())
        }
        Draft::Set(items) => items.iter_mut().try_for_each(|item| order_held(item, true)),
        Draft::Tuple(items) => items.iter_mut().try_for_each(|item| order_held(item, held)),
        Draft::Map(entries) => entries
            .iter_mut()
            .try_for_each(|(_, item)| order_held(item, held)),
        Draft::Value(_) => Ok(()),
    }
}

/// A rule as what its variables are told apart by.
struct Rule {
    /// The variable at each place of the rule, in the order [`members`] and
    /// [`variables`] meet them in.
    places: Vec<usize>,
    /// How many variables there are. What comes after them in the graph is
    /// none ([`Node::Holder`]).
    variables: usize,
    graph: Graph,
    /// Which of the members [`twins`] holds of.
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

/// The variables of a premise, each with its side and the steps to it.
type Places = Vec<(usize, Vec<Walked>, String)>;

/// The atoms of the premise that is the `number`th: itself, of the shape
/// `shape`, and one for each member of a set in it that leads to a variable.
fn atoms_of(number: usize, shape: Colour, places: Places) -> Vec<(Colour, Vec<Slot>)> {
    let mut whole: Vec<Slot> = Vec::with_capacity(places.len());
    let mut members: BTreeMap<Node, (Colour, Vec<Slot>)> = BTreeMap::new();
    for (side, steps, name) in places {
        let mut holder: Option<Node> = None;
        let mut met: Vec<Colour> = Vec::new();
        let mut walked: Vec<Reference> = Vec::with_capacity(steps.len());
        for step in steps {
            let (step, held) = match step {
                Walked::Step(step) => {
                    walked.push(step);
                    continue;
                }
                Walked::Member(step, held) => (step, held),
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
            let to = path_of(take(&mut walked));
            met.extend([to, step]);
            let member = Node::Holder(number, side, met.clone());
            members.entry(member.clone()).or_insert_with(|| {
                let shape = joined([&shape, &to, &held]);
                let over = (0, reference(&Value::UnsignedInt(0)), over);
                let itself = (0, reference(&Value::UnsignedInt(1)), member.clone());
                (shape, vec![over, itself])
            });
            holder = Some(member);
        }
        let to = path_of(walked);
        let variable = Node::Variable(name);
        match holder.and_then(|holder| members.get_mut(&holder)) {
            Some((_, slots)) => slots.push((0, to, variable)),
            None => whole.push((side, to, variable)),
        }
    }
    [(shape, whole)]
        .into_iter()
        .chain(members.into_values())
        .collect()
}

impl Rule {
    /// The rule `value` is, which is left with each variable as `?`.
    fn new(value: &mut Draft) -> Result<Self, WriteError> {
        let blank = numbered_word("")?;
        let mut premises: Vec<(Colour, Places)> = Vec::new();
        let mut twinned = Vec::new();
        let mut names = Vec::new();
        for (key, member) in members(value) {
            let twins = twins(member)?;
            twinned.push(twins.is_some());
            let mut places: Places = Vec::new();
            variables(member, Mode::Plain, &mut Vec::new(), &mut |held, path| {
                let name = variable(held).unwrap_or_default().to_string();
                *held = blank.clone();
                let (mut side, mut path) = (0, path.to_vec());
                if let Some(at) = twins
                    && let Some(step @ Step::Item(2)) = path.get_mut(at)
                {
                    *step = Step::Item(0);
                    side = 1;
                }
                let path = path.into_iter().map(Step::walked);
                names.push(name.clone());
                places.push((side, path.collect::<Result<_, _>>()?, name));
                Ok(())
            })?;
            if !places.is_empty() {
                let held = replace(member, Draft::Tuple(Vec::new()));
                let said = Draft::List(vec![Draft::Value(key.clone()), held]);
                let shape = said.value()?;
                if let Draft::List(mut said) = said {
                    said.pop().into_iter().for_each(|held| *member = held);
                }
                places.sort();
                premises.push((reference(&shape), places));
            }
        }
        // A set holds a member once, and a draft of one may say it twice.
        let mut held = BTreeSet::new();
        premises.retain(|premise| held.insert(premise.clone()));
        let mut found: Vec<(Colour, Vec<Slot>)> = Vec::new();
        for (number, (shape, places)) in premises.into_iter().enumerate() {
            found.extend(atoms_of(number, shape, places));
        }
        found.iter_mut().for_each(|(_, slots)| slots.sort());
        // The variables sort before the others.
        let nodes = found.iter().flat_map(|(_, slots)| slots);
        let nodes: BTreeSet<&Node> = nodes.map(|(_, _, node)| node).collect();
        let nodes: BTreeMap<&Node, usize> = nodes.into_iter().zip(0..).collect();
        let named = nodes.iter().filter_map(|(node, at)| match node {
            Node::Variable(name) => Some((name.as_str(), *at)),
            Node::Holder(..) => None,
        });
        let variables: BTreeMap<&str, usize> = named.collect();
        let mut atoms = Vec::new();
        for (shape, slots) in &found {
            let mut sides: Vec<Vec<(usize, Colour)>> = Vec::new();
            for (side, path, node) in slots {
                sides.resize(sides.len().max(side + 1), Vec::new());
                sides[*side].push((nodes[node], joined([shape, path])));
            }
            atoms.push(Atom {
                shape: *shape,
                sides,
            });
        }
        Ok(Rule {
            graph: Graph::new(nodes.len(), atoms),
            places: names.iter().map(|name| variables[name.as_str()]).collect(),
            variables: variables.len(),
            twins: twinned,
        })
    }

    /// Numbers the variables of `value`, which [`Self::new`] left, in `order`.
    fn write(&self, value: &mut Draft, order: &[usize]) -> Result<(), WriteError> {
        let mut words = vec![None; self.variables];
        let named = order.iter().filter(|at| **at < self.variables);
        for (number, at) in named.enumerate() {
            words[*at] = Some(numbered_word(&number.to_string())?);
        }
        let mut places = self.places.iter();
        for ((_, member), twins) in members(value).zip(&self.twins) {
            variables(member, Mode::Plain, &mut Vec::new(), &mut |held, _| {
                if let Some(word) = places.next().and_then(|at| words[*at].as_ref()) {
                    *held = word.clone();
                }
                Ok(())
            })?;
            if *twins {
                self::order(member)?;
            }
            order_held(member, false)?;
        }
        Ok(())
    }
}
