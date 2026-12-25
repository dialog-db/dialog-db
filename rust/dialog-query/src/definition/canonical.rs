//! The one value a rule is written as, whatever its author called its
//! variables and in whatever order they wrote its parts.
//!
//! First each part that can be said in several ways is said in one:
//!
//! - A composite with no variable in it is a constant: `[1 2]` is `'[1 2]`.
//! - A comparison has a constant after what is none, and else is `<` or `<=`.
//!   Of the other sides of an `=` the one with the lesser reference is first,
//!   with each variable in it `?`.
//! - A premise is said once, and a variable that is named once, in a premise,
//!   is `_`. A layer stays a variable where the premise must hold and picks
//!   one of the values (all but `claim/many`): it picks one in each layer, and
//!   with `_` one of all of them.
//! - `:deduced _` is left out.
//!
//! What an `=` ties is not put in its place yet (#1526).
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
//!    the index of an item, or the key of an entry. Its place is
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
//! Colours and references are ordered as bytes. Two orders that say the same
//! give one value, so of the variables that can be exchanged [`Graph`] tries
//! one.
//!
//! A rule is refused where numbering it takes too much. A round looks at each
//! variable `y` in 4, so for each place at as many as its premise holds, one
//! that it holds twice counted twice. The rounds of a rule may look at
//! 4,194,304 in all, where in 7 one variable is counted of those whose orders
//! say the same. So no name and no order an author chose decides it.

use super::number::{Atom, Graph, Numbered};
use super::settle::settled;
use super::word::{self, symbol, word};
use super::{CanonicalError, Definition, WriteError};
use crate::corpus::{Composite, Draft, Value};
use std::collections::{BTreeMap, BTreeSet};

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
        let (value, shared) = numbered(&value)?;
        if shared {
            // What the others who hold it have to do.
            numbered(&value)?;
        }
        Ok(value)
    }
}

/// `value` with its variables numbered, and whether some of them had to be
/// told apart by more than their colours.
fn numbered(value: &Value) -> Result<(Value, bool), CanonicalError> {
    let rule = Rule::new(value)?;
    let Numbered { order, shared } = rule.graph.number()?;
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
            path.push(key.clone());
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
        path.push(Value::UnsignedInt(at as u128));
        replaced.push(renamed(item, inside, path, name)?);
        path.pop();
    }
    Ok(match composite.is_list() {
        true => Draft::List(replaced),
        false => Draft::Tuple(replaced),
    })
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
                Value::Composite(set) => Draft::Set(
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
        [left, is, right] if word(is) == Some("=") && blanked(left)? == blanked(right)? => {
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
    /// The names its author gave them. A variable is its index here.
    variables: Vec<String>,
    graph: Graph,
    /// Which members of the sets [`twins`] holds of, in the order they are in.
    twins: Vec<bool>,
}

impl Rule {
    fn new(value: &Value) -> Result<Self, WriteError> {
        type Slot = (usize, Colour, String);
        let mut found: Vec<(Colour, Vec<Slot>)> = Vec::new();
        let mut twinned = Vec::new();
        changed(value, |key, member| {
            let twins = twins(member)?;
            twinned.push(twins.is_some());
            let mut slots: Vec<Slot> = Vec::new();
            let blanked = renamed(member, Mode::Plain, &mut Vec::new(), &mut |name, path| {
                let mut path = path.to_vec();
                let mut side = 0;
                if let Some(at) = twins
                    && path.get(at) == Some(&Value::UnsignedInt(2))
                {
                    path[at] = Value::UnsignedInt(0);
                    side = 1;
                }
                let path = Value::Composite(Composite::tuple(path)?);
                slots.push((side, reference(&path), name.to_string()));
                blank()
            })?;
            if !slots.is_empty() {
                let shape = Draft::List(vec![Draft::Value(key.clone()), blanked]).value()?;
                slots.sort();
                found.push((reference(&shape), slots));
            }
            Ok(Draft::Value(member.clone()))
        })?;
        let names: BTreeSet<&String> = found
            .iter()
            .flat_map(|(_, slots)| slots.iter().map(|(_, _, name)| name))
            .collect();
        let variables: Vec<String> = names.into_iter().cloned().collect();
        let mut atoms = Vec::new();
        for (shape, slots) in &found {
            let mut sides: Vec<Vec<(usize, Colour)>> = Vec::new();
            for (side, path, name) in slots {
                let Ok(variable) = variables.binary_search(name) else {
                    continue;
                };
                sides.resize(sides.len().max(side + 1), Vec::new());
                sides[*side].push((variable, joined([shape, path])));
            }
            atoms.push(Atom {
                shape: *shape,
                sides,
            });
        }
        Ok(Rule {
            graph: Graph::new(variables.len(), atoms),
            variables,
            twins: twinned,
        })
    }

    /// `value`, which this is of, with its variables numbered in `order`.
    fn written(&self, value: &Value, order: &[usize]) -> Result<Value, WriteError> {
        let numbers: BTreeMap<&str, usize> = order
            .iter()
            .enumerate()
            .map(|(number, at)| (self.variables[*at].as_str(), number))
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
