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
//!    `h(c, …)` over these, sorted. Rounds go on while each leaves more
//!    colours than there were.
//!    An `=` whose sides are the same but for their variables has no first
//!    side: a path into either begins with the index 0, and a place in one has
//!    the variables of its own side before those of the other.
//! 5. Where each variable has a colour to itself, they are numbered in the
//!    order of their colours, and the value under those numbers is a whole. Of
//!    the sides of such an `=` the one with the lesser reference is first.
//! 6. Where some share a colour, the least such colour is taken, and each of
//!    those that hold it is set apart in turn: its colour becomes
//!    `h(R("!"), c)`, and it goes on from 4. Of the wholes this ends in, the
//!    one with the least reference is taken.
//! 7. Of two that are mirrors ([`Rule::mirrors`]) one is tried, since the
//!    other ends in the same wholes.
//!
//! Colours and references are ordered as bytes. A rule that would end in more
//! than [`WHOLES`] is refused.

use super::settle::settled;
use super::word::{self, symbol, word};
use super::{CanonicalError, Definition, WriteError};
use crate::corpus::{Composite, Draft, Value};
use std::collections::{BTreeMap, BTreeSet};

/// The most wholes that are compared for one rule.
const WHOLES: usize = 1024;

type Colour = [u8; 32];

fn reference(value: &Value) -> Colour {
    *value.reference().as_bytes()
}

/// `h(parts…)`
fn joined<'a>(parts: impl IntoIterator<Item = &'a Colour>) -> Colour {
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
        let rule = Rule::new(&value)?;
        let mut search = Search {
            rule: &rule,
            value: &value,
            tried: 0,
            least: None,
        };
        search.number(rule.refined(rule.first()))?;
        Ok(search.least.map_or(value, |(_, least)| least))
    }
}

/// How the parts of a value are read.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// A list is a form of the grammar.
    Plain,
    /// Under a quasiquote: a list is data, but one that opens with `unquote`.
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
        (Mode::Quoted, Some(word::UNQUOTE)) => Mode::Plain,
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

/// A premise that holds a variable: its shape, and its variables in the order
/// of the references of their paths, each with its place. One that [`twins`]
/// holds of has the slots of each of its sides, so in two parts.
struct Atom {
    shape: Colour,
    sides: Vec<Vec<(usize, Colour)>>,
}

impl Atom {
    fn slots(&self) -> impl Iterator<Item = &(usize, Colour)> {
        self.sides.iter().flatten()
    }

    /// The slots as they are met from `side`: its own, then the other's.
    fn from(&self, side: usize) -> impl Iterator<Item = &(usize, Colour)> {
        let (before, after) = self.sides.split_at(side);
        after.iter().chain(before).flatten()
    }

    /// Its variables, each as `to` gives it. Neither side is the first, so of
    /// the two orders it is the lesser.
    fn variables(&self, to: impl Fn(usize) -> usize) -> Vec<usize> {
        let from = |side| self.from(side).map(|(at, _)| to(*at)).collect::<Vec<_>>();
        (0..self.sides.len()).map(from).min().unwrap_or_default()
    }
}

/// What a rule's variables are told apart by.
struct Rule {
    /// The names its author gave them. A variable is its index here.
    variables: Vec<String>,
    atoms: Vec<Atom>,
    /// Where each variable stands: an atom, a side of it and a slot of that.
    places: Vec<Vec<(usize, usize, usize)>>,
    /// Which members of the sets [`twins`] holds of, in the order they are in.
    twins: Vec<bool>,
    /// The atoms by their shapes and variables alone.
    held: BTreeSet<(Colour, Vec<usize>)>,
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
        let mut places = vec![Vec::new(); variables.len()];
        for (shape, slots) in &found {
            let mut sides: Vec<Vec<(usize, Colour)>> = Vec::new();
            for (side, path, name) in slots {
                let Ok(variable) = variables.binary_search(name) else {
                    continue;
                };
                sides.resize(sides.len().max(side + 1), Vec::new());
                places[variable].push((atoms.len(), *side, sides[*side].len()));
                sides[*side].push((variable, joined([shape, path])));
            }
            atoms.push(Atom {
                shape: *shape,
                sides,
            });
        }
        let held = atoms
            .iter()
            .map(|atom| (atom.shape, atom.variables(|at| at)))
            .collect();
        Ok(Rule {
            variables,
            atoms,
            places,
            twins: twinned,
            held,
        })
    }

    fn place(&self, (atom, side, slot): (usize, usize, usize)) -> &Colour {
        &self.atoms[atom].sides[side][slot].1
    }

    /// Step 3.
    fn first(&self) -> Vec<Colour> {
        self.places
            .iter()
            .map(|places| {
                let mut places: Vec<&Colour> = places.iter().map(|at| self.place(*at)).collect();
                places.sort_unstable();
                joined(places)
            })
            .collect()
    }

    /// Step 4.
    fn refined(&self, mut colours: Vec<Colour>) -> Vec<Colour> {
        let count = |colours: &[Colour]| colours.iter().collect::<BTreeSet<_>>().len();
        let mut distinct = count(&colours);
        while distinct < colours.len() {
            let next: Vec<Colour> = self
                .places
                .iter()
                .zip(&colours)
                .map(|(places, own)| {
                    let mut seen: Vec<Colour> = places
                        .iter()
                        .map(|at| {
                            let beside = self.atoms[at.0].from(at.1);
                            let beside = beside.map(|(variable, _)| &colours[*variable]);
                            joined([self.place(*at)].into_iter().chain(beside))
                        })
                        .collect();
                    seen.sort_unstable();
                    joined([own].into_iter().chain(&seen))
                })
                .collect();
            let refined = count(&next);
            colours = next;
            if refined == distinct {
                break;
            }
            distinct = refined;
        }
        colours
    }

    /// Step 7. Whether two variables of one colour are mirrors, given the
    /// colours that setting each apart leaves. A variable that has a colour to
    /// itself after the one goes to the variable that has it to itself after
    /// the other. One that is so reached and goes nowhere goes back to the one
    /// that reached it, and each other stays. They are mirrors where this
    /// exchanges the variables one for one, takes each to one that has after
    /// the other the colour it had after the one, and leaves the rule the same.
    fn mirrors(&self, one: &[Colour], other: &[Colour]) -> bool {
        let alone = |colours: &[Colour]| -> BTreeMap<Colour, usize> {
            let mut held: BTreeMap<Colour, Option<usize>> = BTreeMap::new();
            for (at, colour) in colours.iter().enumerate() {
                held.entry(*colour)
                    .and_modify(|held| *held = None)
                    .or_insert(Some(at));
            }
            held.into_iter()
                .filter_map(|(colour, at)| Some((colour, at?)))
                .collect()
        };
        let (here, there) = (alone(one), alone(other));
        let mut to: Vec<Option<usize>> = vec![None; one.len()];
        for (colour, at) in &here {
            let Some(into) = there.get(colour) else {
                return false;
            };
            to[*at] = Some(*into);
        }
        for at in here.values() {
            if let Some(into) = to[*at]
                && to[into].is_none()
            {
                to[into] = Some(*at);
            }
        }
        let to: Vec<usize> = to
            .into_iter()
            .enumerate()
            .map(|(at, into)| into.unwrap_or(at))
            .collect();
        let reached: BTreeSet<&usize> = to.iter().collect();
        reached.len() == to.len()
            && to
                .iter()
                .zip(one)
                .all(|(into, colour)| other[*into] == *colour)
            && self
                .atoms
                .iter()
                .filter(|atom| atom.slots().any(|(at, _)| to[*at] != *at))
                .all(|atom| {
                    let moved = atom.variables(|at| to[at]);
                    self.held.contains(&(atom.shape, moved))
                })
    }
}

struct Search<'a> {
    rule: &'a Rule,
    value: &'a Value,
    tried: usize,
    /// The least whole met, and its reference.
    least: Option<(Colour, Value)>,
}

impl Search<'_> {
    /// Steps 5 and 6.
    fn number(&mut self, colours: Vec<Colour>) -> Result<(), CanonicalError> {
        // A stack of its own: a rule can have as many levels of these as it
        // has variables.
        let mut left = vec![colours];
        while let Some(colours) = left.pop() {
            let mut classes: BTreeMap<Colour, Vec<usize>> = BTreeMap::new();
            for (at, colour) in colours.iter().enumerate() {
                classes.entry(*colour).or_default().push(at);
            }
            let Some(alike) = classes.values().find(|members| members.len() > 1) else {
                self.whole(classes.values().flatten())?;
                continue;
            };
            let mark = reference(&Value::String("!".into()));
            let splits: Vec<Vec<Colour>> = alike
                .iter()
                .map(|&at| {
                    let mut split = colours.clone();
                    split[at] = joined([&mark, &split[at]]);
                    self.rule.refined(split)
                })
                .collect();
            // Those joined by mirrors, directly or through others, are of one
            // kind.
            let mut kind: Vec<usize> = (0..splits.len()).collect();
            for later in 1..splits.len() {
                for earlier in 0..later {
                    if kind[earlier] != kind[later]
                        && self.rule.mirrors(&splits[earlier], &splits[later])
                    {
                        let (from, into) = (kind[later], kind[earlier]);
                        let joined = kind.iter_mut().filter(|kind| **kind == from);
                        joined.for_each(|kind| *kind = into);
                    }
                }
            }
            let kinds: BTreeSet<usize> = kind.into_iter().collect();
            left.extend(
                splits
                    .into_iter()
                    .enumerate()
                    .filter(|(at, _)| kinds.contains(at))
                    .map(|(_, split)| split),
            );
            // Each left ends in at least one whole.
            if self.tried + left.len() > WHOLES {
                return Err(CanonicalError::Alike);
            }
        }
        Ok(())
    }

    /// The value with the variables numbered as they are given.
    fn whole<'v>(&mut self, order: impl Iterator<Item = &'v usize>) -> Result<(), CanonicalError> {
        self.tried += 1;
        let numbers: BTreeMap<&str, usize> = order
            .enumerate()
            .map(|(number, at)| (self.rule.variables[*at].as_str(), number))
            .collect();
        let mut twins = self.rule.twins.iter();
        let value = changed(self.value, |_, member| {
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
        })?
        .value()?;
        let whole = reference(&value);
        if self.least.as_ref().is_none_or(|(least, _)| whole < *least) {
            self.least = Some((whole, value));
        }
        Ok(())
    }
}
