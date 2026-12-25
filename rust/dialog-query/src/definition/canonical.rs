//! The one value a rule is written as, whatever its author called its
//! variables and in whatever order they wrote its parts.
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
//! 5. Where each variable has a colour to itself, they are numbered in the
//!    order of their colours, and the value under those numbers is a whole.
//! 6. Where some share a colour, the least such colour is taken, and each of
//!    those that hold it is set apart in turn: its colour becomes
//!    `h(R("!"), c)`, and it goes on from 4. Of the wholes this ends in, the
//!    one with the least reference is taken.
//! 7. Of two that are mirrors ([`Rule::mirrors`]) one is tried, since the
//!    other ends in the same wholes.
//!
//! Colours and references are ordered as bytes. A rule that would end in more
//! than [`WHOLES`] is refused.

use super::word::{self, symbol, word};
use super::{
    CanonicalError, Constraint, Definition, Fact, Formula, Member, Premise, Shape, Term, Written,
};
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
    /// names of its variables, in the order of its parts, or in how a
    /// composite with no variable in it is written, has the same.
    pub fn canonical(&self) -> Result<Value, CanonicalError> {
        let value = settled(self).write()?;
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

/// `definition` with each composite that has no variable in it as a constant:
/// `[1 2]` is `'[1 2]`.
fn settled(definition: &Definition) -> Definition {
    let mut definition = definition.clone();
    let (when, writes) = match &mut definition {
        Definition::Deduce(rule) => (&mut rule.when, vec![&mut rule.assert]),
        Definition::Induce(rule) => (&mut rule.when, vec![&mut rule.assert, &mut rule.retract]),
    };
    for member in when {
        let (Member::Holds(premise) | Member::Unless(premise)) = member;
        match premise {
            Premise::Fact(Fact { is, .. }) => settle(is),
            Premise::Constraint(Constraint { left, right, .. }) => {
                settle(left);
                settle(right);
            }
            Premise::Formula(Formula { input, output, .. }) => {
                // The record of a formula names its several inputs, which one
                // input that is a map does not.
                for side in [input, output] {
                    match side {
                        Shape::Record { entries, .. } => {
                            entries.iter_mut().for_each(|(_, held)| settle(held));
                        }
                        side => settle(side),
                    }
                }
            }
            Premise::Typed(_) => {}
        }
    }
    for write in writes.into_iter().flatten() {
        if let Written::Each(is) = &mut write.is {
            settle(is);
        }
    }
    definition
}

fn settle(shape: &mut Shape) {
    if let Some(constant) = settled_parts(shape)
        // One that cannot be made is left for `write` to refuse.
        && let Ok(held) = constant.value()
    {
        *shape = Shape::Term(Term::Constant(held));
    }
}

/// What `shape` is where it has no variable in it. Where it has one, the
/// parts of it that have none are made constants. So each part is made once.
fn settled_parts(shape: &mut Shape) -> Option<Draft> {
    let (parts, open): (Vec<&mut Shape>, bool) = match shape {
        Shape::Term(Term::Constant(value)) => return Some(Draft::Value(value.clone())),
        Shape::Term(_) => return None,
        Shape::Optional(held) => (vec![held.as_mut()], true),
        Shape::Record { entries, rest } => (
            entries.iter_mut().map(|(_, held)| held).collect(),
            rest.is_some(),
        ),
        Shape::Tuple(items) | Shape::List(items) => {
            (items.first.iter_mut().collect(), items.rest.is_some())
        }
    };
    let (parts, drafts): (Vec<_>, Vec<_>) = parts
        .into_iter()
        .map(|part| {
            let draft = settled_parts(part);
            (part, draft)
        })
        .unzip();
    if open || drafts.iter().any(Option::is_none) {
        for (part, draft) in parts.into_iter().zip(drafts) {
            if let Some(Ok(held)) = draft.map(|draft| draft.value()) {
                *part = Shape::Term(Term::Constant(held));
            }
        }
        return None;
    }
    let drafts = drafts.into_iter().flatten();
    match shape {
        Shape::Record { entries, .. } => {
            let keys = entries.iter().map(|(key, _)| key.clone());
            Some(Draft::Map(keys.zip(drafts).collect()))
        }
        Shape::List(_) => Some(Draft::List(drafts.collect())),
        _ => Some(Draft::Tuple(drafts.collect())),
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
type Named<'a> = &'a mut dyn FnMut(&str, &[Value]) -> Result<Draft, CanonicalError>;

/// `value`, a member of a set of a definition, with each variable replaced.
fn renamed(
    value: &Value,
    mode: Mode,
    path: &mut Vec<Value>,
    name: Named<'_>,
) -> Result<Draft, CanonicalError> {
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
    mut change: impl FnMut(&Value, &Value) -> Result<Draft, CanonicalError>,
) -> Result<Draft, CanonicalError> {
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

/// A premise that holds a variable: its shape, and its variables in the order
/// of the references of their paths, each with its place.
struct Atom {
    shape: Colour,
    slots: Vec<(usize, Colour)>,
}

/// What a rule's variables are told apart by.
struct Rule {
    /// The names its author gave them. A variable is its index here.
    variables: Vec<String>,
    atoms: Vec<Atom>,
    /// Where each variable stands: an atom, and a slot of it.
    places: Vec<Vec<(usize, usize)>>,
    /// The atoms by their shapes and variables alone.
    held: BTreeSet<(Colour, Vec<usize>)>,
}

impl Rule {
    fn new(value: &Value) -> Result<Self, CanonicalError> {
        let mut found: Vec<(Colour, Vec<(Colour, String)>)> = Vec::new();
        changed(value, |key, member| {
            let mut slots = Vec::new();
            let blanked = renamed(member, Mode::Plain, &mut Vec::new(), &mut |name, path| {
                let path = Value::Composite(Composite::tuple(path.iter().cloned())?);
                slots.push((reference(&path), name.to_string()));
                symbol("?")
                    .map(Draft::Value)
                    .ok_or_else(|| super::WriteError::Name(String::new()).into())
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
            .flat_map(|(_, slots)| slots.iter().map(|(_, name)| name))
            .collect();
        let variables: Vec<String> = names.into_iter().cloned().collect();
        let atoms: Vec<Atom> = found
            .iter()
            .map(|(shape, slots)| Atom {
                shape: *shape,
                slots: slots
                    .iter()
                    .filter_map(|(path, name)| {
                        let variable = variables.binary_search(name).ok()?;
                        Some((variable, joined([shape, path])))
                    })
                    .collect(),
            })
            .collect();
        let mut places = vec![Vec::new(); variables.len()];
        for (at, atom) in atoms.iter().enumerate() {
            for (slot, (variable, _)) in atom.slots.iter().enumerate() {
                places[*variable].push((at, slot));
            }
        }
        let held = atoms
            .iter()
            .map(|atom| (atom.shape, atom.variables()))
            .collect();
        Ok(Rule {
            variables,
            atoms,
            places,
            held,
        })
    }

    fn place(&self, (atom, slot): (usize, usize)) -> &Colour {
        &self.atoms[atom].slots[slot].1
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
                            let beside = self.atoms[at.0].slots.iter();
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
                .filter(|atom| atom.slots.iter().any(|(at, _)| to[*at] != *at))
                .all(|atom| {
                    let moved = atom.variables().into_iter().map(|at| to[at]).collect();
                    self.held.contains(&(atom.shape, moved))
                })
    }
}

impl Atom {
    fn variables(&self) -> Vec<usize> {
        self.slots.iter().map(|(variable, _)| *variable).collect()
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
        let value = changed(self.value, |_, member| {
            renamed(member, Mode::Plain, &mut Vec::new(), &mut |name, _| {
                let number = numbers.get(name).copied().unwrap_or_default();
                symbol(&format!("?{number}"))
                    .map(Draft::Value)
                    .ok_or_else(|| super::WriteError::Name(name.to_string()).into())
            })
        })?
        .value()?;
        let whole = reference(&value);
        if self.least.as_ref().is_none_or(|(least, _)| whole < *least) {
            self.least = Some((whole, value));
        }
        Ok(())
    }
}
