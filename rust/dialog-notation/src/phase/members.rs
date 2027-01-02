//! A set a premise reads by the members it has, `(?s :item/tags #{?x ?y})`.
//!
//! It is a set of as many members as are written, each of them one of those.
//! A set has no order, so each way to give its members to what is written is an
//! answer: the set `#{1 2}` answers `#{?x ?y}` twice, and `#{1 ?y}` once.
//!
//! It is read as the premises that say so, which an author may write too. What is
//! written out stays in the set, and the others are the members that are left:
//!
//! ```clj
//! (?s :item/tags #{1 ... ?rest})
//! (?rest collection-length 1)
//! (?rest collection-member ?y)
//! ```
//!
//! With more than one left, no two of them are the same one: `(unless (?x = ?y))`.
//!
//! A set with `...` in it takes the members that are left, and is parted by the
//! pattern itself. Under `unless` there is one premise and no place for more.

use std::collections::BTreeSet;

use dialog_corpus::Value;

use super::document::EFFECT;
use super::{apply, is_fact, set, wrapped};
use crate::pattern::{REST, dots, rest, rest_of};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::select::{is_empty_set, is_set};
use crate::syntax::{Parameters, Syntax, WHILE, tagged};

/// What the premises of one form need beside them.
struct Parted<'a> {
    /// The variables a premise of the form binds.
    bound: &'a BTreeSet<String>,
    /// How many variables are made so far.
    made: usize,
    /// What the premise read now needs beside it.
    beside: Vec<Syntax>,
}

/// `premises` with each set read by its members as the premises that say so.
/// `None` where there is none, as nearly everywhere.
pub(crate) fn parted(premises: &[Syntax]) -> Option<Vec<Syntax>> {
    if !premises.iter().any(has_members) {
        return None;
    }
    let bound = premises.iter().flat_map(binds).collect();
    let mut parted = Parted {
        bound: &bound,
        made: 0,
        beside: Vec::new(),
    };
    let mut read: Vec<Syntax> = Vec::new();
    for premise in premises {
        read.push(parted.premise(premise));
        for beside in parted.beside.drain(..) {
            if !read.contains(&beside) && !premises.contains(&beside) {
                read.push(beside);
            }
        }
    }
    Some(read)
}

/// Whether a set in `tree` is written by its members, one of them no value
/// written out.
fn has_members(tree: &Syntax) -> bool {
    by_members(tree)
        || (super::expand::children(tree).into_iter()).any(|(_, part)| has_members(part))
}

fn by_members(tree: &Syntax) -> bool {
    match tree {
        Syntax::Map(entries) if is_set(tree) && !is_empty_set(tree) => {
            entries.iter().all(|(_, member)| rest_of(member).is_none())
                && entries.iter().any(|(_, member)| !is_ground(member))
        }
        _ => false,
    }
}

/// Whether `tree` is one value, whatever a row holds.
fn is_ground(tree: &Syntax) -> bool {
    match tree {
        Syntax::Variable(_) | Syntax::Blank => is_empty_set(tree),
        Syntax::Map(_) if is_empty_set(tree) => true,
        Syntax::Map(entries) => entries.iter().all(|(_, held)| is_ground(held)),
        Syntax::Tuple(items) => items.iter().all(is_ground),
        Syntax::Application(..) => {
            wrapped(tree, QUOTE).is_some() || wrapped(tree, QUASIQUOTE).is_some_and(is_ground)
        }
        _ => true,
    }
}

/// The variables `premise` binds by itself: those of a fact, and what a formula
/// gives.
fn binds(premise: &Syntax) -> Vec<String> {
    let mut names = Vec::new();
    match super::formula_parts(premise) {
        Some((_, "=", _)) => {}
        Some((_, _, given)) => given.variables(&mut names),
        None if is_fact(premise) => premise.variables(&mut names),
        None => {}
    }
    names
}

impl Parted<'_> {
    fn premise(&mut self, premise: &Syntax) -> Syntax {
        let Syntax::Application(operator, operand) = premise else {
            return premise.clone();
        };
        let (mut operator, mut operand) = (operator.clone(), operand.clone());
        if let Some((left, "=", right)) = super::formula_parts(premise) {
            // What is equal to something that is read is read too, and what is
            // equal to a variable nothing else binds is what that variable is.
            let read =
                |side: &Syntax| matches!(side, Syntax::Variable(name) if self.bound.contains(name));
            if read(left) {
                operand.items[1] = self.value(right);
            } else if read(right) {
                *operator = self.value(left);
            }
        } else if let Some((_, _, given)) = super::formula_parts(premise) {
            operand.items[1] = self.value(given);
        } else if is_fact(premise) {
            for item in &mut operand.items {
                *item = self.value(item);
            }
        }
        Syntax::Application(operator, operand)
    }

    /// `written`, a value that is read, where each set that is written by its
    /// members holds those written out and `...` the others.
    fn value(&mut self, written: &Syntax) -> Syntax {
        match written {
            Syntax::Map(entries) if by_members(written) => self.members(entries),
            Syntax::Map(entries) if !is_set(written) => Syntax::Map(
                (entries.iter())
                    .map(|(key, held)| (key.clone(), self.value(held)))
                    .collect(),
            ),
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| self.value(item)).collect())
            }
            _ => written.clone(),
        }
    }

    /// The set of `entries`, with the premises that find in what is left the
    /// members that are not written out.
    fn members(&mut self, entries: &[(Syntax, Syntax)]) -> Syntax {
        let mut written: Vec<Syntax> = Vec::new();
        for (_, member) in entries {
            if !(written.contains(member) && (is_ground(member) || is_one(member))) {
                written.push(member.clone());
            }
        }
        let (mut parts, others): (Vec<Syntax>, Vec<Syntax>) =
            written.into_iter().partition(is_ground);
        let left = self.named("rest");
        let length = Syntax::Constant(Value::UnsignedInt(others.len() as u128));
        self.beside.push(given(&left, "collection-length", length));
        let alone = others.len() == 1;
        let mut named: Vec<Syntax> = Vec::new();
        for member in others {
            let read = self.value(&member);
            if alone || matches!(read, Syntax::Variable(_)) {
                named.push(read.clone());
                self.beside
                    .push(given(&left, "collection-member", open(&read)));
            } else {
                let name = self.named("member");
                self.beside
                    .push(given(&left, "collection-member", name.clone()));
                self.beside.push(given(&name, "=", open(&read)));
                named.push(name);
            }
        }
        for (at, member) in named.iter().enumerate() {
            for other in &named[..at] {
                let same = given(other, "=", member.clone());
                self.beside.push(apply("unless", vec![same]));
            }
        }
        parts.push(rest(left));
        set(parts)
    }

    fn named(&mut self, what: &str) -> Syntax {
        self.made += 1;
        Syntax::Variable(tagged("", &format!("{what}-{}", self.made)))
    }
}

/// `(OF FORMULA IS)`.
fn given(of: &Syntax, formula: &str, is: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(of.clone()),
        Parameters {
            items: vec![Syntax::Reference(formula.into()), is],
            terms: Default::default(),
        },
    )
}

/// Whether `member` stands for one value once its variables do, so that written
/// twice it is one member, as `?x` is in `#{?x ?x}`. A blank may be another
/// value each time, and a record may hold other entries.
fn is_one(member: &Syntax) -> bool {
    match member {
        Syntax::Variable(_) | Syntax::Constant(_) => true,
        Syntax::Tuple(items) => items.iter().all(is_one),
        _ => crate::pattern::rest_of(member).is_some_and(is_one),
    }
}

/// `member`, which an equality reads, taking the records that hold more, as one
/// in a fact does.
fn open(member: &Syntax) -> Syntax {
    match member {
        Syntax::Map(entries) if !is_set(member) => {
            let mut entries: Vec<_> = (entries.iter())
                .map(|(key, held)| (key.clone(), open(held)))
                .collect();
            if !entries.iter().any(|(key, _)| dots(key)) {
                entries.push((Syntax::Reference(REST.into()), Syntax::Blank));
            }
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(open).collect()),
        _ => member.clone(),
    }
}

/// `tree`, a form that reads, with each set its premises read by its members as
/// the premises that say so. `display` says whether a word is a view's.
pub(crate) fn of(tree: &mut Syntax, display: &dyn Fn(&str) -> bool) {
    let word = tree.applies().map(str::to_string);
    let Syntax::Application(_, operand) = tree else {
        return;
    };
    let of_a_fact =
        (operand.items.first()).is_some_and(|head| super::expand::is_shaped("fact", head));
    let from = match word.as_deref() {
        Some("select") => 0,
        Some(EFFECT) if operand.items.first().is_some_and(is_fact) => 0,
        Some(WHILE | "deduce" | "induce") if of_a_fact => 1,
        Some(WHILE | "deduce" | "induce") => {
            let when = match operand.terms.contains_key("when") {
                true => operand.terms.get_mut("when"),
                false => match operand.items.first_mut() {
                    Some(Syntax::Map(entries)) => (entries.iter_mut())
                        .find(|(key, _)| key.as_label() == Some("when"))
                        .map(|(_, when)| when),
                    _ => None,
                },
            };
            if let Some(when) = when
                && let Syntax::Map(members) = &*when
            {
                let members: Vec<Syntax> = members.iter().map(|(_, it)| it.clone()).collect();
                if let Some(read) = parted(&members) {
                    *when = set(read);
                }
            }
            return;
        }
        Some(word) if display(word) => 1,
        _ => return,
    };
    if let Some(premises) = operand.items.get(from..)
        && let Some(read) = parted(premises)
    {
        operand.items.truncate(from);
        operand.items.extend(read);
    }
}
