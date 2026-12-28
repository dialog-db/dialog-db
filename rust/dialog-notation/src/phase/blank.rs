//! The premises a form is refused for where a `_` stands in one for a value
//! it needs, `(?a > _)`: which ones they are, as they are written.
//!
//! Dialog-DB decides it ([`dialog_query::Premise::blank_input`]) and knows no
//! place in the text. A blank `:fallback` of a `coalesce` is refused by the
//! notation alone ([`compile::engine_premise`]). What is decided depends on
//! the premise alone, on what stands in it and whether it must hold, so asking
//! it of each premise as written finds the ones that are refused.

use std::collections::{BTreeMap, BTreeSet};

use crate::Error;
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::primitive::Premise;
use super::{compile, members};

/// The premises of `form` that need a value where a `_` stands, as they are
/// written: the way to each, the premise, and its refusal. A form holds its
/// premises among its parts, or, in a core form, under `:when`.
pub(crate) fn premises(form: &Syntax) -> Vec<(Path, Syntax, Error)> {
    let written = written(form);
    let around = Around::of(form, &written);
    let mut beside: BTreeMap<usize, Error> = together(&written).into_iter().collect();
    let refused = written
        .iter()
        .enumerate()
        .filter_map(|(index, (at, item, negated))| {
            let error = refusal(item, *negated, &around).or_else(|| beside.remove(&index))?;
            Some((at.clone(), (*item).clone(), error))
        });
    refused.collect()
}

/// The premises of `form` that are refused for what is written beside them
/// ([`together`]), each by the way to it.
pub(crate) fn beside(form: &Syntax) -> Vec<(Path, Error)> {
    let written = written(form);
    let refused = together(&written).into_iter();
    refused
        .map(|(at, error)| (written[at].0.clone(), error))
        .collect()
}

/// The premises of `form`, those of an `unless` among them: the way to each,
/// the premise, and whether it stands under one. What the form concludes or
/// writes is none.
fn written(form: &Syntax) -> Vec<(Path, &Syntax, bool)> {
    let Syntax::Application(_, operand) = form else {
        return Vec::new();
    };
    let mut written = Vec::new();
    let head = !matches!(form.applies(), Some("select" | super::document::EFFECT));
    for (at, item) in operand.items.iter().enumerate().skip(usize::from(head)) {
        if !matches!(item.applies(), Some("deduce" | "assert" | "retract")) {
            gather(item, vec![Segment::Item(at)], false, &mut written);
        }
    }
    let core = operand.terms.get("when").and_then(members);
    for (at, item) in core.into_iter().flatten().enumerate() {
        let at = vec![Segment::Term("when".into()), Segment::Value(at)];
        gather(item, at, false, &mut written);
    }
    written
}

/// The refusals of what `premises` say of each other, by the place of the one
/// refused among them: a
/// `coalesce` whose fallback is its own source by an `=` beside it, and one
/// that builds its source or its fallback of a variable that may have no
/// value.
///
/// A variable may have none where a premise reads it by `(option ?a)`, itself
/// or one an `=` makes equal to it, and no other premise keeps only the rows
/// that have one. Dialog-DB builds the list in a premise of its own, which
/// drops the row before the `coalesce` is asked for a fallback.
fn together(premises: &[(Path, &Syntax, bool)]) -> Vec<(usize, Error)> {
    let mut ties = Vec::new();
    let (mut marked, mut there) = (BTreeSet::new(), BTreeSet::new());
    for (_, item, _) in premises.iter().filter(|(.., negated)| !negated) {
        match Premise::read(item) {
            Ok(Premise::Constraint { left, name, right }) if name == "=" => {
                if let (Syntax::Variable(left), Syntax::Variable(right)) = (&left, &right) {
                    ties.push((left.clone(), right.clone()));
                    continue;
                }
                reads(&left, false, &mut marked, &mut there);
                reads(&right, false, &mut marked, &mut there);
            }
            // What it gives always has a value. Its source and its fallback
            // may have none.
            Ok(Premise::Constraint { name, right, .. }) if name == "coalesce" => {
                reads(&right, true, &mut marked, &mut there);
            }
            _ => reads(item, true, &mut marked, &mut there),
        }
    }
    let may_be_missing = |name: &String| {
        let same = same(name, &ties);
        !same.is_disjoint(&marked) && same.is_disjoint(&there)
    };
    let refused = premises
        .iter()
        .enumerate()
        .filter_map(|(at, (_, item, _))| {
            let Ok(Premise::Constraint { left, name, .. }) = Premise::read(item) else {
                return None;
            };
            if name != "coalesce" {
                return None;
            }
            if let Some((source, fallback)) = compile::coalesced_of(&left)
                && same(source, &ties).contains(fallback)
            {
                let error = Error::OwnFallback(item.to_string(), source.clone());
                return Some((at, error));
            }
            let (cell, missing) = built(&left).find_map(|(cell, part)| {
                let mut parts = BTreeSet::new();
                needed(part, false, &mut parts);
                Some((cell, parts.into_iter().find(may_be_missing)?))
            })?;
            let error = Error::BuiltOfOptional(item.to_string(), cell.to_string(), missing);
            Some((at, error))
        });
    refused.collect()
}

/// `name` and each variable that `ties` make equal to it.
fn same(name: &str, ties: &[(String, String)]) -> BTreeSet<String> {
    let mut same = BTreeSet::from([name.to_string()]);
    loop {
        let more: Vec<String> = ties
            .iter()
            .filter(|(left, right)| same.contains(left) != same.contains(right))
            .flat_map(|(left, right)| [left.clone(), right.clone()])
            .collect();
        if more.is_empty() {
            return same;
        }
        same.extend(more);
    }
}

/// Puts each variable of `part` that is read by `(option ?a)` in `marked`, and
/// each that must have a value in `there`. The value of an entry of a map that
/// is built, `whole` being false of it, need have none: the map is without the
/// entry then.
fn reads(part: &Syntax, whole: bool, marked: &mut BTreeSet<String>, there: &mut BTreeSet<String>) {
    if part.applies() == Some(QUOTE) {
        return;
    }
    if let Some(held) = super::option(part) {
        let mut names = Vec::new();
        held.variables(&mut names);
        marked.extend(names);
        return;
    }
    match part {
        Syntax::Variable(name) => {
            there.insert(name.clone());
        }
        Syntax::Map(entries) if !whole => {
            for (_, value) in entries {
                if !matches!(value, Syntax::Variable(_)) {
                    reads(value, whole, marked, there);
                }
            }
        }
        _ => {
            for (_, part) in super::expand::children(part) {
                reads(part, whole, marked, there);
            }
        }
    }
}

/// Puts in `parts` each variable `part`, a list, a map or a set that is built,
/// has to have a value for. One marked under a key of a map, `keyed`, needs
/// none: `{:k (option ?a)}` says that the entry may be missing.
fn needed(part: &Syntax, keyed: bool, parts: &mut BTreeSet<String>) {
    if part.applies() == Some(QUOTE) || (keyed && super::option(part).is_some()) {
        return;
    }
    if let Syntax::Variable(name) = part {
        parts.insert(name.clone());
    }
    let keyed = matches!(part, Syntax::Map(_)) && !crate::select::is_set(part);
    for (_, part) in super::expand::children(part) {
        needed(part, keyed, parts);
    }
}

/// The source and the fallback of a `coalesce` of `given` that are built, each
/// a list, a map or a set, with the name of its cell.
fn built(given: &Syntax) -> impl Iterator<Item = (&str, &Syntax)> {
    let entries = match given {
        Syntax::Map(entries) => entries.as_slice(),
        _ => &[],
    };
    entries.iter().filter_map(|(key, part)| {
        let composite = matches!(part, Syntax::Map(_) | Syntax::Tuple(_))
            || matches!(part.applies(), Some(QUOTE | QUASIQUOTE));
        composite.then_some((super::member(key)?, part))
    })
}

/// What stands around a premise in its form: what a refusal that says what to
/// write instead has to know.
struct Around {
    /// Each variable of the form: a new one is named as none of them.
    used: BTreeSet<String>,
    /// Those that a premise outside of an `unless` names.
    bound: BTreeSet<String>,
}

impl Around {
    fn of(form: &Syntax, premises: &[(Path, &Syntax, bool)]) -> Self {
        let mut used = Vec::new();
        form.variables(&mut used);
        let mut bound = Vec::new();
        for (_, item, _) in premises.iter().filter(|(.., negated)| !negated) {
            item.variables(&mut bound);
        }
        Around {
            used: used.into_iter().collect(),
            bound: bound.into_iter().collect(),
        }
    }

    /// A name no variable of the form has: `name`, or that with its last
    /// letter again.
    fn fresh(&self, name: &str) -> String {
        let last = &name[name.len() - 1..];
        let mut fresh = name.to_string();
        while self.used.contains(&fresh) {
            fresh.push_str(last);
        }
        fresh
    }
}

/// The premises that `item` at `at` is, itself or those of an `unless`, each
/// with whether it stands under one.
fn gather<'a>(
    item: &'a Syntax,
    at: Path,
    negated: bool,
    found: &mut Vec<(Path, &'a Syntax, bool)>,
) {
    match item.operand() {
        Some(operand) if item.applies() == Some("unless") && !negated => {
            for (index, item) in operand.items.iter().enumerate() {
                let at = super::joined(&at, [Segment::Item(index)]);
                gather(item, at, true, found);
            }
        }
        _ => found.push((at, item, negated)),
    }
}

/// The refusal of `item`, where it is a premise that needs a value and holds
/// a `_` there. A fact needs none.
fn refusal(item: &Syntax, negated: bool, around: &Around) -> Option<Error> {
    let premise = Premise::read(item).ok()?;
    if matches!(premise, Premise::Fact(_)) {
        return None;
    }
    if let Some(error) = composite_cell(item, &premise, negated, around) {
        return Some(error);
    }
    let engine = match compile::engine_premise(&premise) {
        Ok(engine) => engine,
        // The one a compile refuses itself: Dialog-DB takes a `coalesce` with
        // a blank fallback, and one that is stored runs.
        Err(error @ (Error::BlankInput(..) | Error::OwnFallback(..))) => return Some(error),
        Err(_) => return None,
    };
    let read = crate::primitive::premise(&engine).ok()?;
    let mut bound = Vec::new();
    item.variables(&mut bound);
    let bound: BTreeSet<String> = bound.into_iter().collect();
    let cell = crate::compile::blank_input(&read, bound.clone(), negated)?;
    // Refused under `unless` alone, it holds no `_` at fault: the maps of it
    // are open there.
    if negated
        && let Premise::Constraint { left, right, .. } = &premise
        && crate::compile::blank_input(&read, bound, false).is_none()
    {
        let instead = instead(left, right, around);
        return Some(Error::OpenMap(item.to_string(), instead));
    }
    Some(Error::BlankInput(item.to_string(), part(&premise, &cell)))
}

/// The refusal of `item`, a `coalesce` whose source or fallback is a list, a
/// map or a set that cannot be built: it holds a `_`, or stands under
/// `unless`, where Dialog-DB negates one proposition and the building of it is
/// another.
fn composite_cell(
    item: &Syntax,
    premise: &Premise,
    negated: bool,
    around: &Around,
) -> Option<Error> {
    let Premise::Constraint { left, name, .. } = premise else {
        return None;
    };
    if name != "coalesce" {
        return None;
    }
    built(left).find_map(|(cell, part)| {
        if holds_blank(part) {
            return Some(Error::BlankInput(item.to_string(), format!("`:{cell}`")));
        }
        negated.then(|| {
            let value = around.fresh("value");
            Error::Unsupported(format!(
                "{item}: `{part}` as the `:{cell}` of a `coalesce` under `unless`, where \
                 Dialog-DB negates one proposition: bind it outside, `(?{value} = {part})`, and \
                 write `?{value}` here"
            ))
        })
    })
}

/// Whether `part`, outside of what is quoted, holds a `_`, or a `...` with no
/// variable after it.
fn holds_blank(part: &Syntax) -> bool {
    *part == Syntax::Blank
        || (part.applies() != Some(QUOTE)
            && super::expand::children(part)
                .into_iter()
                .any(|(_, part)| holds_blank(part)))
}

/// What to write in place of `left = right` under `unless`, each side a map or
/// holding one: nothing where one of them is a `_`.
fn instead(left: &Syntax, right: &Syntax, around: &Around) -> Option<String> {
    if [left, right].contains(&&Syntax::Blank) {
        return None;
    }
    // The side that is one value outside the `unless`, which one of variables
    // that nothing there binds is not.
    let is_bound = |side: &Syntax| {
        let mut names = Vec::new();
        side.variables(&mut names);
        names.iter().all(|name| around.bound.contains(name))
    };
    let first = match (whole(left), whole(right)) {
        (true, true) => is_bound(left) || !is_bound(right),
        (first, _) => first,
    };
    let (value, other) = match first {
        true => (left, right),
        false => (right, left),
    };
    let name = around.fresh("m");
    Some(format!("(?{name} = {value}) (unless (?{name} = {other}))"))
}

/// Whether `side` says a whole value: it holds no `_`, and no `(option ?a)`.
fn whole(side: &Syntax) -> bool {
    match side {
        Syntax::Blank | Syntax::Application(..) => false,
        Syntax::Map(entries) => entries
            .iter()
            .all(|(key, value)| whole(key) && whole(value)),
        Syntax::Tuple(items) => items.iter().all(whole),
        _ => true,
    }
}

/// What an author calls the part of `premise` that is Dialog-DB's `cell`.
fn part(premise: &Premise, cell: &str) -> String {
    match premise {
        Premise::Type { .. } => "what it types".into(),
        Premise::Constraint { name, .. } if name == "=" => "one of its sides".into(),
        Premise::Constraint { left, name, .. }
        | Premise::Formula {
            input: left, name, ..
        } if matches!(left, Syntax::Map(_))
            && !matches!(name.as_str(), "<" | "<=" | ">" | ">=" | "starts-with") =>
        {
            format!("`:{cell}`")
        }
        Premise::Constraint { .. } if cell == "of" => "its left side".into(),
        Premise::Constraint { .. } => "its right side".into(),
        _ => "its input".into(),
    }
}
