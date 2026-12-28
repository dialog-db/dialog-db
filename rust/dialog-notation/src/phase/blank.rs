//! The premises a form is refused for where a `_` stands in one for a value
//! it needs, `(?a > _)`: which ones they are, as they are written.
//!
//! Dialog-DB decides it ([`dialog_query::Premise::blank_input`]) and knows no
//! place in the text. A blank `:fallback` of a `coalesce` is refused by the
//! notation alone ([`compile::engine_premise`]). What is decided depends on
//! the premise alone, on what stands in it and whether it must hold, so asking
//! it of each premise as written finds the ones that are refused.

use std::collections::BTreeSet;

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
    let Syntax::Application(_, operand) = form else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for (at, item) in operand.items.iter().enumerate() {
        gather(item, vec![Segment::Item(at)], false, &mut found);
    }
    let core = operand.terms.get("when").and_then(members);
    for (at, item) in core.into_iter().flatten().enumerate() {
        let at = vec![Segment::Term("when".into()), Segment::Value(at)];
        gather(item, at, false, &mut found);
    }
    for (at, item, error) in tied(form) {
        if !found.iter().any(|(known, ..)| *known == at) {
            found.push((at, item, error));
        }
    }
    found
}

/// The premises of `form` that fall back to their own source, by the same
/// variable or by one an `=` beside them makes equal to it.
pub(crate) fn tied(form: &Syntax) -> Vec<(Path, Syntax, Error)> {
    let Syntax::Application(_, operand) = form else {
        return Vec::new();
    };
    let items = operand.items.iter().enumerate();
    let core = operand.terms.get("when").and_then(members);
    let core = core.into_iter().flatten().enumerate();
    let written: Vec<(Path, &Syntax)> = items
        .map(|(at, item)| (vec![Segment::Item(at)], item))
        .chain(core.map(|(at, item)| {
            let at = vec![Segment::Term("when".into()), Segment::Value(at)];
            (at, item)
        }))
        .collect();
    let beside: Vec<&Syntax> = written.iter().map(|(_, item)| *item).collect();
    written
        .iter()
        .filter_map(|(at, item)| {
            let error = tied_fallback(item, &beside)?;
            Some((at.clone(), (*item).clone(), error))
        })
        .collect()
}

/// The refusal of `item`, a `coalesce` whose fallback an `=` among `beside`
/// makes the same variable as its source: a compile puts one name for both,
/// and refuses the premise under a name its author may not have written there.
fn tied_fallback(item: &Syntax, beside: &[&Syntax]) -> Option<Error> {
    let Ok(Premise::Constraint { left, name, .. }) = Premise::read(item) else {
        return None;
    };
    let (source, fallback) = compile::coalesced_of(&left).filter(|_| name == "coalesce")?;
    let ties: Vec<(String, String)> = beside
        .iter()
        .filter_map(|premise| match Premise::read(premise).ok()? {
            Premise::Constraint {
                left: Syntax::Variable(left),
                name,
                right: Syntax::Variable(right),
            } if name == "=" => Some((left, right)),
            _ => None,
        })
        .collect();
    let mut same = BTreeSet::from([source.clone()]);
    loop {
        let more: Vec<String> = ties
            .iter()
            .filter(|(left, right)| same.contains(left) != same.contains(right))
            .flat_map(|(left, right)| [left.clone(), right.clone()])
            .collect();
        if more.is_empty() {
            break;
        }
        same.extend(more);
    }
    (same.contains(fallback)).then(|| Error::OwnFallback(item.to_string(), source.clone()))
}

/// [`premises`] of `item`, a premise at `at`, or an `unless` of some.
fn gather(item: &Syntax, at: Path, negated: bool, found: &mut Vec<(Path, Syntax, Error)>) {
    match item.operand() {
        Some(operand) if item.applies() == Some("unless") && !negated => {
            for (index, item) in operand.items.iter().enumerate() {
                let at = super::joined(&at, [Segment::Item(index)]);
                gather(item, at, true, found);
            }
        }
        _ => found.extend(refusal(item, negated).map(|error| (at, item.clone(), error))),
    }
}

/// The refusal of `item`, where it is a premise that needs a value and holds
/// a `_` there. A fact needs none.
fn refusal(item: &Syntax, negated: bool) -> Option<Error> {
    let premise = Premise::read(item).ok()?;
    if matches!(premise, Premise::Fact(_)) {
        return None;
    }
    if let Some(error) = composite_cell(item, &premise, negated) {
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
        && crate::compile::blank_input(&read, bound.clone(), false).is_none()
    {
        let instead = instead(left, right, &bound);
        return Some(Error::OpenMap(item.to_string(), instead));
    }
    Some(Error::BlankInput(item.to_string(), part(&premise, &cell)))
}

/// The refusal of `item`, a `coalesce` whose source or fallback is a list, a
/// map or a set that cannot be built: it holds a `_`, or stands under
/// `unless`, where Dialog-DB negates one proposition and the building of it is
/// another.
fn composite_cell(item: &Syntax, premise: &Premise, negated: bool) -> Option<Error> {
    let Premise::Constraint { left, name, .. } = premise else {
        return None;
    };
    let Syntax::Map(entries) = left else {
        return None;
    };
    if name != "coalesce" {
        return None;
    }
    entries.iter().find_map(|(key, part)| {
        let cell = super::member(key)?;
        if !matches!(part, Syntax::Map(_) | Syntax::Tuple(_))
            && !matches!(part.applies(), Some(QUOTE | QUASIQUOTE))
        {
            return None;
        }
        if holds_blank(part) {
            return Some(Error::BlankInput(item.to_string(), format!("`:{cell}`")));
        }
        negated.then(|| {
            Error::Unsupported(format!(
                "{item}: `{part}` as the `:{cell}` of a `coalesce` under `unless`, where \
                 Dialog-DB negates one proposition: bind it outside, `(?value = {part})`, and \
                 write the variable here"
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
fn instead(left: &Syntax, right: &Syntax, used: &BTreeSet<String>) -> Option<String> {
    if [left, right].contains(&&Syntax::Blank) {
        return None;
    }
    // The side that is one value outside the `unless`.
    let (value, other) = match whole(left) {
        true => (left, right),
        false => (right, left),
    };
    let mut name = "m".to_string();
    while used.contains(&name) {
        name.push('m');
    }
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
