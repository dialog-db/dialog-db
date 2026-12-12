//! Formulas over syntax: what a rule about syntax computes of the parts
//! its pattern took, where a pattern cannot say it. A formula is a
//! premise of the rule, written as a formula is in any rule, `(input
//! name output)`: `input` is filled from what the rule has bound so far,
//! the formula is worked out over it, and `output` is matched against
//! what it gives as a pattern is, binding its variables for the rule's
//! template. A formula that gives nothing leaves the rule unapplied, as
//! a test that fails does; one that refuses refuses the form.
//!
//! | formula | gives |
//! |---|---|
//! | `syntax/repeat` | the parts of a body whose markup repeats a part, `(... X)`: what `X` repeats over, and the rest ([`repeat`]) |
//! | `syntax/max-field` | a concept's head record that elects by a field, `{:rank (max ?rank) …}`: the rank variable, the record, and the attributes the election keeps its candidates under ([`max_field`]) |
//!
//! A pattern takes a form apart where its shape says where each part
//! is. What a repeat repeats over is said by which variables the body's
//! premises name, which no shape says, so it is worked out here.

use std::collections::BTreeSet;

use crate::Error;
use crate::syntax::{Parameters, Syntax};

use super::super::ask::{repeated_in, without_repeats};
use super::super::{formula_parts, member, members};

/// The formulas a rule about syntax may name.
pub(crate) const FORMULAS: [&str; 2] = [REPEAT, MAX_FIELD];

/// The formula that splits a body whose markup repeats a part.
const REPEAT: &str = "syntax/repeat";

/// The formula that splits a head record electing by a field
/// (`prelude.clj`, `:max-field`).
const MAX_FIELD: &str = "syntax/max-field";

/// The formula `name` worked out over `input`: what it gives, `None`
/// where it gives nothing.
pub(crate) fn evaluate(name: &str, input: &Syntax) -> Result<Option<Syntax>, Error> {
    match name {
        REPEAT => repeat(input),
        MAX_FIELD => max_field(input),
        other => Err(Error::Refused(format!(
            "{other} is no formula over syntax: the formulas are {}",
            FORMULAS
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// Whether `name` is a formula over syntax.
pub(crate) fn is_formula(name: &str) -> bool {
    FORMULAS.contains(&name)
}

/// The member `name` of the record `input`.
fn part<'a>(input: &'a Syntax, name: &str) -> Option<&'a Syntax> {
    match input {
        Syntax::Map(entries) => entries
            .iter()
            .find(|(key, _)| member(key) == Some(name))
            .map(|(_, value)| value),
        _ => None,
    }
}

/// `syntax/max-field`: a concept's head record with a field written
/// `(max ?rank)` (`design/notation-integration.md`, A3), split into
/// what the election takes: the rank variable, the record with the field
/// written as that variable, and the two attributes its candidates are
/// kept under, derived from the relation's name so that every definition
/// of the relation shares them.
///
/// ```clj
/// ({:relation :todo/visible-title
///   :record   {:rank (max ?rank) :layer ?layer :title ?title}}
///  syntax/max-field
///  [?rank {:rank ?rank :layer ?layer :title ?title} :‹ranks› :‹records›])
/// ```
///
/// A record with no such field gives nothing, and the concept expands as
/// any other. One with two is refused: which of two maxima orders the
/// records is not said. So is a `max` of anything but one variable.
fn max_field(input: &Syntax) -> Result<Option<Syntax>, Error> {
    let Some(Syntax::Map(fields)) = part(input, "record") else {
        return Ok(None);
    };
    let mut rank: Option<(Syntax, Syntax)> = None;
    let mut record = fields.clone();
    for (key, value) in &mut record {
        if value.applies() != Some("max") {
            continue;
        }
        let Some(variable @ Syntax::Variable(_)) = super::super::wrapped(value, "max") else {
            return Err(Error::Refused(format!(
                ":{name} {value} elects by something other than one variable: a field elects \
                 its record as `:{name} (max ?rank)`",
                name = member(key).unwrap_or_default()
            )));
        };
        let variable = variable.clone();
        if let Some((first, _)) = &rank {
            return Err(Error::Refused(format!(
                ":{} and :{} both elect by `max`: a record is elected by one field, and \
                 which of two maxima orders the records is not said",
                member(first).unwrap_or_default(),
                member(key).unwrap_or_default()
            )));
        }
        rank = Some((key.clone(), variable.clone()));
        *value = variable;
    }
    let Some((_, rank)) = rank else {
        return Ok(None);
    };
    let name = part(input, "relation")
        .and_then(Syntax::as_label)
        .ok_or_else(|| {
            Error::Refused("a record elected by a field is of a named relation".into())
        })?;
    let domain = crate::syntax::derived("record election", name)?;
    Ok(Some(Syntax::Tuple(vec![
        rank,
        Syntax::Map(record),
        super::super::keyword(&format!("{domain}/rank")),
        super::super::keyword(&format!("{domain}/record")),
    ])))
}

/// The variables `tree` names.
fn names(tree: &Syntax) -> BTreeSet<String> {
    let mut names = Vec::new();
    tree.variables(&mut names);
    names.into_iter().collect()
}

/// `markup` with its repeat, `(... X)`, put in by `hole`.
fn plugged(markup: &Syntax, hole: &Syntax) -> Syntax {
    match markup {
        Syntax::Application(operator, _) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) => {
            hole.clone()
        }
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| plugged(item, hole))
                    .collect(),
                terms: operand.terms.clone(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| plugged(item, hole)).collect())
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), plugged(value, hole)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The key a keyed read takes, `(?list :list/item {?position ?todo})`:
/// the variable its value's one entry is keyed by.
fn keyed(premise: &Syntax) -> Option<Syntax> {
    let (_, _, value) = super::super::fact_parts(premise)?;
    match value {
        Syntax::Map(entries) => match entries.as_slice() {
            [(key @ Syntax::Variable(_), _)] => Some(key.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// The subject of a fact, `?list` of `(?list :list/view {:html ?view})`.
fn subject(fact: &Syntax) -> Option<&Syntax> {
    match fact {
        Syntax::Application(subject, _) => Some(subject),
        _ => None,
    }
}

/// `syntax/repeat`: a body whose markup repeats a part, `(?view = [:ul
/// (... X)])`, split into what `X` is built once for each row of, and
/// the rest. `X` repeats once per row the premises that only it names
/// match, as a page's repeat does (`super::super::ask`, `repeats`): a
/// premise naming a variable of `X` that neither the head, nor the
/// variable the markup binds, nor the markup outside the repeat names,
/// is read once per row, and so is one naming a variable such a premise
/// reads, which no part outside names either. The rest is read once for
/// the view.
///
/// ```clj
/// ({:head (?list :list/view {:html ?view})
///   :body [(?list :list/name ?name)
///          (?list :list/item {?position ?todo})
///          (?todo :todo/title ?title)
///          (?view = [:section [:h1 ?name] [:ul (... [:li ?title])]])]
///   :row  ?row
///   :rows ?rows}
///  syntax/repeat
///  {:each   [(?list :list/item {?position ?todo}) (?todo :todo/title ?title)]
///   :rest   [(?list :list/name ?name) (?view = [:section [:h1 ?name] [:ul ?rows]])]
///   :markup [:li ?title]
///   :by     ?position})
/// ```
///
/// `:rows` is what the repeat is put in by in the rest, the list of the
/// rows built; `:by` is the position the rows are listed by: the key of
/// the first keyed read among them, or, where none is keyed, `:row`, the
/// row itself, so the rows stand in the order of their identities.
///
/// A body with no markup that repeats gives nothing. One that repeats
/// more than one part, or a part inside another, is refused: each would
/// be a list of its own, which is a later step. So is a repeat that no
/// premise but the markup names what it holds, one whose rows read
/// another variable the rest reads than the head's subject, and one
/// whose subject only the rows read: each row is of the subject, and the
/// view is drawn for each subject the rest reads, with no rows too.
fn repeat(input: &Syntax) -> Result<Option<Syntax>, Error> {
    let (Some(head), Some(Syntax::Tuple(body)), Some(row), Some(rows)) = (
        part(input, "head"),
        part(input, "body"),
        part(input, "row"),
        part(input, "rows"),
    ) else {
        return Ok(None);
    };
    // A fact of several relations is read as the set of its facts.
    let body: Vec<Syntax> = body
        .iter()
        .flat_map(|premise| match members(premise) {
            Some(each) => each.into_iter().cloned().collect(),
            None => vec![premise.clone()],
        })
        .collect();
    let mut markup = None;
    for (at, premise) in body.iter().enumerate() {
        let Some((left, "=", right)) = formula_parts(premise) else {
            continue;
        };
        let mut found = Vec::new();
        repeated_in(right, &mut found)?;
        match (found.as_slice(), &markup) {
            ([], _) => {}
            ([repeated], None) => {
                markup = Some((at, left.clone(), right.clone(), repeated.clone()))
            }
            _ => {
                return Err(Error::Unsupported(format!(
                    "{premise} repeats more than one part of the markup: a view repeats one, \
                     each a list of its own is a later step"
                )));
            }
        }
    }
    let Some((at, left, markup, repeated)) = markup else {
        return Ok(None);
    };
    let shell = plugged(&markup, rows);
    let mut outside = names(head);
    outside.extend(names(&left));
    outside.extend(names(&without_repeats(&markup)));
    let mut own: BTreeSet<String> = names(&repeated)
        .into_iter()
        .filter(|name| !outside.contains(name))
        .collect();
    let mut each = vec![false; body.len()];
    loop {
        let mut grew = false;
        for (index, premise) in body.iter().enumerate() {
            if index == at || each[index] {
                continue;
            }
            let read = names(premise);
            if read.iter().any(|name| own.contains(name)) {
                each[index] = true;
                grew = true;
                own.extend(read.into_iter().filter(|name| !outside.contains(name)));
            }
        }
        if !grew {
            break;
        }
    }
    let reads: Vec<Syntax> = body
        .iter()
        .zip(&each)
        .filter(|(_, each)| **each)
        .map(|(premise, _)| premise.clone())
        .collect();
    let rest: Vec<Syntax> = body
        .iter()
        .enumerate()
        .filter(|(index, _)| !each[*index])
        .map(|(index, premise)| match index == at {
            true => super::super::apply_parts(left.clone(), "=", shell.clone()),
            false => premise.clone(),
        })
        .collect();
    let written = || format!("(... {repeated})");
    if reads.is_empty() {
        return Err(Error::Refused(format!(
            "{} repeats once per row, and no premise but the markup's names what it holds",
            written()
        )));
    }
    let subject = subject(head);
    let shared: BTreeSet<String> = reads
        .iter()
        .flat_map(names)
        .filter(|name| outside.contains(name))
        .collect();
    let subjects = subject.map(names).unwrap_or_default();
    if let Some(other) = shared.iter().find(|name| !subjects.contains(*name)) {
        return Err(Error::Unsupported(format!(
            "{} repeats over rows that read ?{other}, which the view reads outside the repeat \
             too: a view's rows are of its subject, {}, alone",
            written(),
            subject.map(ToString::to_string).unwrap_or_default()
        )));
    }
    if let Some(Syntax::Variable(name)) = subject {
        // The markup is the one member of the rest that names the hole.
        let hole = names(rows);
        let outer = rest.iter().any(|premise| {
            let read = names(premise);
            read.contains(name) && read.is_disjoint(&hole)
        });
        if !shared.contains(name) || !outer {
            return Err(Error::Unsupported(format!(
                "{} repeats over rows of ?{name}, and the view reads ?{name} only inside the \
                 repeat: a view is drawn for each ?{name} its premises outside the repeat read, \
                 with its rows or with none, so read it outside the repeat too, `(?{name} \
                 :domain/name _)`",
                written()
            )));
        }
    }
    let by = reads
        .iter()
        .filter_map(keyed)
        .find(|key| matches!(key, Syntax::Variable(name) if own.contains(name)))
        .unwrap_or_else(|| row.clone());
    let named = |name: &str| Syntax::Reference(name.to_string());
    Ok(Some(Syntax::Map(vec![
        (named("each"), Syntax::Tuple(reads)),
        (named("rest"), Syntax::Tuple(rest)),
        (named("markup"), repeated),
        (named("by"), by),
    ])))
}
