//! A value of several parts that a rule makes for what it concludes alone:
//! `(rule (deduce (?t :out/v ?w)) … (?w = [?b 1]))` is the rule that concludes
//! `[?b 1]`.
//!
//! One that a premise reads stays tied. A record written in a read may hold
//! more, and after `=` it is that record alone (`guide/src/model.md`), so the
//! two are two rules.

use std::collections::{BTreeMap, BTreeSet};

use super::{Closed, folds, list_bound, optional_fields, put, repeated};
use crate::phase::member;
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::select::is_empty_set;
use crate::syntax::Syntax;

/// `head` with each such value in the place of its variable, and `body`
/// without the `=` that makes it. A head that gathers keeps them: which rows it
/// gathers from is told by the variables it names.
pub(super) fn placed((mut head, mut body): Closed) -> Closed {
    let (mut folded, mut rows) = (Vec::new(), Vec::new());
    folds(&head, &mut folded);
    repeated(&head, &mut rows);
    if !folded.is_empty() || !rows.is_empty() {
        return (head, body);
    }
    // What may be missing is said of a variable where it is read.
    let mut optional = Vec::new();
    for (_, premise) in &body {
        optional_fields(premise, &mut optional);
        marked(premise, &mut optional);
    }
    let optional: BTreeSet<String> = optional.into_iter().map(|(name, _)| name).collect();
    // One value may hold another, which only what is concluded then names.
    while let Some((at, name, made)) = body.iter().enumerate().find_map(|(at, (_, premise))| {
        let (name, made) = list_bound(premise)?;
        let mut held = Vec::new();
        made.variables(&mut held);
        let named_by_another = body.iter().enumerate().any(|(other, (_, premise))| {
            let mut named = Vec::new();
            premise.variables(&mut named);
            other != at && named.iter().any(|named| named == name)
        });
        let takes = is_plain(made)
            && !named_by_another
            && !held
                .iter()
                .any(|held| held == name || optional.contains(held))
            && concludes(&head, name);
        takes.then(|| (at, name.to_string(), made.clone()))
    }) {
        head = put(&head, &BTreeMap::from([(name, made)]), true);
        body.remove(at);
    }
    (head, body)
}

/// Into `found`, each variable `tree` says may be missing, `(option ?v)`.
fn marked(tree: &Syntax, found: &mut Vec<(String, String)>) {
    if let Some(Syntax::Variable(name)) = crate::phase::option(tree) {
        found.push((name.clone(), String::new()));
    }
    match tree {
        Syntax::Application(operator, operand) => {
            marked(operator, found);
            operand.items.iter().for_each(|part| marked(part, found));
            (operand.terms.values()).for_each(|part| marked(part, found));
        }
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            marked(key, found);
            marked(value, found);
        }),
        Syntax::Tuple(items) => items.iter().for_each(|item| marked(item, found)),
        _ => {}
    }
}

/// Whether `made` says the same after `=` and in a conclusion: constants,
/// symbols and variables, in lists, sets, records and forms. A blank, `...`
/// and a word applied, `(option ?v)`, say something of the place they are in.
fn is_plain(made: &Syntax) -> bool {
    match made {
        Syntax::Variable(_) | Syntax::Constant(_) => true,
        Syntax::Tuple(items) => items.iter().all(is_plain),
        _ if is_empty_set(made) => true,
        Syntax::Map(entries) => entries.iter().all(|(key, value)| {
            let of_a_set = matches!(key, Syntax::Reference(name) if name.is_empty());
            let of_a_record = matches!(key, Syntax::Constant(_)) || member(key).is_some();
            (of_a_set || of_a_record) && is_plain(value)
        }),
        Syntax::Application(_, operand) => match made.applies() {
            Some(QUOTE) => true,
            Some(QUASIQUOTE) => operand.items.iter().all(is_plain_form),
            _ => false,
        },
        _ => false,
    }
}

/// [`is_plain`] of a form after a backtick, or of a part of one.
fn is_plain_form(form: &Syntax) -> bool {
    match form {
        Syntax::Variable(_) | Syntax::Constant(_) => true,
        Syntax::Reference(name) => name != "...",
        Syntax::Tuple(items) => items.iter().all(is_plain_form),
        _ if is_empty_set(form) => true,
        Syntax::Map(entries) => entries
            .iter()
            .all(|(key, value)| is_plain_form(key) && is_plain_form(value)),
        Syntax::Application(operator, operand) => {
            form.applies() != Some("option")
                && is_plain_form(operator)
                && operand.items.iter().all(is_plain_form)
                && operand.terms.values().all(is_plain_form)
        }
        _ => false,
    }
}

/// Whether `head` names `name`, and only where a value it concludes or writes
/// stands.
fn concludes(head: &Syntax, name: &str) -> bool {
    let mut named = Vec::new();
    head.variables(&mut named);
    let mut values = Vec::new();
    concluded(head, &mut values);
    let all = named.iter().filter(|named| *named == name).count();
    all > 0 && all == values.iter().filter(|value| **value == name).count()
}

/// Into `found`, each variable of `head` in the place of a value it concludes
/// or writes, or of a part of one. A `retract` names what is stored, and the
/// markup of a view is put in its place by the view (`super::super::view`).
fn concluded<'a>(head: &'a Syntax, found: &mut Vec<&'a str>) {
    let sets = |label: Option<&str>| label == Some("assert");
    match head {
        Syntax::Application(_, operand) => match head.applies() {
            Some("deduce" | "assert" | "induce") => {
                operand.items.iter().for_each(|part| concluded(part, found));
                (operand.terms.iter())
                    .filter(|(label, _)| sets(Some(label)))
                    .for_each(|(_, part)| concluded(part, found));
            }
            Some(_) => {}
            // A fact: its relations and a value after each.
            None => (operand.items.iter()).for_each(|part| values(part, found)),
        },
        Syntax::Map(entries) => entries
            .iter()
            .filter(|(key, _)| {
                sets(key.as_label()) || matches!(key, Syntax::Reference(name) if name.is_empty())
            })
            .for_each(|(_, part)| concluded(part, found)),
        Syntax::Tuple(parts) => parts.iter().for_each(|part| concluded(part, found)),
        _ => {}
    }
}

/// Into `found`, each variable that is `value` or a part of it.
fn values<'a>(value: &'a Syntax, found: &mut Vec<&'a str>) {
    match value {
        Syntax::Variable(name) => found.push(name),
        Syntax::Tuple(items) => items.iter().for_each(|item| values(item, found)),
        Syntax::Map(entries) => entries
            .iter()
            .filter(|(key, _)| member(key) != Some("html"))
            .for_each(|(_, held)| values(held, found)),
        _ => {}
    }
}
