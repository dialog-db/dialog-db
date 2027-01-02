//! What `(option …)` marks: a variable that may be missing.
//!
//! A constant is never missing, so `(option "ad")` says nothing that `"ad"`
//! does not, and an author who writes it meant something else. It is refused
//! where a text writes it ([`constants`]): in a premise, in what a rule
//! concludes, stores, takes back or sends, in a list or a record there, and in
//! what a rule about syntax gives.
//!
//! It is asked of the text alone. A rule about syntax that gives `(option ?v)`
//! gives `(option "ad")` for a use that says `"ad"`, and what is stored may
//! hold it from an earlier release or a peer: there it is the constant.
//!
//! A part of a form that only a rule or a view reads is not asked, `(app/ad
//! (option 1))` and what `view/html` draws, and neither are a form as data,
//! `'(option 1)`, the pattern of a rule about syntax, and what a page holds
//! under `:html`.

use super::{is_data, member, option, recorded, typed_number};
use crate::Error;
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

/// The words whose parts are facts, or forms that hold some.
const HOLDS_FACTS: [&str; 9] = [
    "rule", "query", "deduce", "deduce*", "induce", "assert", "retract", "select", "unless",
];

/// The refusal of each constant that `form`, one of a text, marks as one that
/// may be missing, at the way to the mark.
pub(crate) fn constants(form: &Syntax) -> Vec<super::Refusal> {
    let mut found = Vec::new();
    inside(form, &mut Path::new(), &mut found);
    found
}

/// Whether `held`, what a mark holds, says one value, whatever a row binds. A
/// bare name, `(option text)`, is no value: it is refused as one everywhere.
pub(crate) fn is_constant(held: &Syntax) -> bool {
    match held {
        Syntax::Constant(_) => true,
        Syntax::Tuple(items) => items.iter().all(is_constant),
        Syntax::Map(entries) => entries.iter().all(|(_, value)| is_constant(value)),
        _ if held.applies() == Some(QUOTE) => true,
        _ if held.applies() == Some(QUASIQUOTE) => !names_any(held),
        // One typed by its number type, `(integer 4)`.
        _ => typed_number(held).is_some(),
    }
}

/// Whether a variable or a blank stands anywhere in `node`.
fn names_any(node: &Syntax) -> bool {
    matches!(node, Syntax::Variable(_) | Syntax::Blank)
        || super::expand::children(node)
            .into_iter()
            .any(|(_, part)| names_any(part))
}

/// [`constants`] of `form`, at the way `at`, where a form or a fact stands.
fn inside(form: &Syntax, at: &mut Path, found: &mut Vec<super::Refusal>) {
    match form {
        // The way to a part is the same without what is said of the form.
        Syntax::Said(form, _) => inside(form, at, found),
        _ if is_data(form) => {}
        Syntax::Map(_) => each(form, at, found, inside),
        Syntax::Application(_, operand) => match form.applies() {
            Some(word) if HOLDS_FACTS.contains(&word) => each(form, at, found, inside),
            Some(_) => {}
            None => {
                each(form, at, found, value);
                let gives = operand.items.first().is_some_and(is_expansion);
                if let Some(template) = operand.items.get(1).filter(|_| gives)
                    && let Some(given) = super::wrapped(template, QUASIQUOTE)
                {
                    let way = [Segment::Item(1), Segment::Item(0)];
                    at.extend(way);
                    inside(given, at, found);
                    at.truncate(at.len() - 2);
                }
            }
        },
        _ => {}
    }
}

/// [`constants`] of `node`, at the way `at`, where a value stands.
fn value(node: &Syntax, at: &mut Path, found: &mut Vec<super::Refusal>) {
    if let Some(held) = option(node).filter(|held| is_constant(held)) {
        let error = Error::MarksConstant(node.to_string(), held.to_string());
        found.push((at.clone(), error));
        return;
    }
    match node {
        _ if is_data(node) => {}
        // `({:a text :b (option natural)} ?r)`: a type, which says of a member
        // that it may be missing, and the variable it is of.
        _ if recorded(node).is_some() => {}
        // A call of a rule about syntax, whose parts are what it takes.
        Syntax::Application(..) if node.applies().is_some_and(|word| word.contains('/')) => {}
        Syntax::Application(..) | Syntax::Tuple(_) | Syntax::Map(_) => each(node, at, found, value),
        _ => {}
    }
}

/// `read` of each part of `node`, but of what a page holds.
fn each(
    node: &Syntax,
    at: &mut Path,
    found: &mut Vec<super::Refusal>,
    read: fn(&Syntax, &mut Path, &mut Vec<super::Refusal>),
) {
    let page = |nth: usize| match node {
        Syntax::Map(entries) => entries
            .get(nth)
            .is_some_and(|(key, _)| member(key) == Some(super::optional::PAGE)),
        _ => false,
    };
    for (segment, part) in super::expand::children(node) {
        match &segment {
            Segment::Value(nth) if page(*nth) => continue,
            Segment::Term(name) if name == super::optional::PAGE => continue,
            _ => {}
        }
        at.push(segment);
        read(part, at, found);
        at.pop();
    }
}

/// Whether `relation` is the one a rule about syntax gives a form by.
fn is_expansion(relation: &Syntax) -> bool {
    relation.as_label().is_some_and(|name| {
        let name = name.strip_prefix("dialog/").unwrap_or(name);
        name.trim_end_matches('*') == "syntax-expansion"
    })
}
