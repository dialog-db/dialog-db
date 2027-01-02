//! A backtick before a record or a tuple a premise reads by says nothing that
//! the record or the tuple does not.
//!
//! A backtick makes a form of parentheses and of a bare name, which are no
//! value without one. A record and a tuple are values as they stand, so in
//! `` (?item :item/info `{:a ?a}) `` it is the record `{:a ?a}`, read as that is
//! where it stands: it takes a stored record that holds more, and `...` alone
//! says anything of the other entries. What is in it is still after a
//! backtick, each part by itself: `` `{:a foo/bar :b (f ?x)} `` is
//! `` {:a `foo/bar :b `(f ?x)} ``.
//!
//! A record inside parentheses is a part of that form, and a pattern of a form
//! accounts for all of it: `` `(app/buy {:item ?item}) `` takes no use that
//! says another key.
//!
//! This is of what is read alone. A side of `=`, a head and a write are the
//! record they say and no more, with a backtick and without. In a rule written as
//! it is stored, `(:memory claim-one {…})`, a record after a backtick is all of the
//! stored one: that is how a rule that was stored so is said. And it is of a text
//! alone: a stored rule says of each record whether it takes more.

use super::{fact_parts, formula_parts, is_fact, wrapped};
use crate::pattern::{REST, rest, rest_of};
use crate::primitive::QUASIQUOTE;
use crate::syntax::Syntax;
use dialog_corpus::Value;

/// `premise` with each record and each tuple it reads by after a backtick
/// written without it. `None` where it has none, as nearly every premise.
pub(crate) fn premise(premise: &Syntax) -> Option<Syntax> {
    if !marks(premise) || is_primitive(premise) {
        return None;
    }
    let mut premise = premise.clone();
    read(&mut premise);
    Some(premise)
}

/// Whether `premise` is a read as a rule is stored, `(:memory claim-one {…})`,
/// where a record after a backtick is all of the stored one unless it says
/// `...`.
pub(crate) fn is_primitive(premise: &Syntax) -> bool {
    matches!(super::primitive::Fact::read(premise), Ok(Some(_)))
}

/// Whether a backtick stands anywhere in `tree`.
fn marks(tree: &Syntax) -> bool {
    tree.applies() == Some(QUASIQUOTE)
        || super::expand::children(tree)
            .into_iter()
            .any(|(_, part)| marks(part))
}

fn read(premise: &mut Syntax) {
    let negates = premise.applies() == Some("unless");
    let fact = is_fact(premise) && !asks_for_a_form(premise);
    // The record a formula gives is read as one of a fact is, but for the
    // sides of `=`.
    let gives = !fact && formula_parts(premise).is_some_and(|(_, name, _)| name != "=");
    let Syntax::Application(_, operand) = premise else {
        return;
    };
    let parts = operand.items.iter_mut().chain(operand.terms.values_mut());
    if negates {
        parts.for_each(read);
    } else if fact || gives {
        parts.for_each(|part| *part = value(part));
    }
}

/// Whether `premise` finds what is stored by the form of it, `` (?def :syntax
/// `(rule … ... _)) ``, and not by a value.
fn asks_for_a_form(premise: &Syntax) -> bool {
    fact_parts(premise).is_some_and(|(_, relation, _)| {
        (relation.as_label()).is_some_and(|name| name.starts_with(crate::supplied::SYNTAX))
    })
}

/// `written`, a value a premise reads by, with no backtick before a record or a
/// tuple in it.
fn value(written: &Syntax) -> Syntax {
    if let Some(held) = wrapped(written, QUASIQUOTE) {
        return match held {
            Syntax::Map(_) | Syntax::Tuple(_) if !has_other_key(held) => bare(held),
            // A key that is no name is one after a backtick alone.
            Syntax::Map(_) | Syntax::Tuple(_) => super::apply(QUASIQUOTE, vec![open(held)]),
            _ => written.clone(),
        };
    }
    match written {
        Syntax::Map(entries) => Syntax::Map(each(entries, value)),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(value).collect()),
        run => match rest_of(run) {
            Some(taken) => rest(value(taken)),
            None => written.clone(),
        },
    }
}

/// `part`, which stands after a backtick, as it is written without one around
/// it.
fn bare(part: &Syntax) -> Syntax {
    match part {
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) => part.clone(),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(bare).collect()),
        Syntax::Map(entries) if !crate::select::is_set(part) => Syntax::Map(
            (entries.iter())
                .map(|(key, held)| {
                    // `(option ?x)` under a key marks an entry that may be
                    // missing, after a backtick too.
                    let marks = super::option(held).is_some() && crate::compile::says_more(held);
                    let held = match marks {
                        true => held.clone(),
                        false => bare(held),
                    };
                    (key.clone(), held)
                })
                .collect(),
        ),
        run => match rest_of(run) {
            Some(taken) => rest(bare(taken)),
            None => super::apply(QUASIQUOTE, vec![part.clone()]),
        },
    }
}

/// `part`, which stands after a backtick, with `... _` in each record of it that
/// says no rest, outside any parentheses.
fn open(part: &Syntax) -> Syntax {
    match part {
        Syntax::Map(entries) if !crate::select::is_set(part) => {
            let mut entries = each(entries, open);
            let dots = |key: &Syntax| matches!(key, Syntax::Reference(name) if name == REST);
            if !entries.iter().any(|(key, _)| dots(key)) {
                entries.push((Syntax::Reference(REST.into()), Syntax::Blank));
            }
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(open).collect()),
        run => match rest_of(run) {
            Some(taken) => rest(open(taken)),
            None => part.clone(),
        },
    }
}

fn each(entries: &[(Syntax, Syntax)], of: fn(&Syntax) -> Syntax) -> Vec<(Syntax, Syntax)> {
    (entries.iter())
        .map(|(key, held)| (key.clone(), of(held)))
        .collect()
}

/// Whether a record in `part`, outside any parentheses, has a key that is no
/// name and no text, `{1 ?x}`.
fn has_other_key(part: &Syntax) -> bool {
    match part {
        Syntax::Map(entries) if !crate::select::is_set(part) => {
            entries.iter().any(|(key, held)| {
                let text = matches!(key, Syntax::Constant(Value::String(_)));
                let value = matches!(key, Syntax::Constant(_)) && key.as_label().is_none();
                (value && !text) || has_other_key(held)
            })
        }
        Syntax::Tuple(items) => items.iter().any(has_other_key),
        run => rest_of(run).is_some_and(has_other_key),
    }
}
