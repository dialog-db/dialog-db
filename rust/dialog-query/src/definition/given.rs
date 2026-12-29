//! What a part of a rule says that the rule says without it: the type a write
//! has for a variable that a fact gives already, the name of the one cell a
//! formula takes, how the write of a `distinct` is picked, and that a value is
//! ranked by itself.

use super::lower::one_taken;
use super::settle::{terms, terms_of};
use super::{Fold, Formula, Kind, Member, Pick, Premise, Shape, Term, Write, Written};
use crate::corpus::Value;
use std::collections::BTreeMap;

/// Takes each out of a rule of `when` and `writes`, which is an `effect` or a
/// deduction.
pub(super) fn once_said(when: &mut [Member], writes: &mut [&mut Vec<Write>], effect: bool) {
    for member in when.iter_mut() {
        for premise in member.premises_mut() {
            if let Premise::Formula(formula) = premise {
                bare(formula);
            }
        }
    }
    untyped(when, writes, effect);
}

/// Takes the one input of `formula` out of the record that names its cell:
/// `({:value ?0} dialog/text-from ?1)` is `(?0 dialog/text-from ?1)`. One under
/// the name of another cell stays, for what lowers it to refuse.
fn bare(formula: &mut Formula) {
    let Shape::Record {
        entries,
        each: None,
        rest: None,
    } = &formula.input
    else {
        return;
    };
    let [(Value::String(cell), held)] = entries.as_slice() else {
        return;
    };
    // One that holds the cell again would be read as the record of the cells.
    let again = |held: &Shape| {
        matches!(held, Shape::Record { entries, each: None, rest: None }
            if matches!(entries.as_slice(), [(Value::String(key), _)] if key == cell))
    };
    if !again(held) && one_taken(formula).as_ref() == Some(cell) {
        formula.input = held.clone();
    }
}

/// Has each `distinct` of `writes` picked in one way, and a value ranked by
/// itself say so once. Takes the type off each variable of `writes` that the
/// facts which must hold give the same type. It says no more there:
/// `(natural ?0)` written of a `?0` that is read as a `natural` is `?0`. A
/// variable that two facts give two types keeps the one its write says.
///
/// An effect's write keeps a type of numbers, given or not. It is what the
/// write reads its relation through: a retraction of `(integer 4)` finds a
/// stored `4.3`, and one of `4` does not.
fn untyped(when: &mut [Member], writes: &mut [&mut Vec<Write>], effect: bool) {
    let mut given: BTreeMap<String, Option<Kind>> = BTreeMap::new();
    for member in when {
        let Member::Holds(premise @ Premise::Fact(_)) = member else {
            continue;
        };
        terms(premise, &mut |term, _| {
            if let Term::Variable {
                name,
                kind: Some(kind),
            } = term
            {
                let held = given.entry(name.clone());
                let held = held.or_insert_with(|| Some(kind.clone()));
                if held.as_ref() != Some(kind) {
                    *held = None;
                }
            }
        });
    }
    for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
        let is = match &mut write.is {
            Written::Each(is) => is,
            // It writes one set of each entity, whichever is said, and a
            // relation with no star says `claim-one`.
            Written::Fold(Fold::Distinct(_)) => {
                write.pick = Pick::One;
                continue;
            }
            // `(max ?0 by ?0)` ranks each by itself, as `(max ?0)` does.
            Written::Fold(Fold::Pick { of, by, .. }) => {
                let itself = |by: &Term| {
                    matches!((of, by), (Term::Variable { name, .. }, Term::Variable { name: by, .. })
                        if name == by)
                };
                if by.as_ref().is_some_and(itself) {
                    *by = None;
                }
                continue;
            }
            Written::Fold(_) => continue,
        };
        terms_of(is, false, &mut |term, _| {
            if let Term::Variable { name, kind } = term
                && let Some(said) = kind
                && !(effect && matches!(said, Kind::Type(said) if said.is_number()))
                && given.get(name.as_str()) == Some(&*kind)
            {
                *kind = None;
            }
        });
    }
}
