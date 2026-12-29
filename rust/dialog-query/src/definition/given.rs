//! The type a write says of a variable that a fact gives already.

use super::settle::{terms, terms_of};
use super::{Kind, Member, Premise, Term, Write, Written};
use std::collections::BTreeMap;

/// Takes the type off each variable of `writes` that the facts which must hold
/// give the same type. It says no more there: `(natural ?0)` written of a `?0`
/// that is read as a `natural` is `?0`. A variable that two facts give two
/// types keeps the one its write says.
pub(super) fn untyped(when: &mut [Member], writes: &mut [&mut Vec<Write>]) {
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
        let Written::Each(is) = &mut write.is else {
            continue;
        };
        terms_of(is, false, &mut |term, _| {
            if let Term::Variable { name, kind } = term
                && kind.is_some()
                && given.get(name.as_str()) == Some(&*kind)
            {
                *kind = None;
            }
        });
    }
}
