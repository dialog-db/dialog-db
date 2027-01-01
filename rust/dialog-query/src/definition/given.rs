//! What a part of a rule says that the rule says without it: the name of the
//! one cell a formula takes, how the write of a `distinct` is picked, that a
//! value is ranked by itself, and a gather that says what another one does.
//!
//! The type a write says stays, also where a fact gives its variable the same
//! one. It is what the rule concludes: a command is found by it, and two rules
//! that conclude one relation under two types are not two that say none.

use std::collections::BTreeSet;

use super::collected::{Steps, name_of};
use super::lower::one_taken;
use super::settle::{terms, terms_of_write};
use super::{
    Collected, Collection, Fold, Formula, Member, Pick, Premise, Shape, Term, Write, Written,
};
use crate::corpus::Value;
use dialog_corpus::Relation;

/// Takes each out of a rule of `when` and `writes`.
pub(super) fn once_said(when: &mut [Member], writes: &mut [&mut Vec<Write>]) {
    for member in when.iter_mut() {
        for premise in member.premises_mut() {
            if let Premise::Formula(formula) = premise {
                bare(formula);
            }
        }
    }
    picked(writes);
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

/// Leaves each gather of `when`, and of what it gathers, in it once: a count said
/// in a head and named by a condition is one count, under the name of the first.
pub(super) fn gathered_once(when: &mut Vec<Member>, writes: &mut [&mut Vec<Write>]) {
    for member in when.iter_mut() {
        if let Member::Holds(premise @ Premise::Collected(_)) = member {
            within(premise);
        }
    }
    for (again, first) in doubled(when) {
        for premise in when.iter_mut().flat_map(Member::premises_mut) {
            terms(premise, &mut |term, _| renamed(term, &again, &first));
        }
        for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
            terms_of_write(write, &mut |term| renamed(term, &again, &first));
        }
    }
}

/// [`gathered_once`], of what the gather `premise` gathers.
fn within(premise: &mut Premise) {
    let doubled = match premise {
        Premise::Collected(held) => {
            for member in &mut held.when {
                if let Member::Holds(inner @ Premise::Collected(_)) = member {
                    within(inner);
                }
            }
            doubled(&mut held.when)
        }
        _ => return,
    };
    for (again, first) in doubled {
        terms(premise, &mut |term, _| renamed(term, &again, &first));
    }
}

fn renamed(term: &mut Term, from: &str, to: &str) {
    if let Term::Variable { name, .. } = term
        && name == from
    {
        *name = to.to_string();
    }
}

/// Takes each gather out of `when` that another before it says too, and gives the
/// name of what each gave with that of what the other gives.
fn doubled(when: &mut Vec<Member>) -> Vec<(String, String)> {
    fn gather(member: &Member) -> Option<&Collected> {
        match member {
            Member::Holds(Premise::Collected(held)) => Some(held),
            _ => None,
        }
    }
    if when.iter().filter_map(gather).nth(1).is_none() {
        return Vec::new();
    }
    // A step is named by what it says, whatever its variables are called.
    let mut steps = Steps::of(when, &[]);
    let mut known: Vec<(Relation, Vec<Term>, String)> = Vec::new();
    let mut found = Vec::new();
    let mut gone = BTreeSet::new();
    for (at, held) in when.iter().enumerate() {
        let Some(held) = gather(held) else {
            continue;
        };
        // One that is no step is refused where the rule is lowered.
        let (Term::Variable { name, kind: None }, Ok(the)) = (&held.gives, steps.step(held)) else {
            continue;
        };
        match known
            .iter()
            .find(|(step, per, _)| (step, per) == (&the, &held.per))
        {
            Some((_, _, first)) => {
                found.push((name.clone(), first.clone()));
                gone.insert(at);
            }
            None => known.push((the, held.per.clone(), name.clone())),
        }
    }
    let mut at = 0;
    when.retain(|_| {
        at += 1;
        !gone.contains(&(at - 1))
    });
    found
}

/// Has each set of `writes` that a condition of `when` gathers picked in one way,
/// as [`picked`] has a `distinct`. Of a rule that deduces: one that asserts a
/// set puts it beside the others or in their place, as its star says.
pub(super) fn picked_once(when: &[Member], writes: &mut [Write]) {
    let sets: Vec<&Term> = when
        .iter()
        .filter_map(|member| match member {
            Member::Holds(Premise::Collected(held)) if held.into == Collection::Distinct => {
                Some(&held.gives)
            }
            _ => None,
        })
        .collect();
    for write in writes {
        if let Written::Each(Shape::Term(is)) = &write.is
            && let Some(name) = name_of(is)
            && sets.iter().any(|set| name_of(set) == Some(name))
        {
            write.pick = Pick::One;
        }
    }
}

/// Has each `distinct` of `writes` picked in one way, and a value ranked by
/// itself say so once.
fn picked(writes: &mut [&mut Vec<Write>]) {
    for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
        match &mut write.is {
            // It writes one set of each entity, whichever is said, and a
            // relation with no star says `claim-one`.
            Written::Fold(Fold::Distinct(_)) => write.pick = Pick::One,
            // `(max ?0 by ?0)` ranks each by itself, as `(max ?0)` does.
            Written::Fold(Fold::Pick { of, by, .. }) => {
                let itself = |by: &Term| {
                    matches!((of, by), (Term::Variable { name, .. }, Term::Variable { name: by, .. })
                        if name == by)
                };
                if by.as_ref().is_some_and(itself) {
                    *by = None;
                }
            }
            Written::Each(_) | Written::Fold(_) => {}
        }
    }
}
