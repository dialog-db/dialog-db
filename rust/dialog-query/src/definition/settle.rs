//! The parts of a definition that can be said in several ways, each said in
//! one. This comes before its variables are numbered, and rests on no name an
//! author chose.

use super::canonical::blanked;
use super::tie::untied;
use super::write::{member, shape};
use super::{
    Comparison, Constraint, Definition, Fact, Fold, Formula, Items, Layer, Member, Pick, Premise,
    Shape, Term, The, Write, WriteError, Written,
};
use crate::corpus::Draft;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::swap;

/// `definition` with each of its parts said in one way, and each of its
/// premises once. A premise that is said twice can hold the only two uses of a
/// variable, and one that is blanked can be another said again, so the two go
/// on until nothing is left to do.
pub(super) fn settled(definition: &Definition) -> Result<Definition, WriteError> {
    let mut definition = definition.clone();
    let (when, mut writes) = match &mut definition {
        Definition::Deduce(rule) => (&mut rule.when, vec![&mut rule.assert]),
        Definition::Induce(rule) => (&mut rule.when, vec![&mut rule.assert, &mut rule.retract]),
    };
    for held in when.iter_mut() {
        if let Premise::Fact(fact) = premise_of(held) {
            opened(&mut fact.is, false);
        }
    }
    untied(when, &mut writes)?;
    let mut written = BTreeSet::new();
    for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
        if let Written::Each(is) = &mut write.is {
            settle(is);
        }
        names_of_write(write, &mut written);
    }
    loop {
        let mut said = BTreeSet::new();
        let mut kept = Vec::new();
        for mut held in when.drain(..) {
            settle_premise(premise_of(&mut held))?;
            if said.insert(*member(&held)?.value()?.reference().as_bytes()) {
                kept.push(held);
            }
        }
        *when = kept;
        let mut uses: BTreeMap<String, usize> = BTreeMap::new();
        for held in when.iter_mut() {
            let premise = premise_of(held);
            if let Premise::Fact(Fact { layer, .. }) = premise
                && let Layer::Variable(name) = layer
            {
                *uses.entry(name.clone()).or_default() += 1;
            }
            terms(premise, &mut |term| {
                if let Term::Variable { name, .. } = term {
                    *uses.entry(name.clone()).or_default() += 1;
                }
            });
        }
        let once = |name: &String| uses.get(name) == Some(&1) && !written.contains(name);
        let mut blanked = false;
        for held in when.iter_mut() {
            let holds = matches!(held, Member::Holds(_));
            let premise = premise_of(held);
            if let Premise::Fact(Fact { layer, pick, .. }) = premise
                && matches!(layer, Layer::Variable(name) if once(name))
                // This one is asked for in each layer, and with `_` in all of
                // them together. Under `unless` the two say the same.
                && !(holds && *pick != Pick::Many)
            {
                *layer = Layer::Unsaid;
                blanked = true;
            }
            terms(premise, &mut |term| {
                if let Term::Variable { name, kind } = term
                    && once(name)
                {
                    *term = Term::Blank { kind: kind.take() };
                    blanked = true;
                }
            });
        }
        if !blanked {
            return Ok(definition);
        }
    }
}

pub(super) fn premise_of(member: &mut Member) -> &mut Premise {
    let (Member::Holds(premise) | Member::Unless(premise)) = member;
    premise
}

/// `each` of the terms of `premise`.
pub(super) fn terms(premise: &mut Premise, each: &mut dyn FnMut(&mut Term)) {
    match premise {
        Premise::Fact(Fact {
            the,
            of,
            is,
            deduced,
            ..
        }) => {
            if let The::Entry { name, .. } = the {
                each(name);
            }
            each(of);
            terms_of(is, each);
            deduced.iter_mut().for_each(each);
        }
        Premise::Constraint(Constraint { left, right, .. }) => {
            terms_of(left, each);
            terms_of(right, each);
        }
        Premise::Formula(Formula { input, output, .. }) => {
            terms_of(input, each);
            terms_of(output, each);
        }
        Premise::Typed(term) => each(term),
    }
}

pub(super) fn terms_of(shape: &mut Shape, each: &mut dyn FnMut(&mut Term)) {
    let rest = match shape {
        Shape::Term(term) => return each(term),
        Shape::Optional(held) => return terms_of(held, each),
        Shape::Record { entries, rest } => {
            for (_, held) in entries {
                terms_of(held, each);
            }
            rest
        }
        Shape::Tuple(Items { first, rest }) | Shape::List(Items { first, rest }) => {
            for held in first {
                terms_of(held, each);
            }
            rest
        }
    };
    rest.iter_mut().for_each(each);
}

/// Adds the names of the variables of `write` to `names`.
fn names_of_write(write: &mut Write, names: &mut BTreeSet<String>) {
    if let Layer::Variable(name) = &write.layer {
        names.insert(name.clone());
    }
    let mut each = |term: &mut Term| {
        if let Term::Variable { name, .. } = term {
            names.insert(name.clone());
        }
    };
    if let The::Entry { name, .. } = &mut write.the {
        each(name);
    }
    each(&mut write.of);
    match &mut write.is {
        Written::Each(is) => terms_of(is, &mut each),
        Written::Fold(Fold::Count(of) | Fold::Distinct(of)) => each(of),
        Written::Fold(Fold::List { of, by }) => {
            each(of);
            each(by);
        }
    }
}

fn settle_premise(premise: &mut Premise) -> Result<(), WriteError> {
    match premise {
        Premise::Fact(Fact { is, deduced, .. }) => {
            settle(is);
            // Either is what a read takes that does not ask.
            if matches!(deduced, Some(Term::Blank { .. })) {
                *deduced = None;
            }
        }
        Premise::Constraint(constraint) => {
            settle(&mut constraint.left);
            settle(&mut constraint.right);
            direct(constraint)?;
        }
        Premise::Formula(Formula { input, output, .. }) => {
            // The record of a formula names its several inputs, which one
            // input that is a map does not.
            for side in [input, output] {
                match side {
                    Shape::Record { entries, .. } => {
                        entries.iter_mut().for_each(|(_, held)| settle(held));
                    }
                    side => settle(side),
                }
            }
        }
        Premise::Typed(_) => {}
    }
    Ok(())
}

/// Gives a comparison one direction. A constant stands after what is no
/// constant. Else `>` and `>=` are written as `<` and `<=`, and of the sides
/// of `=` the one with the lesser reference is first, each variable being `?`.
/// Where these are the same the numbers of the variables decide.
fn direct(constraint: &mut Constraint) -> Result<(), WriteError> {
    let turned = match constraint.is {
        Comparison::Equal => Comparison::Equal,
        Comparison::Less => Comparison::Greater,
        Comparison::LessOrEqual => Comparison::GreaterOrEqual,
        Comparison::Greater => Comparison::Less,
        Comparison::GreaterOrEqual => Comparison::LessOrEqual,
        Comparison::StartsWith => return Ok(()),
    };
    let constant =
        |side: &Shape| matches!(side, Shape::Term(Term::Constant(_) | Term::Number { .. }));
    let (left, right) = (constant(&constraint.left), constant(&constraint.right));
    let turns = match constraint.is {
        _ if left != right => left,
        Comparison::Equal => {
            // Where only the names tell the sides apart, they put them in some
            // order, so that a premise said both ways is said twice.
            let key = |side: &Shape| -> Result<_, WriteError> {
                let side = shape(side)?.value()?;
                Ok((blanked(&side)?, *side.reference().as_bytes()))
            };
            key(&constraint.right)? < key(&constraint.left)?
        }
        is => matches!(is, Comparison::Greater | Comparison::GreaterOrEqual),
    };
    if turns {
        swap(&mut constraint.left, &mut constraint.right);
        constraint.is = turned;
    }
    Ok(())
}

/// Says `... _` in each record of `shape`, which a fact is read through, that
/// says no rest: a read takes a record that holds more, where a constant is
/// the record it is. Whether `shape` is a constant. In a list, `listed`, what
/// has no variable in it is one, since it is written as the data it is.
fn opened(shape: &mut Shape, listed: bool) -> bool {
    // Each is to be opened, so none is left out once one is no constant.
    let all = |held: &mut dyn Iterator<Item = &mut Shape>, listed| {
        let mut constant = true;
        for held in held {
            constant &= opened(held, listed);
        }
        constant
    };
    match shape {
        Shape::Term(term) => matches!(term, Term::Constant(_)),
        Shape::Optional(held) => {
            opened(held, listed);
            false
        }
        Shape::Tuple(Items { first, rest }) => all(&mut first.iter_mut(), listed) && rest.is_none(),
        Shape::List(Items { first, rest }) => all(&mut first.iter_mut(), true) && rest.is_none(),
        Shape::Record { entries, rest } => {
            let constant = all(&mut entries.iter_mut().map(|(_, held)| held), listed);
            if rest.is_none() && !(listed && constant) {
                *rest = Some(Term::Blank { kind: None });
            }
            rest.is_none()
        }
    }
}

/// Makes a composite that has no variable in it a constant: `[1 2]` is
/// `'[1 2]`.
fn settle(shape: &mut Shape) {
    if let Some(constant) = settled_parts(shape)
        // One that cannot be made is left for `write` to refuse.
        && let Ok(held) = constant.value()
    {
        *shape = Shape::Term(Term::Constant(held));
    }
}

/// What `shape` is where it has no variable in it. Where it has one, the
/// parts of it that have none are made constants. So each part is made once.
fn settled_parts(shape: &mut Shape) -> Option<Draft> {
    let (parts, open): (Vec<&mut Shape>, bool) = match shape {
        Shape::Term(Term::Constant(value)) => return Some(Draft::Value(value.clone())),
        Shape::Term(_) => return None,
        Shape::Optional(held) => (vec![held.as_mut()], true),
        Shape::Record { entries, rest } => (
            entries.iter_mut().map(|(_, held)| held).collect(),
            rest.is_some(),
        ),
        Shape::Tuple(items) | Shape::List(items) => {
            (items.first.iter_mut().collect(), items.rest.is_some())
        }
    };
    let (parts, drafts): (Vec<_>, Vec<_>) = parts
        .into_iter()
        .map(|part| {
            let draft = settled_parts(part);
            (part, draft)
        })
        .unzip();
    if open || drafts.iter().any(Option::is_none) {
        for (part, draft) in parts.into_iter().zip(drafts) {
            if let Some(Ok(held)) = draft.map(|draft| draft.value()) {
                *part = Shape::Term(Term::Constant(held));
            }
        }
        return None;
    }
    let drafts = drafts.into_iter().flatten();
    match shape {
        Shape::Record { entries, .. } => {
            let keys = entries.iter().map(|(key, _)| key.clone());
            Some(Draft::Map(keys.zip(drafts).collect()))
        }
        Shape::List(_) => Some(Draft::List(drafts.collect())),
        _ => Some(Draft::Tuple(drafts.collect())),
    }
}
