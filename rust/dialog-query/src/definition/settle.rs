//! The parts of a definition that can be said in several ways, each said in
//! one. This comes before its variables are numbered, and rests on no name an
//! author chose.

use super::canonical::blanked;
use super::given::{gathered_once, once_said, picked_once};
use super::lower::given_by_name;
use super::once::once;
use super::tie::untied;
use super::write::{member, member_of_set, shape};
use super::{
    Collected, Comparison, Constraint, Definition, Fact, Fold, Formula, Gathered, Items, Layer,
    Member, Pick, Premise, Shape, Term, The, Write, WriteError, Written,
};
use crate::corpus::{Draft, Value};
use crate::formula::arguments::{Arguments, arguments};
use std::collections::BTreeSet;
use std::mem::swap;

/// `definition` with each of its parts said in one way, and each of its
/// premises once.
pub(super) fn settled(definition: &Definition) -> Result<Definition, WriteError> {
    let mut definition = definition.clone();
    let (when, mut writes) = match &mut definition {
        Definition::Deduce(rule) => {
            picked_once(&rule.when, &mut rule.assert);
            (&mut rule.when, vec![&mut rule.assert])
        }
        Definition::Induce(rule) => (&mut rule.when, vec![&mut rule.assert, &mut rule.retract]),
    };
    gathered_once(when, &mut writes);
    untied(when, &mut writes)?;
    once_said(when, &mut writes);
    for held in when.iter_mut() {
        for premise in held.premises_mut() {
            terms(premise, &mut |term, _| near(term));
        }
    }
    let mut written = BTreeSet::new();
    for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
        if let Written::Each(is) = &mut write.is {
            terms_of(is, false, &mut |term, _| near(term));
            ordered(is);
            settle(is);
        }
        if let Written::Fold(Fold::Pick {
            fits: Some(fits), ..
        }) = &mut write.is
        {
            terms_of(fits, false, &mut |term, _| near(term));
            ordered(fits);
        }
        // `distinct` writes every value it gathers, whichever is said.
        if let Written::Fold(Fold::Distinct(_)) = &write.is {
            write.pick = Pick::One;
        }
        names_of_write(write, &mut written);
    }
    for premise in when.iter_mut().flat_map(Member::premises_mut) {
        match premise {
            Premise::Fact(Fact { is, .. }) => ordered(is),
            Premise::Constraint(Constraint { left, right, .. }) => {
                ordered(left);
                ordered(right);
            }
            Premise::Formula(Formula { input, output, .. }) => {
                ordered(input);
                ordered(output);
            }
            Premise::Collected(held) => settle_collected(held)?,
            Premise::Typed(_) | Premise::Gathered(_) | Premise::Node { .. } => {}
        }
        settle_premise(premise)?;
        // One that asks for a cell and names it nowhere else is one that does
        // not ask, so each is held to all the cells while they are compared.
        if let Some((entries, cells)) = given(premise) {
            for cell in cells {
                let cell = Value::String(cell);
                if !entries.iter().any(|(held, _)| *held == cell) {
                    let blank = Shape::Term(Term::Blank { kind: None });
                    entries.push((cell, blank));
                }
            }
            entries.sort_by_cached_key(|(cell, _)| format!("{cell:?}"));
        }
    }
    gathered(when)?;
    once(when, &written)?;
    // Two facts of one `unless` may be one once their variables are `_`, and
    // what both named is then named once.
    while gathered(when)? {
        once(when, &written)?;
    }
    for premise in when.iter_mut().flat_map(Member::premises_mut) {
        if let Some((entries, _)) = given(premise) {
            entries.retain(|(_, held)| !matches!(held, Shape::Term(Term::Blank { kind: None })));
        }
    }
    // Which side of an `=` is first goes by which of its variables are left.
    for premise in when.iter_mut().flat_map(Member::premises_mut) {
        if let Premise::Collected(held) = premise {
            settle_collected(held)?;
        }
        settle_premise(premise)?;
    }
    if let Definition::Deduce(rule) = &mut definition {
        super::names::settle(&mut rule.names, &rule.assert);
    }
    Ok(definition)
}

/// Says each part of `held` in one way: its value and its premises, each once
/// and in one order.
fn settle_collected(held: &mut Collected) -> Result<(), WriteError> {
    ordered(&mut held.of);
    settle(&mut held.of);
    for premise in held.when.iter_mut().flat_map(Member::premises_mut) {
        match premise {
            Premise::Fact(Fact { is, .. }) => ordered(is),
            Premise::Constraint(Constraint { left, right, .. }) => {
                ordered(left);
                ordered(right);
            }
            Premise::Formula(formula) => {
                ordered(&mut formula.input);
                ordered(&mut formula.output);
            }
            Premise::Collected(inner) => settle_collected(inner)?,
            Premise::Typed(_) | Premise::Gathered(_) | Premise::Node { .. } => {}
        }
        // A cell asked for and named nowhere is one that is not asked for.
        if let Some((entries, _)) = given(premise) {
            entries.retain(|(_, held)| !matches!(held, Shape::Term(Term::Blank { kind: None })));
        }
        settle_premise(premise)?;
    }
    gathered(&mut held.when)?;
    let mut keyed = Vec::with_capacity(held.when.len());
    for one in held.when.drain(..) {
        let written = member(&one)?;
        let said = *written.clone().value()?.reference().as_bytes();
        keyed.push(((blanked(&written)?, said), one));
    }
    keyed.sort_by_key(|(key, _)| *key);
    keyed.dedup_by_key(|(key, _)| *key);
    held.when.extend(keyed.into_iter().map(|(_, one)| one));
    Ok(())
}

/// Puts the facts under one `unless` in one order, each once: that of what they
/// say of any variable, and then of the variables. Whether some stood twice.
fn gathered(when: &mut [Member]) -> Result<bool, WriteError> {
    let mut twice = false;
    for held in when.iter_mut() {
        let Member::Unless(facts) = held else {
            continue;
        };
        if facts.len() < 2 {
            continue;
        }
        let mut keyed = Vec::with_capacity(facts.len());
        for fact in facts.drain(..) {
            let said = |fact: Premise| -> Result<_, WriteError> {
                let said = member(&Member::Holds(fact))?.value()?;
                Ok(*said.reference().as_bytes())
            };
            let mut bare = fact.clone();
            terms(&mut bare, &mut |term, _| {
                if let Term::Variable { kind, .. } = term {
                    *term = Term::Blank { kind: kind.take() };
                }
            });
            keyed.push(((said(bare)?, said(fact.clone())?), fact));
        }
        keyed.sort_by_key(|(one, _)| *one);
        let all = keyed.len();
        keyed.dedup_by(|(one, _), (other, _)| one == other);
        twice |= keyed.len() < all;
        facts.extend(keyed.into_iter().map(|(_, fact)| fact));
    }
    Ok(twice)
}

/// What is asked of the cells of a formula, by their names.
type Asked = Vec<(Value, Shape)>;

/// What `premise` asks of the cells of a formula that gives several, and all it
/// gives.
fn given(premise: &mut Premise) -> Option<(&mut Asked, Vec<String>)> {
    let Premise::Formula(formula) = premise else {
        return None;
    };
    let cells = given_by_name(formula)?;
    match &mut formula.output {
        Shape::Record {
            entries,
            each: None,
            rest: None,
        } => Some((entries, cells)),
        _ => None,
    }
}

/// Says a number with a type as the one the type has for it. One that it has
/// none for is left for `write` to refuse.
fn near(term: &mut Term) {
    if let Term::Number { kind, value } = term
        && let Some(held) = kind.held(value)
    {
        *value = held;
    }
}

/// `each` of the terms of `premise`, and whether it stands in a set. The
/// variable a [`Gathered`] gathers into is not among them: it is a variable
/// however often it is named.
pub(super) fn terms(premise: &mut Premise, each: &mut dyn FnMut(&mut Term, bool)) {
    match premise {
        Premise::Fact(Fact {
            the,
            of,
            is,
            deduced,
            ..
        }) => {
            if let The::Entry { name, .. } = the {
                each(name, false);
            }
            each(of, false);
            terms_of(is, false, each);
            deduced.iter_mut().for_each(|term| each(term, false));
        }
        Premise::Constraint(Constraint { left, right, .. }) => {
            terms_of(left, false, each);
            terms_of(right, false, each);
        }
        Premise::Formula(Formula { input, output, .. }) => {
            terms_of(input, false, each);
            terms_of(output, false, each);
        }
        Premise::Typed(term) | Premise::Node { of: term, .. } => each(term, false),
        Premise::Gathered(Gathered { the, of, .. }) => {
            if let The::Entry { name, .. } = the {
                each(name, false);
            }
            each(of, false);
        }
        Premise::Collected(held) => {
            let Collected {
                of,
                per,
                order,
                when,
                gives,
                ..
            } = &mut **held;
            // What a gather names stays named: only its premises have a place
            // for `_`.
            each(gives, true);
            per.iter_mut()
                .chain(order)
                .for_each(|term| each(term, true));
            terms_of(of, true, each);
            for premise in when.iter_mut().flat_map(Member::premises_mut) {
                if let Premise::Fact(Fact { layer, .. }) | Premise::Gathered(Gathered { layer, .. }) =
                    premise
                    && let Layer::Variable(name) = layer
                {
                    let mut term = Term::Variable {
                        name: name.clone(),
                        kind: None,
                    };
                    each(&mut term, true);
                    *layer = match term {
                        Term::Variable { name, .. } => Layer::Variable(name),
                        _ => Layer::Unsaid,
                    };
                }
                terms(premise, each);
                if let Premise::Gathered(Gathered {
                    is: Fold::Count(of) | Fold::Distinct(of),
                    ..
                }) = premise
                {
                    each(of, true);
                }
            }
        }
    }
}

/// `each` of the terms of `shape`, which stands in a set where `inside`.
pub(super) fn terms_of(shape: &mut Shape, inside: bool, each: &mut dyn FnMut(&mut Term, bool)) {
    let rest = match shape {
        Shape::Term(term) => return each(term, inside),
        Shape::Optional(held) | Shape::Spread(held) => return terms_of(held, inside, each),
        Shape::Set(members) => {
            return members
                .iter_mut()
                .for_each(|held| terms_of(held, true, each));
        }
        Shape::Record {
            entries,
            each: any,
            rest,
        } => {
            for (_, held) in entries {
                terms_of(held, inside, each);
            }
            if let Some(any) = any {
                each(&mut any.0, inside);
                terms_of(&mut any.1, inside, each);
            }
            return rest
                .iter_mut()
                .for_each(|rest| terms_of(rest, inside, each));
        }
        Shape::Tuple(Items { first, rest }) | Shape::List(Items { first, rest }) => {
            for held in first {
                terms_of(held, inside, each);
            }
            rest
        }
    };
    rest.iter_mut().for_each(|term| each(term, inside));
}

/// Adds the names of the variables of `write` to `names`.
fn names_of_write(write: &mut Write, names: &mut BTreeSet<String>) {
    if let Layer::Variable(name) = &write.layer {
        names.insert(name.clone());
    }
    terms_of_write(write, &mut |term| {
        if let Term::Variable { name, .. } = term {
            names.insert(name.clone());
        }
    });
}

/// `each` of the terms of `write`.
pub(super) fn terms_of_write(write: &mut Write, each: &mut dyn FnMut(&mut Term)) {
    if let The::Entry { name, .. } = &mut write.the {
        each(name);
    }
    each(&mut write.of);
    match &mut write.is {
        Written::Each(is) => terms_of(is, false, &mut |term, _| each(term)),
        Written::Fold(Fold::Count(of) | Fold::Distinct(of)) => each(of),
        Written::Fold(Fold::List { of, by }) => {
            each(of);
            each(by);
        }
        Written::Fold(Fold::Pick { of, by, .. }) => {
            each(of);
            by.iter_mut().for_each(each);
        }
    }
}

/// Whether a variable stands anywhere in `shape`.
pub(super) fn names_a_variable(shape: &Shape) -> bool {
    let mut named = false;
    terms_of(&mut shape.clone(), false, &mut |term, _| {
        named |= matches!(term, Term::Variable { .. });
    });
    named
}

/// Puts the entries of each record of `shape` in the order of their keys, and
/// the members of each set in that of their references, each once, so that one
/// said twice is said in one way.
fn ordered(shape: &mut Shape) {
    match shape {
        Shape::Term(_) => {}
        Shape::Optional(held) | Shape::Spread(held) => ordered(held),
        Shape::Set(members) => {
            members.iter_mut().for_each(ordered);
            members.sort_by_cached_key(|held| {
                let held = member_of_set(held).and_then(|held| Ok(held.value()?));
                held.ok().map(|held| *held.reference().as_bytes())
            });
            members.dedup();
        }
        Shape::Record {
            entries,
            each,
            rest,
        } => {
            entries.iter_mut().for_each(|(_, held)| ordered(held));
            each.iter_mut().for_each(|each| ordered(&mut each.1));
            rest.iter_mut().for_each(|rest| ordered(rest));
            // As a value holds them, `1` and `1.0` being one key.
            if entries.len() < 2 {
                return;
            }
            entries.sort_by_cached_key(|(key, _)| {
                let key = Draft::Tuple(vec![Draft::Value(key.clone())]).value();
                key.ok().map(|key| *key.reference().as_bytes())
            });
        }
        Shape::Tuple(Items { first, .. }) | Shape::List(Items { first, .. }) => {
            first.iter_mut().for_each(ordered);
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
        Premise::Formula(Formula {
            name,
            input,
            output,
        }) => {
            // The list of a formula holds its two inputs and is no value.
            if let Some(Arguments::Listed(_)) = arguments(name)
                && let Shape::Tuple(Items { first, .. }) = input
            {
                first.iter_mut().for_each(settle);
                settle(output);
                return Ok(());
            }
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
        Premise::Typed(_) | Premise::Gathered(_) | Premise::Collected(_) | Premise::Node { .. } => {
        }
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
                let side = shape(side)?;
                Ok((blanked(&side)?, *side.value()?.reference().as_bytes()))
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

/// Makes a composite that has no variable in it a constant: `[1 2]` is
/// `'[1 2]`.
fn settle(shape: &mut Shape) {
    if matches!(shape, Shape::Term(_)) {
        return;
    }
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
        Shape::Optional(held) | Shape::Spread(held) => (vec![held.as_mut()], true),
        Shape::Set(members) => (members.iter_mut().collect(), false),
        Shape::Record {
            entries,
            each,
            rest,
        } => {
            let open = each.is_some() || rest.is_some();
            let mut parts: Vec<&mut Shape> = entries.iter_mut().map(|(_, held)| held).collect();
            parts.extend(each.iter_mut().map(|each| &mut each.1));
            // `... {?0 ?1}`: what stands in it, as it is no map of its own.
            parts.extend(rest.iter_mut().map(|rest| rest.as_mut()));
            (parts, open)
        }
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
        Shape::Set(_) => Some(Draft::Set(drafts.collect())),
        _ => Some(Draft::Tuple(drafts.collect())),
    }
}
