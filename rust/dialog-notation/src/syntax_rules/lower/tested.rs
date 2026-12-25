//! What a rule about syntax asks of one part of a form beside its
//! pattern: `(keyword ?k)`, `(integer ?n)`, `(list ?x)`, each alone or
//! under `unless`.
//!
//! What a variable of a pattern holds is syntax, a tree, and not the
//! value a constant of the tree writes, so a type test read as any other
//! rule reads one holds of no part at all. The driver has the form, so
//! it says of each part of it which of the tests the rules ask hold,
//! and a test is a read of that: `(?form :syntax-form/is-keyword* ?k)`.
//! Both ways of evaluating the rules read the same facts.
//!
//! A test of a variable that is no part a pattern took, or a member of a
//! run it took, is left as it was written: its value may be any value a
//! fact holds.

use dialog_query::type_system::Type;

use super::*;
use crate::phase::expand::{SHAPES, is_shaped};

/// What the relation of a test is called before the test's word.
const IS: &str = "syntax-form/is-";

/// The relation the parts of a form that are what `kind` says are kept
/// under.
fn relation(kind: &str) -> String {
    format!("{IS}{kind}*")
}

/// The attribute the parts of a form that are what `kind` says are kept
/// under.
pub(in crate::syntax_rules) fn attribute(kind: &str) -> String {
    format!("syntax.form/is-{kind}")
}

/// The claim of the relation [`attribute`] is of.
pub(in crate::syntax_rules) fn claim(kind: &str) -> String {
    format!("(claim (:{} any) :{})", relation(kind), attribute(kind))
}

/// Whether `part` is what `kind` says: one of the kinds of node
/// ([`SHAPES`]), or a type, of which the part is a constant. A type
/// takes the constants a premise typed by it takes, so a number is what
/// it is read as.
pub(in crate::syntax_rules) fn holds(kind: &str, part: &Syntax) -> bool {
    if SHAPES.contains(&kind) {
        return is_shaped(kind, part);
    }
    let Syntax::Constant(value) = part else {
        return false;
    };
    serde_json::from_value::<dialog_query::types::Type>(serde_json::Value::String(
        crate::primitive::type_uri(kind),
    ))
    .is_ok_and(|corpus| Type::from(corpus).admits(value))
}

/// Every part of `node`, itself first: what a variable of a pattern can
/// take of it. A key is a part as the keyword it is written as.
pub(in crate::syntax_rules) fn parts<'a>(node: &'a Syntax, found: &mut Vec<Cow<'a, Syntax>>) {
    found.push(Cow::Borrowed(node));
    let mut keyed = |entries: &'a [(Syntax, Syntax)], found: &mut Vec<Cow<'a, Syntax>>| {
        for (key, value) in entries {
            match key {
                Syntax::Reference(name) if name.is_empty() => {}
                Syntax::Reference(name) => found.push(Cow::Owned(phase::keyword(name))),
                key => parts(key, found),
            }
            parts(value, found);
        }
    };
    match node {
        Syntax::Application(operator, operand) => {
            parts(operator, found);
            operand.items.iter().for_each(|item| parts(item, found));
            for (name, value) in &operand.terms {
                found.push(Cow::Owned(phase::keyword(name)));
                parts(value, found);
            }
        }
        Syntax::Map(entries) => keyed(entries, found),
        Syntax::Tuple(items) => items.iter().for_each(|item| parts(item, found)),
        Syntax::Said(form, said) => {
            parts(form, found);
            for said in said {
                said.values.iter().for_each(|value| parts(value, found));
            }
        }
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// The word and the variable of a test, `(keyword ?k)`.
fn test(premise: &Syntax) -> Option<(&str, &str)> {
    let kind = premise.applies()?;
    let operand = premise.operand()?;
    let [Syntax::Variable(name)] = operand.items.as_slice() else {
        return None;
    };
    let known = SHAPES.contains(&kind) || (kind != "any" && phase::written_type(premise).is_some());
    (known && operand.terms.is_empty()).then_some((kind, name))
}

/// The variables of `node`, and of those the ones that take several
/// parts: what stands after `...`, and every variable of a pattern
/// written there.
fn taken(node: &Syntax, several: bool, found: &mut BTreeMap<String, bool>) {
    if let Some(run) = rest_of(node) {
        return taken(run, true, found);
    }
    match node {
        Syntax::Variable(name) => *found.entry(name.clone()).or_default() |= several,
        Syntax::Application(operator, operand) => {
            taken(operator, several, found);
            for item in operand.items.iter().chain(operand.terms.values()) {
                taken(item, several, found);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                let rest = matches!(key, Syntax::Reference(name) if name == REST);
                taken(key, several, found);
                taken(value, several || rest, found);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| taken(item, several, found)),
        Syntax::Said(form, said) => {
            taken(form, several, found);
            for said in said {
                said.values
                    .iter()
                    .for_each(|value| taken(value, several, found));
            }
        }
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// `rule` with each test of a part read as a fact of its form, and the
/// words of those tests.
pub(super) fn tested(rule: &Core) -> Result<(Core, BTreeSet<String>), Error> {
    let mut kinds = BTreeSet::new();
    let mut members = rule.when.iter().chain(&rule.unless);
    if !members.any(|member| test(&member.form).is_some()) {
        return Ok((rule.clone(), kinds));
    }
    // The form each variable is a part of, and whether it is several.
    let mut held_by: BTreeMap<String, (Syntax, bool)> = BTreeMap::new();
    for member in &rule.when {
        if let Some((subject, value)) = form_premise(&member.form)
            && let Some(pattern) = held(value)
        {
            let mut found = BTreeMap::new();
            taken(pattern, false, &mut found);
            for (name, several) in found {
                held_by.entry(name).or_insert((subject.clone(), several));
            }
        }
    }
    // A member of a run is one part.
    for member in &rule.when {
        if let Syntax::Application(input, operand) = &member.form
            && let Syntax::Variable(run) = &**input
            && reads_member_of(&member.form, run)
            && let Some(Syntax::Variable(one)) = operand.items.get(1)
            && let Some((subject, true)) = held_by.get(run).cloned()
        {
            held_by.entry(one.clone()).or_insert((subject, false));
        }
    }
    let mut read = |member: &phase::Member| -> Result<phase::Member, Error> {
        let mut member = member.clone();
        let Some((kind, name)) = test(&member.form) else {
            return Ok(member);
        };
        let Some((subject, several)) = held_by.get(name) else {
            return Ok(member);
        };
        if *several {
            return Err(Error::Refused(format!(
                "{}: ?{name} takes several parts, and a test is of one: name one of them, \
                 `(?{name} collection/member ?one)`, and test that",
                member.form
            )));
        }
        kinds.insert(kind.to_string());
        member.form = fact(subject, &relation(kind), Syntax::Variable(name.to_string()));
        Ok(member)
    };
    let mut tested = rule.clone();
    tested.when = rule.when.iter().map(&mut read).collect::<Result<_, _>>()?;
    tested.unless = rule
        .unless
        .iter()
        .map(&mut read)
        .collect::<Result<_, _>>()?;
    Ok((tested, kinds))
}
