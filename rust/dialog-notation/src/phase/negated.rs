//! The premises a rule is refused for where one under `unless` takes a value
//! apart, `(unless (?i :grocery/shop {:name "Corner"}))`: which ones they are,
//! as they are written, and what to write in their place.
//!
//! Dialog-DB decides it ([`TypeError::NegatedPattern`]) and knows no place in
//! the text, so this is asked once it has.
//!
//! [`TypeError::NegatedPattern`]: dialog_query::error::TypeError::NegatedPattern

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

use super::{apply, joined, members};

/// What to write where a pattern holds a `_`, or a variable nothing else says.
pub(crate) const IN_TWO: &str = "Ask for it in a rule of its own, `(rule (deduce (?x :app/found \
                                 true)) …)`, and write `(unless (?x :app/found true))` here";

/// The premises of `form` that take a value apart under `unless`, as they are
/// written: the way to each, the premise, and its refusal.
pub(crate) fn premises(form: &Syntax) -> Vec<(Path, Syntax, Error)> {
    let Syntax::Application(_, operand) = form else {
        return Vec::new();
    };
    let written = (operand.items.iter().enumerate())
        .map(|(at, item)| (vec![Segment::Item(at)], item))
        .collect::<Vec<_>>();
    let core = operand.terms.get("when").and_then(members);
    let core = (core.into_iter().flatten().enumerate())
        .map(|(at, item)| (vec![Segment::Term("when".into()), Segment::Value(at)], item));
    let premises: Vec<(Path, &Syntax)> = written.into_iter().chain(core).collect();
    let mut bound = Vec::new();
    for (_, premise) in &premises {
        if !["unless", "assert", "retract", "deduce"]
            .map(Some)
            .contains(&premise.applies())
        {
            premise.variables(&mut bound);
        }
    }
    let mut taken = Vec::new();
    form.mentioned(&mut taken);
    let mut found = Vec::new();
    for (at, premise) in &premises {
        let Some(operand) = premise
            .operand()
            .filter(|_| premise.applies() == Some("unless"))
        else {
            continue;
        };
        for (index, fact) in operand.items.iter().enumerate() {
            if let Some(instead) = instead(fact, &bound, &taken) {
                let at = joined(at, [Segment::Item(index)]);
                let error = Error::NegatedPattern(premise.to_string(), instead);
                found.push((at, fact.clone(), error));
            }
        }
    }
    found
}

/// What to write for `(unless fact)`, where the fact takes a value apart: the
/// value named first, where every part of it is known before.
fn instead(fact: &Syntax, bound: &[String], taken: &[String]) -> Option<String> {
    let Syntax::Application(subject, said) = fact else {
        return None;
    };
    let mut items = said.items.clone();
    let mut named = Vec::new();
    let mut known = true;
    for at in 1..items.len() {
        if !matches!(items[at], Syntax::Map(_) | Syntax::Tuple(_)) {
            continue;
        }
        known &= is_known(&items[at], bound);
        let relation = items[at - 1].as_label().unwrap_or("value");
        let name = relation.rsplit('/').next().unwrap_or("value");
        let name = name.trim_end_matches(['*', '!']);
        let used = |name: &String| taken.contains(name) || named.iter().any(|(of, _)| of == name);
        let name = std::iter::once(name.to_string())
            .chain((2..).map(|at| format!("{name}{at}")))
            .find(|name| !used(name))?;
        let value = std::mem::replace(&mut items[at], Syntax::Variable(name.clone()));
        named.push((name, value));
    }
    if named.is_empty() {
        return None;
    }
    if !known {
        return Some(IN_TWO.into());
    }
    let named: Vec<String> = (named.iter())
        .map(|(name, value)| format!("(?{name} = {value})"))
        .collect();
    let terms = said.terms.clone();
    let fact = Syntax::Application(subject.clone(), Parameters { items, terms });
    let unless = apply("unless", vec![fact]);
    Some(format!(
        "Name the value first: `{} {unless}`",
        named.join(" ")
    ))
}

/// Whether `value` can be written out before it is asked for: it holds no
/// `_`, no `...` and no variable but those `bound`.
fn is_known(value: &Syntax, bound: &[String]) -> bool {
    match value {
        Syntax::Constant(_) => true,
        Syntax::Variable(name) => bound.contains(name),
        Syntax::Map(entries) => entries.iter().all(|(key, value)| {
            !matches!(key, Syntax::Reference(name) if name == crate::pattern::REST)
                && !matches!(key, Syntax::Variable(_))
                && is_known(value, bound)
        }),
        Syntax::Tuple(items) => items.iter().all(|item| is_known(item, bound)),
        _ => false,
    }
}
