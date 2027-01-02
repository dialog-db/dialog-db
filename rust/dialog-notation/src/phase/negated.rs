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

use super::{applied_layer, apply, is_fact, joined, members, subjectless_value, unmarked};

/// What to write where a pattern holds a `_`, or a variable nothing else says.
pub(crate) const IN_TWO: &str = "Ask for it in a rule of its own, `(rule (deduce (?x :app/found \
                                 true)) …)`, and write `(unless (?x :app/found true))` here";

/// The premise of `written`, an `unless`, or the refusal where it holds none
/// or several: which of them have to hold for a row to be left out isn't
/// said there, and is where each stands in its own or one fact says them all.
pub(crate) fn one(written: &Syntax) -> Result<&Syntax, Error> {
    let items = written.operand().map_or(&[][..], |operand| &operand.items);
    match items {
        [one] => Ok(one),
        [] => Err(Error::Refused(format!(
            "{written}: `unless` takes a premise"
        ))),
        facts => {
            let each: Vec<String> = (facts.iter())
                .map(|fact| apply("unless", vec![fact.clone()]).to_string())
                .collect();
            let both = in_one(facts).map(|fact| apply("unless", vec![fact]).to_string());
            Err(Error::SeveralUnless(
                written.to_string(),
                each.join(" "),
                both,
            ))
        }
    }
}

/// `facts` as one fact of several relations, where they are of one subject
/// and none of them says a layer or says one relation again.
fn in_one(facts: &[Syntax]) -> Option<Syntax> {
    let mut said: Vec<Syntax> = Vec::new();
    let mut of = None;
    for fact in facts {
        let Syntax::Application(subject, operand) = fact else {
            return None;
        };
        let pairs = operand.items.len().is_multiple_of(2) && operand.terms.is_empty();
        if !is_fact(fact)
            || !pairs
            || applied_layer(fact).is_some()
            || *of.get_or_insert(subject) != subject
        {
            return None;
        }
        for pair in operand.items.chunks(2) {
            if said.iter().step_by(2).any(|relation| *relation == pair[0]) {
                return None;
            }
            said.extend_from_slice(pair);
        }
    }
    let parameters = Parameters {
        items: said,
        terms: Default::default(),
    };
    Some(Syntax::Application(of?.clone(), parameters))
}

/// The refusal of an `unless` of several facts that `template`, what a rule
/// about syntax writes, holds anywhere: every use of the rule would be
/// refused. Such a rule writes one form, so where the `unless` is all of it,
/// an `unless` of each can't stand in its place.
#[cfg(feature = "repository")]
pub(crate) fn in_template(template: &Syntax) -> Option<Error> {
    let error = several(template)?;
    if template.applies() != Some("unless") {
        return Some(error);
    }
    Some(Error::Refused(format!(
        "{template} holds several facts, and an `unless` takes one. A macro stands for one \
         premise: to leave out what any of them holds of, write `(unless (app/any …))`, and \
         give `(app/any …)` a rule for each of them, whose `:syntax-expansion*` is that fact. To \
         leave out only what all of them hold of, say them in one fact"
    )))
}

/// The refusal of `form`, what the rules about syntax of the words `words`
/// made of `author`, where one of them wrote an `unless` of several facts. One
/// stored before that was refused still writes it, and who uses it didn't.
#[cfg(feature = "repository")]
pub(crate) fn written(form: &Syntax, author: &Syntax, words: &[String]) -> Option<Error> {
    if several(author).is_some() {
        return None;
    }
    several(form)?;
    let plain = super::answer::changed(form, &mut |part| match part {
        Syntax::Variable(name) => Some(Syntax::Variable(super::answer::untagged(name))),
        _ => None,
    });
    let Some(Error::SeveralUnless(unless, each, _)) = several(&plain) else {
        return several(form);
    };
    let named = match words {
        [word] => format!("the macro `{word}` writes"),
        words => format!("one of the macros `{}` writes", words.join("`, `")),
    };
    Some(Error::Refused(format!(
        "{named} {unless}, which holds several facts, and an `unless` takes one. Define that \
         macro again, with `{each}` in its place"
    )))
}

/// The refusal of the first `unless` of several facts anywhere in `form`, and
/// not in what it quotes. How many a `...` in one stands for isn't known.
#[cfg(feature = "repository")]
fn several(form: &Syntax) -> Option<Error> {
    match form {
        Syntax::Application(operator, operand) => {
            if matches!(form.applies(), Some("quote" | "quasiquote")) {
                return None;
            }
            let spreads = operand.items.iter().any(|item| {
                crate::pattern::rest_of(item).is_some()
                    || matches!(item, Syntax::Reference(name) if name == crate::pattern::REST)
            });
            if form.applies() == Some("unless")
                && operand.items.len() > 1
                && !spreads
                && let Err(error) = one(form)
            {
                return Some(error);
            }
            std::iter::once(&**operator)
                .chain(&operand.items)
                .chain(operand.terms.values())
                .find_map(several)
        }
        Syntax::Map(entries) => entries.iter().find_map(|(_, value)| several(value)),
        Syntax::Tuple(items) => items.iter().find_map(several),
        Syntax::Said(form, _) => several(form),
        _ => None,
    }
}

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
        // It is shown with the backtick it is written with, and read without.
        let shown = operand.items.iter().map(of_any_invocation).collect();
        let premise = apply("unless", shown);
        let read = (operand.items.iter())
            .map(|fact| of_any_invocation(&unmarked::premise(fact).unwrap_or(fact.clone())));
        let read: Vec<Syntax> = read.collect();
        for (index, (fact, read)) in operand.items.iter().zip(&read).enumerate() {
            if let Some(instead) = instead(read, &bound, &taken) {
                let at = joined(at, [Segment::Item(index)]);
                let error = Error::NegatedPattern(premise.to_string(), instead);
                found.push((at, fact.clone(), error));
            }
        }
    }
    found
}

/// `fact`, where it is written with no subject, as the fact of any
/// invocation it is read as: `(:app/greet! {…})` is `(_ :app/greet! {…})`.
fn of_any_invocation(fact: &Syntax) -> Syntax {
    let (Syntax::Application(relation, said), Some(value)) = (fact, subjectless_value(fact)) else {
        return fact.clone();
    };
    let mut items = vec![(**relation).clone(), value];
    if said.terms.is_empty() {
        items.extend(said.items.iter().skip(1).cloned());
    }
    let terms = Default::default();
    Syntax::Application(Box::new(Syntax::Blank), Parameters { items, terms })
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
/// `_`, no `...` and no variable but those `bound`. A record can't, however
/// known its members are: a fact reads every record that has them, and `=`
/// only the one that has no other.
fn is_known(value: &Syntax, bound: &[String]) -> bool {
    match value {
        Syntax::Constant(_) => true,
        Syntax::Variable(name) => bound.contains(name),
        Syntax::Map(entries) if crate::select::is_set(value) => {
            entries.iter().all(|(_, value)| is_known(value, bound))
        }
        Syntax::Tuple(items) => items.iter().all(|item| is_known(item, bound)),
        _ => false,
    }
}
