//! What a question answers that reads no stored fact: a query that asks a
//! formula whose code is the notation's own,
//!
//! ```clj
//! (query (deduce (?c :cell/line ?l)) (?c cell/form {:line ?l}))
//! ```
//!
//! No rule may hold such a formula, so the query is read from its premises
//! ([`super::query`]), as the list of what its fact says, which stands first
//! ([`head`]). The rows of the premises give a value for each variable that it
//! holds ([`row`]), and the fact is filled from those ([`filled`]).

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::Error;
use crate::pattern::REST;
use crate::primitive::QUASIQUOTE;
use crate::syntax::{ASK, Parameters, Syntax};

use super::claim::Relations;
use super::fold::names_a_gather;
use super::{Refusal, apply, apply_parts, fact_parts, is_fact, keyword, option};

/// The words that gather what several rows find.
const GATHERS: [&str; 4] = ["count", "distinct", "max", "min"];

/// The head of the question `tree` and its premises, where its first part is
/// what an answer says, a record or a list.
pub(crate) fn head(tree: &Syntax) -> Option<(&Syntax, &[Syntax])> {
    if tree.applies() != Some(ASK) {
        return None;
    }
    let (first, premises) = tree.operand()?.items.split_first()?;
    let shaped = match first {
        Syntax::Map(_) => !crate::select::is_set(first),
        Syntax::Tuple(_) => true,
        _ => false,
    };
    shaped.then_some((first, premises))
}

/// The variable `name` without the tag that sets an expansion's own variables
/// apart, `?due-1f0c55a2b9e4`. A stored rule numbers its variables, and one is
/// said as `?x3`.
#[cfg(feature = "repository")]
pub(super) fn untagged(name: &str) -> String {
    let own = match name.rsplit_once('-') {
        Some((own, tag)) if tag.len() == 12 && tag.chars().all(|c| c.is_ascii_hexdigit()) => own,
        _ => return name.to_string(),
    };
    match own.starts_with(|c: char| c.is_ascii_digit()) {
        true => format!("x{own}"),
        false => own.to_string(),
    }
}

/// The question `tree` of one fact of `_`, any entity, with a variable for it:
/// each answer is a fact, which shows the entity it is of.
pub(crate) fn of_any(tree: &Syntax) -> Option<Syntax> {
    let fact = match tree.operand()?.items.as_slice() {
        [fact] if tree.applies() == Some(ASK) && is_fact(fact) => fact,
        _ => return None,
    };
    let Syntax::Application(subject, operand) = fact else {
        return None;
    };
    // One that gathers is refused, as it is written.
    let folds =
        |item: &Syntax| ["count", "distinct", "max", "min"].contains(&item.applies().unwrap_or(""));
    if operand.items.iter().any(folds) {
        return None;
    }
    let named = Syntax::Application(Box::new(made("of")), operand.clone());
    (**subject == Syntax::Blank).then(|| apply(ASK, vec![named]))
}

/// The variables `tree` names, each once, in the order written.
fn named(tree: &Syntax) -> Vec<String> {
    let mut names = Vec::new();
    tree.variables(&mut names);
    let mut seen = BTreeSet::new();
    names.retain(|name| seen.insert(name.clone()));
    names
}

/// Whether `premise` names `name` where it must hold.
fn binds(premise: &Syntax, name: &str) -> bool {
    premise.applies() != Some("unless") && named(premise).iter().any(|held| held == name)
}

/// The parts of `tree`, what is quoted left whole.
fn parts(tree: &Syntax) -> Vec<&Syntax> {
    match tree {
        _ if quotes(tree) => Vec::new(),
        Syntax::Application(operator, operand) => std::iter::once(&**operator)
            .chain(&operand.items)
            .chain(operand.terms.values())
            .collect(),
        Syntax::Map(entries) => entries
            .iter()
            .flat_map(|(key, value)| [key, value])
            .collect(),
        Syntax::Tuple(items) => items.iter().collect(),
        _ => Vec::new(),
    }
}

fn quotes(tree: &Syntax) -> bool {
    use crate::primitive::QUOTE;
    matches!(tree.applies(), Some(QUOTE | QUASIQUOTE))
}

/// `tree` with what `change` gives in place of each part it answers for, the
/// outermost first, and what is quoted left as it is.
pub(crate) fn changed(tree: &Syntax, change: &mut dyn FnMut(&Syntax) -> Option<Syntax>) -> Syntax {
    if let Some(made) = change(tree) {
        return made;
    }
    match tree {
        _ if quotes(tree) => tree.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(changed(operator, change)),
            Parameters {
                items: (operand.items.iter())
                    .map(|item| changed(item, change))
                    .collect(),
                terms: (operand.terms.iter())
                    .map(|(name, term)| (name.clone(), changed(term, change)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (changed(key, change), changed(value, change)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| changed(item, change)).collect())
        }
        other => other.clone(),
    }
}

/// The entity the rows of a question are of.
fn own() -> Syntax {
    let named = crate::syntax::entity("select:answer");
    named.map_or(Syntax::Blank, Syntax::Constant)
}

/// A variable of a question's own, which a refusal says as `_`.
fn made(tag: &str) -> Syntax {
    Syntax::Variable(crate::syntax::tagged("", tag))
}

/// A premise that always holds, and reads nothing.
pub(super) fn holding() -> Result<Syntax, Refusal> {
    let none = crate::syntax::number("0").map_err(|error| (Vec::new(), error))?;
    Ok(apply_parts(made("holding"), "=", Syntax::Constant(none)))
}

/// The value of `name` as a row holds it, marked where it may be missing.
fn marked(name: &str, missing: &BTreeSet<String>) -> Syntax {
    let variable = Syntax::Variable(name.into());
    match missing.contains(name) {
        true => apply("option", vec![variable]),
        false => variable,
    }
}

/// The refusal of what a query concludes, `value`, by itself or beside
/// `premises`, one of which asks a formula of the notation's own: no rule reads
/// it, which would refuse the same.
pub(super) fn check(value: &Syntax, premises: &[Syntax], relations: &Relations) -> Option<Error> {
    let refused = |error: String| Some(Error::Refused(error));
    let gather = premises
        .iter()
        .find(|premise| names_a_gather(premise).is_some());
    if let Some(part) = gather.or_else(|| gathers(value)) {
        return Some(Error::Unsupported(format!(
            "{part} gathers what a formula of the notation's own gives, which no rule holds: ask \
             for the rows, and gather them where they are read"
        )));
    }
    if blank(value) {
        return refused(format!(
            "{value} is what the query concludes, and `_` is no value: write a variable a \
             condition binds, or leave it out"
        ));
    }
    if let Some((record, key)) = said_twice(value) {
        return refused(format!("{record} says the key {} twice", key.spelled(true)));
    }
    // A constant is filled in as written and goes through no concept, so a name
    // with no quote is refused here.
    if let Some(error) = super::claim::unquoted(None, value) {
        return Some(error);
    }
    if let Some(part) = computed(value) {
        return refused(format!(
            "{value} holds {part}, which is no value: what a formula gives is bound to a variable \
             in a condition, which the query then concludes"
        ));
    }
    let mut each = named(value).into_iter();
    if let Some(name) = each.find(|name| !premises.iter().any(|premise| binds(premise, name))) {
        return refused(format!(
            "the query concludes ?{name}, which no condition of it binds"
        ));
    }
    let held: Vec<&Syntax> = premises.iter().collect();
    super::optional::unmarked_head(value, &held, relations)
        .into_iter()
        .next()
}

/// Whether `part` gathers by itself: `(count ?t)`, or what stands after dots.
pub(crate) fn gathers_by(part: &Syntax) -> bool {
    let word = part.applies().is_some_and(|word| GATHERS.contains(&word));
    let of = part.operand().is_some_and(|held| !held.items.is_empty());
    crate::pattern::rest_of(part).is_some() || (word && of)
}

/// The first part of `tree` that gathers what several rows find, `(count ?t)`
/// or a spread of rows, `... {?at ?x}`.
fn gathers(tree: &Syntax) -> Option<&Syntax> {
    let gathers = |word: &str| GATHERS.contains(&word);
    // What a variable after the dots holds is there already.
    let rows = |run: &Syntax| !matches!(run, Syntax::Variable(_));
    if crate::pattern::rest_of(tree).is_some_and(rows) || tree.applies().is_some_and(gathers) {
        return Some(tree);
    }
    parts(tree).into_iter().find_map(self::gathers)
}

/// The variables `head` shows by themselves, and not within what gathers them.
pub(crate) fn shown(head: &Syntax) -> Vec<String> {
    let whole = |part: &Syntax| match gathers(part) {
        Some(gathered) if gathered == part => Some(Syntax::Blank),
        _ => None,
    };
    named(&changed(head, &mut { whole }))
}

/// Whether `tree`, a head, holds a `_` where a value stands.
fn blank(tree: &Syntax) -> bool {
    *tree == Syntax::Blank
        || !crate::select::is_empty_set(tree) && parts(tree).into_iter().any(blank)
}

/// The first record in `tree`, a head, that says one key twice, and the key.
fn said_twice(tree: &Syntax) -> Option<(&Syntax, &Syntax)> {
    if let Syntax::Map(entries) = tree
        && !crate::select::is_set(tree)
    {
        let mut told = Vec::with_capacity(entries.len());
        for (written, _) in entries {
            let Ok(key) = crate::syntax::key(written) else {
                continue;
            };
            if told.contains(&key) {
                return Some((tree, written));
            }
            told.push(key);
        }
    }
    parts(tree).into_iter().find_map(said_twice)
}

/// The first part of `read`, a head, that is neither a value nor a variable.
fn computed(read: &Syntax) -> Option<&Syntax> {
    match option(read) {
        Some(Syntax::Variable(_)) => None,
        Some(_) => Some(read),
        None if matches!(read, Syntax::Application(..))
            && read.applies() != Some(crate::primitive::QUOTE) =>
        {
            Some(read)
        }
        None => parts(read).into_iter().find_map(computed),
    }
}

/// What the rows of the question `tree` are read as, where it has a head: a
/// relation of the notation's own, with a field for each variable of the head,
/// in the order it names them.
pub(crate) fn row(tree: &Syntax) -> Option<Syntax> {
    let (head, premises) = head(tree)?;
    let missing = super::optional::missing(&premises.iter().collect::<Vec<_>>());
    let fields = named(head)
        .into_iter()
        .enumerate()
        .map(|(at, name)| (super::ask::row_field(at), marked(&name, &missing)));
    // A row holds one value that is always there.
    let there = (HOLDS.to_string(), Syntax::Constant(Value::Boolean(true)));
    Some(Syntax::Application(
        Box::new(Syntax::Reference(crate::select::ROW.into())),
        Parameters {
            items: vec![own()],
            terms: fields.chain(std::iter::once(there)).collect(),
        },
    ))
}

/// The member of a row that says it holds, whatever else may be missing.
const HOLDS: &str = "holds";

/// `fact`, what a query concludes, filled from a row of its premises, `value`
/// giving what the row says under a label.
pub(crate) fn filled(
    fact: &Syntax,
    value: &dyn Fn(&str) -> Result<Option<Syntax>, Error>,
) -> Result<Syntax, Error> {
    let mut held = BTreeMap::new();
    for (at, name) in named(fact).into_iter().enumerate() {
        let found = value(&super::ask::row_field(at))?;
        held.extend(found.map(|found| (name, found)));
    }
    let nothing = || Error::Refused(format!("a match fills nothing of {fact}"));
    let Some((Some(subject), relation, is)) = fact_parts(fact) else {
        return Err(nothing());
    };
    let of = fill(subject, &held).ok_or_else(nothing)?;
    let is = fill(&is, &held).ok_or_else(nothing)?;
    Ok(Syntax::Application(
        Box::new(of),
        Parameters {
            items: vec![relation.clone(), is],
            ..Parameters::default()
        },
    ))
}

/// What an answer shows of `value`, which a fact's `pattern` found: of a
/// record, the members the pattern names, at any depth, `_` among them, and of
/// any other value all of it. `... ?rest` names every member. `... _` asks
/// nothing, and names none. An entry of a collection, whose key may be a
/// variable, is its key and the value shown so. A record after `...` in a list
/// is what each item there is asked for.
pub(crate) fn asked(pattern: &Syntax, value: Syntax) -> Syntax {
    if let Some(inner) = option(pattern).or_else(|| super::wrapped(pattern, QUASIQUOTE)) {
        return asked(inner, value);
    }
    match (pattern, value) {
        (Syntax::Map(named), Syntax::Map(held)) if !crate::select::is_set(pattern) => {
            let dots = |key: &Syntax| matches!(key, Syntax::Reference(word) if word == REST);
            let open = |(key, rest): &(Syntax, Syntax)| dots(key) && *rest != Syntax::Blank;
            let all = named.iter().any(open);
            let member = |(key, value): (Syntax, Syntax)| {
                let named_by = |(written, _): &&(Syntax, Syntax)| {
                    let (said, held) = (crate::syntax::key(written), crate::syntax::key(&key));
                    super::core::open(written)
                        || !dots(written)
                            && matches!((said, held), (Ok(said), Ok(held)) if said == held)
                };
                match named.iter().find(named_by) {
                    Some((_, pattern)) => Some((key, asked(pattern, value))),
                    None => all.then_some((key, value)),
                }
            };
            Syntax::Map(held.into_iter().filter_map(member).collect())
        }
        (Syntax::Tuple(named), Syntax::Tuple(held)) => {
            // The items before `... run` are the first, those after it the last.
            let run = named
                .iter()
                .position(|item| crate::pattern::rest_of(item).is_some());
            let before = run.unwrap_or(named.len());
            let after = named.len() - run.map_or(before, |at| at + 1);
            let last = held.len().saturating_sub(after);
            let each = run.and_then(|at| each_of(&named[at]));
            let item = |(at, value): (usize, Syntax)| match at {
                at if at < before => asked(&named[at], value),
                at if at >= last => asked(&named[named.len() - after + at - last], value),
                _ => match each {
                    Some(each) => asked(each, value),
                    None => value,
                },
            };
            Syntax::Tuple(held.into_iter().enumerate().map(item).collect())
        }
        (_, value) => value,
    }
}

/// The record pattern that `item`, `... {…}` in a list, has every item of the
/// run match, where it is one.
fn each_of(item: &Syntax) -> Option<&Syntax> {
    crate::pattern::rest_of(item)
        .filter(|run| matches!(run, Syntax::Map(_)) && !crate::select::is_set(run))
}

/// Whether an answer may show less of a value than `pattern` found
/// ([`asked`]), so that two values may be shown alike.
#[cfg(feature = "repository")]
pub(crate) fn asks_in_part(pattern: &Syntax) -> bool {
    match pattern {
        Syntax::Map(_) => !crate::select::is_set(pattern),
        Syntax::Tuple(items) => items
            .iter()
            .any(|item| asks_in_part(each_of(item).unwrap_or(item))),
        _ => option(pattern)
            .or_else(|| super::wrapped(pattern, QUASIQUOTE))
            .is_some_and(asks_in_part),
    }
}

/// The key `written` in a head, filled. A text or a type word that names a
/// member is its keyword, as in a record that is stored and read back.
fn fill_key(written: &Syntax, held: &BTreeMap<String, Syntax>) -> Option<Syntax> {
    let name = match written {
        Syntax::Constant(Value::String(name)) if crate::compile::label(name) => Some(name),
        Syntax::Reference(name) if super::is_type_word(name) => Some(name),
        _ => None,
    };
    match name {
        Some(name) => Some(keyword(name)),
        None => fill(written, held),
    }
}

/// `head` with the value of each variable `held` has in its place, and each
/// member or item whose variable it has none for left out.
fn fill(head: &Syntax, held: &BTreeMap<String, Syntax>) -> Option<Syntax> {
    match option(head).unwrap_or(head) {
        Syntax::Variable(name) => held.get(name).cloned(),
        empty if crate::select::is_empty_set(empty) => Some(empty.clone()),
        Syntax::Map(entries) => {
            let mut filled: Vec<(Syntax, Syntax)> = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                // What a set takes after `...`, each member once.
                if let Some(run) = crate::pattern::rest_of(value) {
                    for member in run_of(run, held) {
                        let entry = (key.clone(), member);
                        if !filled.contains(&entry) {
                            filled.push(entry);
                        }
                    }
                    continue;
                }
                let Some(entry) = fill_key(key, held).zip(fill(value, held)) else {
                    continue;
                };
                // A set holds a member once.
                if !filled.contains(&entry) {
                    filled.push(entry);
                }
            }
            if !crate::select::is_set(head) {
                return Some(Syntax::Map(filled));
            }
            // A set says its members in the order it keeps them.
            let set = match filled.is_empty() {
                true => crate::select::empty_set(),
                false => Syntax::Map(filled),
            };
            Some(match set.value() {
                Ok(value) => crate::compile::written(&value),
                Err(_) => set,
            })
        }
        Syntax::Tuple(items) => {
            let mut filled = Vec::with_capacity(items.len());
            for item in items {
                match crate::pattern::rest_of(item) {
                    Some(run) => filled.extend(run_of(run, held)),
                    None => filled.extend(fill(item, held)),
                }
            }
            Some(Syntax::Tuple(filled))
        }
        other => Some(other.clone()),
    }
}

/// What stands in place of `... run` in a head: the items of the tuple, or the
/// members of the set, that `run` is.
fn run_of(run: &Syntax, held: &BTreeMap<String, Syntax>) -> Vec<Syntax> {
    match fill(run, held) {
        Some(Syntax::Tuple(items)) => items,
        Some(set) => {
            let members = super::members(&set).unwrap_or_default();
            members.into_iter().cloned().collect()
        }
        None => Vec::new(),
    }
}
