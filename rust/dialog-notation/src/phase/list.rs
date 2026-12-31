//! A fold a rule names: `(?xs = (list {:of ?x :order ?at}))` beside its
//! premises, where its head says `?xs`.
//!
//! It is what the head would say in the place of `?xs`, so a rule is one record
//! however it is spelled. A count and a set have a spelling in the head,
//! `(count ?x)` and `(distinct ?x)`, and are put there. A list is the finished
//! set of its pairs `[?at ?x]` in the order of the first, so an item two
//! premises give at one position is in it once, and one at two positions
//! twice. No head says that, so what is put there is the node
//! ([`spread::listing`]) the shape reads.
//!
//! A fold is over every match of the rule, for each value of the other
//! variables of the head. No premise reads what it gives: it has none until
//! the others have been matched.

use std::collections::BTreeMap;

use crate::Error;
use crate::pattern::replaced;
use crate::primitive::{DISTINCT, LIST, as_list};
use crate::syntax::{Parameters, Syntax, WHILE, tagged};
use crate::view::shape::spread;

use super::{formula_parts, member, members, set};

/// The rule `tree` with what its premises name of its folds in its head.
/// `None` where they name none.
pub(crate) fn named(tree: &Syntax) -> Result<Option<Syntax>, Error> {
    let Syntax::Application(word, operand) = tree else {
        return Ok(None);
    };
    match (tree.applies(), operand.items.as_slice()) {
        (Some(WHILE | "deduce" | "induce"), [Syntax::Map(parts)]) if operand.terms.is_empty() => {
            let Some(when) = parts.iter().find(|(key, _)| member(key) == Some("when")) else {
                return Ok(None);
            };
            let Some(held) = members(&when.1) else {
                return Ok(None);
            };
            let Some((premises, folds)) = taken(held)? else {
                return Ok(None);
            };
            let parts = parts.iter().map(|(key, held)| match member(key) {
                Some("when") => (key.clone(), set(premises.clone())),
                _ => (key.clone(), replaced(held, &folds)),
            });
            Ok(Some(Syntax::Application(
                word.clone(),
                Parameters {
                    items: vec![Syntax::Map(parts.collect())],
                    terms: Default::default(),
                },
            )))
        }
        (Some(WHILE | "deduce"), [head, premises @ ..]) => {
            let Some((premises, folds)) = taken(premises)? else {
                return Ok(None);
            };
            let mut items = vec![replaced(head, &folds)];
            items.extend(premises);
            Ok(Some(Syntax::Application(
                word.clone(),
                Parameters {
                    items,
                    terms: operand.terms.clone(),
                },
            )))
        }
        _ => Ok(None),
    }
}

type Taken = (Vec<Syntax>, BTreeMap<String, Syntax>);

/// `premises` without those that name a fold, and what each variable of those
/// stands for.
fn taken<'a>(premises: impl IntoIterator<Item = &'a Syntax>) -> Result<Option<Taken>, Error> {
    let mut left = Vec::new();
    let mut folds = BTreeMap::new();
    let mut said = Vec::new();
    for premise in premises {
        let Some((name, fold)) = names_a_fold(premise) else {
            left.push(premise.clone());
            continue;
        };
        let value = match fold.applies() {
            Some(LIST) => list(name, fold, &mut left)?,
            _ => fold.clone(),
        };
        if folds.insert(name.to_string(), value).is_some() {
            return Err(Error::Refused(format!(
                "?{name} is named twice: give each fold a variable of its own"
            )));
        }
        said.push((name, premise));
    }
    for (name, premise) in said {
        let reads = |form: &&Syntax| {
            let mut read = Vec::new();
            form.variables(&mut read);
            read.iter().any(|read| read == name)
        };
        let inside = folds.values().find(reads);
        if let Some(reader) = left.iter().find(reads).or(inside) {
            return Err(Error::Unsupported(format!(
                "{reader} reads ?{name}, which {premise} gives of every match of the other \
                 premises: only the head takes it. Conclude it by a rule of its own and read what \
                 that concludes"
            )));
        }
    }
    Ok((!folds.is_empty()).then_some((left, folds)))
}

/// The variable and the fold of `(?xs = (list …))`.
fn names_a_fold(premise: &Syntax) -> Option<(&str, &Syntax)> {
    let (left, "=", right) = formula_parts(premise)? else {
        return None;
    };
    let fold = |side: &Syntax| matches!(side.applies(), Some(LIST | "count" | DISTINCT));
    match (left, right) {
        (Syntax::Variable(name), held) | (held, Syntax::Variable(name)) if fold(held) => {
            Some((name, held))
        }
        _ => None,
    }
}

/// What `fold`, `(list {:of ?x :order ?at})`, is in the head of the rule that
/// names it `name`. An order of several is one position, said in a premise
/// added to `left`.
fn list(name: &str, fold: &Syntax, left: &mut Vec<Syntax>) -> Result<Syntax, Error> {
    let refused = || {
        Error::Refused(format!(
            "{fold} is no list: write what it holds and what orders it, `(?{name} = {})`",
            as_list(fold)
        ))
    };
    let operand = fold.operand().ok_or_else(refused)?;
    let [Syntax::Map(parts)] = operand.items.as_slice() else {
        return Err(refused());
    };
    let part = |word: &str| parts.iter().find(|(key, _)| member(key) == Some(word));
    let (Some((_, of)), Some((_, order)), 2) = (part("of"), part("order"), parts.len()) else {
        return Err(refused());
    };
    if !operand.terms.is_empty() {
        return Err(refused());
    }
    let variable = |held: &Syntax| match held {
        Syntax::Variable(name) => Ok(name.clone()),
        _ => Err(refused()),
    };
    let (key, order) = match order {
        Syntax::Tuple(several) if !several.is_empty() => {
            let order: Vec<String> = several.iter().map(variable).collect::<Result<_, _>>()?;
            let at = tagged(name, "order");
            left.push(Syntax::Application(
                Box::new(Syntax::Variable(at.clone())),
                Parameters {
                    items: vec![
                        Syntax::Reference("=".into()),
                        Syntax::Tuple(several.clone()),
                    ],
                    terms: Default::default(),
                },
            ));
            (at, order)
        }
        one => (variable(one)?, vec![variable(one)?]),
    };
    Ok(Syntax::Tuple(vec![spread::listing(
        of.clone(),
        key,
        &order,
    )]))
}
