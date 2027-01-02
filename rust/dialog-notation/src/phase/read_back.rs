//! A premise as the engine reads one ([`engine_premise`]), back as the
//! primitive form it was made of.
//!
//! The rules a view is stored as ([`crate::view::stored`]) are made of premises
//! that were taken for the engine already, with variables renamed and values
//! that may be missing marked since. This gives such a rule the primitive form
//! its definition is made of ([`super::defined`]).
//!
//! [`engine_premise`]: super::compile::engine_premise

use dialog_corpus::Value;

use crate::Error;
use crate::compile::{PARTITION, PARTITION_LABEL, cells};
use crate::primitive::{AGAIN, CHANNEL, DEDUCED, IN, Keyed, ONLY, OPTIONAL};
use crate::syntax::{Parameters, Syntax};

use super::claim::Type;
use super::primitive::{Fact, Premise, Selector, The};
use super::{apply, arguments, compile, keyword, stated, wrapped};

/// The premise `tree` was made of.
pub(crate) fn premise(tree: &Syntax) -> Result<Premise, Error> {
    let Syntax::Application(operator, operand) = tree else {
        return Err(unread(tree));
    };
    let cell = |name: &str| operand.terms.get(name).cloned();
    match (&**operator, operand.items.as_slice()) {
        (Syntax::Reference(word), [left]) if word == "==" => Ok(Premise::Constraint {
            left: left.clone(),
            name: "=".into(),
            right: cell("is").ok_or_else(|| unread(tree))?,
        }),
        (Syntax::Reference(word), [left]) if matches!(word.as_str(), "<" | "<=" | ">" | ">=") => {
            Ok(Premise::Constraint {
                left: left.clone(),
                name: word.clone(),
                right: cell("").ok_or_else(|| unread(tree))?,
            })
        }
        (Syntax::Reference(domain), [of]) => fact(tree, domain, of, operand),
        (Syntax::Constant(_), items) => {
            let word = operator.as_label().ok_or_else(|| unread(tree))?;
            applied(tree, word, items, operand)
        }
        _ => Err(unread(tree)),
    }
}

/// A formula, a resolver, a type or a `coalesce`: what a label applies.
fn applied(
    tree: &Syntax,
    word: &str,
    items: &[Syntax],
    operand: &Parameters,
) -> Result<Premise, Error> {
    let cell = |name: &str| operand.terms.get(name).cloned();
    let record = |names: &mut dyn Iterator<Item = &String>| {
        Syntax::Map(
            names
                .filter_map(|name| {
                    let key = Syntax::Constant(Value::String(name.clone()));
                    Some((key, cell(name)?))
                })
                .collect(),
        )
    };
    if word == "coalesce" {
        let is = cell("is").ok_or_else(|| unread(tree))?;
        let right = match (cell("cases"), cell("as")) {
            (Some(said), _) => stated(&Type::of_cell(&said)?, is),
            (None, Some(Syntax::Reference(word))) => apply(&word, vec![is]),
            _ => is,
        };
        return Ok(Premise::Constraint {
            left: arguments::of_cells(word, cell).ok_or_else(|| unread(tree))?,
            name: word.into(),
            right,
        });
    }
    if word == PARTITION_LABEL {
        return Ok(Premise::Constraint {
            left: record(&mut ["of".to_string(), "by".to_string()].iter()),
            name: PARTITION.into(),
            right: record(&mut ["match".to_string(), "rest".to_string()].iter()),
        });
    }
    match items {
        [of] if cells(word).is_some() => Ok(Premise::Resolver {
            input: of.clone(),
            name: word.into(),
            output: record(&mut operand.terms.keys()),
        }),
        [of] if operand.terms.is_empty() => Ok(Premise::Type {
            kind: Syntax::Reference(word.into()),
            of: of.clone(),
        }),
        [of] if word == "entity" && cell("cases").is_some() => Ok(Premise::Type {
            kind: Type::of_cell(&cell("cases").ok_or_else(|| unread(tree))?)?.form(),
            of: of.clone(),
        }),
        items => Ok(Premise::Formula {
            input: match items {
                [input] => input.clone(),
                _ if let Some(written) = arguments::of_cells(word, cell) => written,
                _ => record(&mut operand.terms.keys().filter(|name| *name != "is")),
            },
            name: word.into(),
            output: cell("is").ok_or_else(|| unread(tree))?,
        }),
    }
}

/// A read of a fact, `(domain {:of of :name held})`, what it asks of the value
/// around the value.
fn fact(tree: &Syntax, domain: &str, of: &Syntax, operand: &Parameters) -> Result<Premise, Error> {
    let mut terms = operand.terms.iter();
    let (Some((name, held)), None) = (terms.next(), terms.next()) else {
        return Err(unread(tree));
    };
    let mut read = Fact {
        layer: Syntax::Blank,
        // What is gathered is every claim of the relation, and says no pick.
        selector: Selector::Many,
        the: The::Attribute(format!("{domain}/{name}")),
        of: of.clone(),
        is: Syntax::Blank,
        deduced: None,
    };
    let mut held = held;
    let mut may_miss = false;
    let mut cases = None;
    let mut elected = false;
    while let Some((word, inner, said)) = marked(held) {
        let term = |name: &str| said.terms.get(name).cloned().ok_or_else(|| unread(tree));
        match word {
            "entry" => {
                read.the = The::Entry {
                    domain: domain.to_string(),
                    key: term("key")?,
                    by: match term("by")?.as_label() {
                        Some("position") => Keyed::Position,
                        _ => Keyed::Name,
                    },
                };
            }
            CHANNEL => read.layer = keyword(CHANNEL),
            IN => read.layer = term("at")?,
            DEDUCED => read.deduced = Some(term("is")?),
            OPTIONAL => may_miss = true,
            "max" | "min" => {
                elected = true;
                read.selector = match word {
                    "max" => Selector::Max,
                    _ => Selector::Min,
                };
            }
            "one" if !elected => read.selector = Selector::One,
            "one" | "many" => {}
            ONLY => cases = Some(term("cases")?),
            kind => {
                read.is = match (cases.take(), inner) {
                    (Some(said), of) => stated(&Type::of_cell(&said)?, of.clone()),
                    // A value written out has the type it carries. A float is
                    // typed all the same: `1.0` is the `1` read as one.
                    (None, Syntax::Constant(value))
                        if kind != "float" && compile::carried(value) == Some(kind) =>
                    {
                        inner.clone()
                    }
                    (None, of) => apply(kind, vec![of.clone()]),
                };
                return Ok(finished(read, may_miss));
            }
        }
        held = inner;
    }
    read.is = held.clone();
    Ok(finished(read, may_miss))
}

fn finished(mut read: Fact, may_miss: bool) -> Premise {
    if may_miss {
        read.is = apply("option", vec![read.is]);
    }
    Premise::Fact(Box::new(read))
}

/// `(:word held …)`, what the engine's read says around a value.
fn marked(held: &Syntax) -> Option<(&str, &Syntax, &Parameters)> {
    let Syntax::Application(operator, operand) = held else {
        return None;
    };
    let (Syntax::Constant(_), [inner]) = (&**operator, operand.items.as_slice()) else {
        return None;
    };
    Some((operator.as_label()?, inner, operand))
}

/// The premises of `trees`: those that must hold, and those that must not, each
/// the ones that do not hold together.
pub(crate) fn premises(trees: &[Syntax]) -> Result<(Vec<Premise>, Vec<Vec<Premise>>), Error> {
    let mut when = Vec::new();
    let mut unless = Vec::new();
    for tree in trees {
        match wrapped(tree, "unless") {
            Some(absent) => unless.push(together(absent)?),
            None => when.push(premise(tree)?),
        }
    }
    Ok((when, unless))
}

/// The premises that `tree`, what must not hold, was made of: one, or the facts
/// of one entity that [`one_read`](compile::one_read) put in one read, each
/// under its attribute in full.
fn together(tree: &Syntax) -> Result<Vec<Premise>, Error> {
    let Syntax::Application(_, operand) = tree else {
        return Err(unread(tree));
    };
    if !tree.is_read() || !operand.terms.keys().any(|label| label.contains('/')) {
        return Ok(vec![premise(tree)?]);
    }
    let one = |(label, held): (&String, &Syntax)| {
        let label = label.split_once(AGAIN).map_or(&**label, |(label, _)| label);
        let (domain, name) = label.rsplit_once('/').ok_or_else(|| unread(tree))?;
        premise(&Syntax::Application(
            Box::new(Syntax::Reference(domain.to_string())),
            Parameters {
                items: operand.items.clone(),
                terms: [(name.to_string(), held.clone())].into(),
            },
        ))
    };
    operand.terms.iter().map(one).collect()
}

fn unread(tree: &Syntax) -> Error {
    Error::Refused(format!("{tree} is no premise the engine reads"))
}
