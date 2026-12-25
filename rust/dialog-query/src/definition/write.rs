//! A [`Definition`] to its value.

use super::word::{self, keyword, symbol};
use super::{
    Constraint, Definition, Fact, Fold, Formula, Items, Kind, Layer, Member, Part, Pick, Premise,
    Shape, Term, The, Write, WriteError, Written,
};
use crate::corpus::{Composite, Value};

fn text(name: &str) -> Value {
    Value::String(name.to_string())
}

fn words(name: &str) -> Result<Value, WriteError> {
    symbol(name).ok_or_else(|| WriteError::Name(name.to_string()))
}

fn list(items: Vec<Value>) -> Result<Value, WriteError> {
    Ok(Value::Composite(Composite::list(items)?))
}

fn map(entries: Vec<(Value, Value)>) -> Result<Value, WriteError> {
    Ok(Value::Composite(Composite::map(entries)?))
}

fn unwritable<T>(expected: Part, found: String) -> Result<T, WriteError> {
    Err(WriteError::Unwritable { expected, found })
}

impl Definition {
    /// The value this is, which [`Definition::read`] takes back. A member of a
    /// set given twice is held once.
    pub fn write(&self) -> Result<Value, WriteError> {
        let (opens, when, assert, retract, on) = match self {
            Definition::Deduce(rule) => ("deduce", &rule.when, &rule.assert, [].as_slice(), None),
            Definition::Induce(rule) => (
                "induce",
                &rule.when,
                &rule.assert,
                rule.retract.as_slice(),
                rule.on.as_ref(),
            ),
        };
        if assert.is_empty() && retract.is_empty() {
            return Err(WriteError::Empty);
        }
        let layered = matches!(self, Definition::Induce(_));
        let set = |members: Vec<Value>| Composite::set(members).map(Value::Composite);
        let members = when.iter().map(member).collect::<Result<Vec<_>, _>>()?;
        let mut entries = vec![(text("when"), set(members)?)];
        for (key, facts) in [("assert", assert.as_slice()), ("retract", retract)] {
            if !facts.is_empty() {
                let facts = facts
                    .iter()
                    .map(|fact| match fact.is {
                        Written::Fold(_) if key == "retract" => {
                            unwritable(Part::Fold, format!("{:?}", fact.is))
                        }
                        _ => write(fact, layered),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                entries.push((text(key), set(facts)?));
            }
        }
        if let Some(on) = on {
            entries.push((text("on"), named(on.as_str())?));
        }
        list(vec![words(opens)?, map(entries)?])
    }
}

/// The keyword `name` is.
fn named(name: &str) -> Result<Value, WriteError> {
    keyword(name).ok_or_else(|| WriteError::Name(name.to_string()))
}

fn member(member: &Member) -> Result<Value, WriteError> {
    match member {
        Member::Holds(held) => premise(held),
        Member::Unless(absent) => list(vec![words(word::UNLESS)?, premise(absent)?]),
    }
}

fn premise(premise: &Premise) -> Result<Value, WriteError> {
    match premise {
        Premise::Fact(Fact {
            layer,
            pick,
            the,
            of,
            is,
            deduced,
        }) => {
            let mut entries = vec![
                (text("the"), relation(the)?),
                (text("of"), term(of)?),
                (text("is"), shape(is)?),
            ];
            if let Some(deduced) = deduced {
                entries.push((text("deduced"), term(deduced)?));
            }
            fact(layer, *pick, entries)
        }
        Premise::Formula(Formula {
            input,
            name,
            output,
        }) => {
            if !word::is_formula(name) {
                return Err(WriteError::Name(name.clone()));
            }
            list(vec![shape(input)?, qualified(name)?, shape(output)?])
        }
        Premise::Constraint(Constraint { left, is, right }) => list(vec![
            shape(left)?,
            words(word::comparison_name(*is))?,
            shape(right)?,
        ]),
        Premise::Typed(held) => match held {
            Term::Variable { kind: Some(_), .. } | Term::Blank { kind: Some(_) } => term(held),
            _ => unwritable(Part::Premise, format!("{held:?}")),
        },
    }
}

fn fact(layer: &Layer, pick: Pick, entries: Vec<(Value, Value)>) -> Result<Value, WriteError> {
    let layer = match layer {
        Layer::Named(entity) => Value::Entity(entity.clone()),
        Layer::Unsaid => words(word::BLANK)?,
        Layer::Variable(name) => variable(name)?,
    };
    list(vec![
        layer,
        qualified(word::pick_name(pick))?,
        map(entries)?,
    ])
}

fn write(write: &Write, layered: bool) -> Result<Value, WriteError> {
    if (write.layer != Layer::Unsaid) != layered {
        return unwritable(Part::Layer, format!("{:?}", write.layer));
    }
    if !matches!(write.pick, Pick::One | Pick::Many) {
        return unwritable(Part::WritePick, format!("{:?}", write.pick));
    }
    let is = match &write.is {
        Written::Each(held) => shape(held)?,
        Written::Fold(held) => fold(held)?,
    };
    let entries = vec![
        (text("the"), relation(&write.the)?),
        (text("of"), term(&write.of)?),
        (text("is"), is),
    ];
    fact(&write.layer, write.pick, entries)
}

fn fold(fold: &Fold) -> Result<Value, WriteError> {
    let variable = |held: &Term| match held {
        Term::Variable { .. } => term(held),
        _ => unwritable(Part::Fold, format!("{fold:?}")),
    };
    list(match fold {
        Fold::Count(of) => vec![words(word::COUNT)?, variable(of)?],
        Fold::Distinct(of) => vec![words(word::DISTINCT)?, variable(of)?],
        Fold::List { of, by } => vec![
            words(word::LIST)?,
            variable(of)?,
            words(word::BY)?,
            variable(by)?,
        ],
    })
}

/// The symbol `name` is, of a domain or of none.
fn qualified(name: &str) -> Result<Value, WriteError> {
    match name.split_once('/') {
        Some((domain, _)) if !domain.is_empty() => name
            .parse()
            .map(Value::Symbol)
            .map_err(|_| WriteError::Name(name.to_string())),
        _ => words(name),
    }
}

fn relation(the: &The) -> Result<Value, WriteError> {
    match the {
        The::Relation(relation) => named(relation.as_str()),
        The::Entry {
            domain,
            name,
            position,
        } => {
            let mut entries = vec![
                (text("domain"), named(domain.as_str())?),
                (text("name"), term(name)?),
            ];
            if *position {
                entries.push((text("by"), named("position")?));
            }
            map(entries)
        }
    }
}

fn variable(name: &str) -> Result<Value, WriteError> {
    if name.is_empty() {
        return Err(WriteError::Name(name.to_string()));
    }
    words(&format!("?{name}"))
}

fn typed(kind: Option<&Kind>, held: Value) -> Result<Value, WriteError> {
    let kind = match kind {
        None => return Ok(held),
        Some(Kind::Type(kind)) => words(&kind.to_string())?,
        Some(Kind::Cases(cases)) if cases.is_empty() => {
            return unwritable(Part::Term, "a term of no case".to_string());
        }
        Some(Kind::Cases(cases)) => {
            let cases = cases.iter().cloned().map(Value::Entity);
            Value::Composite(Composite::tuple(cases)?)
        }
    };
    list(vec![kind, held])
}

/// Whether a constant stands for itself, and not under a quote.
fn bare(value: &Value) -> bool {
    !matches!(value, Value::Composite(_)) && !word::is_mark(value)
}

fn term(term: &Term) -> Result<Value, WriteError> {
    match term {
        Term::Variable { name, kind } => typed(kind.as_ref(), variable(name)?),
        Term::Blank { kind } => typed(kind.as_ref(), words(word::BLANK)?),
        Term::Constant(value) if bare(value) => Ok(value.clone()),
        Term::Constant(value) => list(vec![words(word::QUOTE)?, value.clone()]),
    }
}

pub(super) fn shape(held: &Shape) -> Result<Value, WriteError> {
    match held {
        Shape::Term(held) => term(held),
        Shape::Record { entries, rest } => record(entries, rest.as_ref(), shape),
        Shape::Tuple(items) => Ok(Value::Composite(Composite::tuple(sequence(items, shape)?)?)),
        Shape::List(_) => list(vec![words(word::QUASIQUOTE)?, quoted(held)?]),
        Shape::Optional(held) => list(vec![words(word::OPTION)?, shape(held)?]),
    }
}

/// `held` as it is written under a quasiquote.
fn quoted(held: &Shape) -> Result<Value, WriteError> {
    let plain = match held {
        Shape::Record { entries, rest } => return record(entries, rest.as_ref(), quoted),
        Shape::Tuple(items) => {
            return Ok(Value::Composite(Composite::tuple(sequence(
                items, quoted,
            )?)?));
        }
        Shape::List(items) => return list(sequence(items, quoted)?),
        Shape::Term(Term::Variable { kind: None, .. } | Term::Blank { kind: None }) => true,
        // A list that opens with this word would be an unquoted term.
        Shape::Term(Term::Constant(value)) => {
            bare(value) && word::word(value) != Some(word::UNQUOTE)
        }
        Shape::Term(_) | Shape::Optional(_) => false,
    };
    let written = shape(held)?;
    if plain {
        return Ok(written);
    }
    list(vec![words(word::UNQUOTE)?, written])
}

type Inside = fn(&Shape) -> Result<Value, WriteError>;

/// What takes the rest: a variable or a blank.
fn rest(rest: &Term, inside: Inside) -> Result<Value, WriteError> {
    match rest {
        Term::Constant(value) => unwritable(Part::Rest, super::error::shown(value)),
        rest => inside(&Shape::Term(rest.clone())),
    }
}

fn sequence(items: &Items, inside: Inside) -> Result<Vec<Value>, WriteError> {
    let mut written = items
        .first
        .iter()
        .map(inside)
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(taken) = &items.rest {
        written.extend([words(word::REST)?, rest(taken, inside)?]);
    }
    Ok(written)
}

fn record(
    entries: &[(Value, Shape)],
    taken: Option<&Term>,
    inside: Inside,
) -> Result<Value, WriteError> {
    let mut written = Vec::with_capacity(entries.len() + 1);
    for (key, held) in entries {
        if !bare(key) {
            return unwritable(Part::Key, super::error::shown(key));
        }
        written.push((key.clone(), inside(held)?));
    }
    if let Some(taken) = taken {
        written.push((words(word::REST)?, rest(taken, inside)?));
    }
    let written = Composite::map(written)?;
    let mut last = None;
    for (key, _) in written.entries() {
        // A map holds a key's values beside each other.
        if last.as_ref() == Some(&key) {
            return Err(WriteError::Twice(super::error::shown(&key)));
        }
        last = Some(key);
    }
    Ok(Value::Composite(written))
}
