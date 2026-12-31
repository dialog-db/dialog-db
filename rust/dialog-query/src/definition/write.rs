//! A [`Definition`] to its value.

use super::settle::names_a_variable;
use super::word::{self, keyword, symbol};
use super::{
    Collected, Collection, Constraint, Definition, Fact, Fold, Formula, Gathered, Items, Kind,
    Layer, Member, Part, Pick, Premise, Shape, Term, The, Write, WriteError, Written,
};
use crate::corpus::{Composite, Draft, Value};

fn text(name: &str) -> Value {
    Value::String(name.to_string())
}

fn words(name: &str) -> Result<Draft, WriteError> {
    symbol(name)
        .map(Draft::Value)
        .ok_or_else(|| WriteError::Name(name.to_string()))
}

fn list(items: Vec<Draft>) -> Result<Draft, WriteError> {
    Ok(Draft::List(items))
}

fn map(entries: Vec<(Value, Draft)>) -> Result<Draft, WriteError> {
    Ok(Draft::Map(entries))
}

fn unwritable<T>(expected: Part, found: String) -> Result<T, WriteError> {
    Err(WriteError::Unwritable { expected, found })
}

impl Definition {
    /// The value this is, which [`Definition::read`] takes back. A member of a
    /// set given twice is held once.
    pub fn write(&self) -> Result<Value, WriteError> {
        Ok(self.draft()?.value()?)
    }

    /// [`Self::write`], not made yet: a set in it may say a member twice.
    pub(super) fn draft(&self) -> Result<Draft, WriteError> {
        let (opens, when, assert, retract, on) = match self {
            Definition::Deduce(rule) => (
                "deduce",
                &rule.when,
                &rule.assert,
                [].as_slice(),
                [].as_slice(),
            ),
            Definition::Induce(rule) => (
                "induce",
                &rule.when,
                &rule.assert,
                rule.retract.as_slice(),
                rule.on.as_slice(),
            ),
        };
        if assert.is_empty() && retract.is_empty() {
            return Err(WriteError::Empty);
        }
        let layered = matches!(self, Definition::Induce(_));
        let members = when.iter().map(member).collect::<Result<Vec<_>, _>>()?;
        let mut entries = vec![(text("when"), Draft::Set(members))];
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
                entries.push((text(key), Draft::Set(facts)));
            }
        }
        if let Definition::Deduce(rule) = self {
            entries.extend(super::names::write(&rule.names)?);
        }
        match on {
            [] => {}
            [on] => entries.push((text("on"), named(on.as_str())?)),
            several => {
                let several = several.iter().map(|on| named(on.as_str()));
                let several = several.collect::<Result<Vec<_>, _>>()?;
                entries.push((text("on"), Draft::Set(several)));
            }
        }
        list(vec![words(opens)?, map(entries)?])
    }
}

/// The keyword `name` is.
fn named(name: &str) -> Result<Draft, WriteError> {
    keyword(name)
        .map(Draft::Value)
        .ok_or_else(|| WriteError::Name(name.to_string()))
}

pub(super) fn member(member: &Member) -> Result<Draft, WriteError> {
    match member {
        Member::Holds(held) => premise(held),
        Member::Unless(absent) => {
            let said = absent.iter().map(premise);
            let mut said = said
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| match error {
                    WriteError::QuotedType(found) => WriteError::AbsentQuotedType(found),
                    error => error,
                })?;
            let absent = match said.len() {
                1 => said.remove(0),
                _ => Draft::Set(said),
            };
            list(vec![words(word::UNLESS)?, absent])
        }
    }
}

fn premise(premise: &Premise) -> Result<Draft, WriteError> {
    match premise {
        Premise::Fact(Fact {
            layer,
            pick,
            the,
            of,
            is,
            deduced,
            among,
        }) => {
            let mut entries = vec![
                (text("the"), relation(the)?),
                (text("of"), term(of)?),
                (text("is"), shape(is)?),
            ];
            if let Some(deduced) = deduced {
                entries.push((text("deduced"), term(deduced)?));
            }
            if !among.is_empty() {
                if !matches!(pick, Pick::Max | Pick::Min) {
                    return unwritable(Part::Listed, format!("{among:?}"));
                }
                entries.push((text("among"), listed(among)?));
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
            qualified(word::comparison_name(*is))?,
            shape(right)?,
        ]),
        Premise::Gathered(Gathered {
            layer,
            pick,
            the,
            of,
            is,
        }) => {
            if matches!(is, Fold::List { .. } | Fold::Pick { .. }) {
                return unwritable(Part::Premise, format!("{is:?}"));
            }
            let entries = vec![
                (text("the"), relation(the)?),
                (text("of"), term(of)?),
                (text("is"), fold(is)?),
            ];
            fact(layer, *pick, entries)
        }
        Premise::Collected(held) => collected(held),
        Premise::Node { kind, of } => match of {
            Term::Variable { kind: None, .. } | Term::Blank { kind: None } => {
                list(vec![words(&kind.to_string())?, term(of)?])
            }
            _ => unwritable(Part::Premise, format!("{of:?}")),
        },
        Premise::Typed(held) => match held {
            Term::Variable { kind: Some(_), .. } | Term::Blank { kind: Some(_) } => term(held),
            _ => unwritable(Part::Premise, format!("{held:?}")),
        },
    }
}

fn collected(held: &Collected) -> Result<Draft, WriteError> {
    let variables = |terms: &[Term]| -> Result<Draft, WriteError> {
        let held = terms.iter().map(|held| match held {
            Term::Variable { kind: None, .. } => term(held),
            held => unwritable(Part::Fold, spelled(held)),
        });
        Ok(Draft::Tuple(held.collect::<Result<_, _>>()?))
    };
    let ordered = matches!(held.into, Collection::List | Collection::First);
    let when = held.when.iter().map(member);
    let mut entries = vec![
        (text("of"), shape(&held.of)?),
        (text("per"), variables(&held.per)?),
        (text("when"), Draft::Set(when.collect::<Result<_, _>>()?)),
    ];
    if ordered {
        entries.push((text("order"), variables(&held.order)?));
    }
    if !held.once.is_empty() {
        entries.push((text("once"), variables(&held.once)?));
    }
    let gives = match &held.gives {
        Term::Variable { kind: None, .. } => term(&held.gives)?,
        gives => return unwritable(Part::Fold, spelled(gives)),
    };
    list(vec![
        map(entries)?,
        qualified(word::collection_name(held.into))?,
        gives,
    ])
}

fn fact(layer: &Layer, pick: Pick, entries: Vec<(Value, Draft)>) -> Result<Draft, WriteError> {
    let layer = match layer {
        Layer::Named(entity) => Draft::Value(Value::Entity(entity.clone())),
        Layer::Unsaid => words(word::BLANK)?,
        Layer::Variable(name) => variable(name)?,
    };
    list(vec![
        layer,
        qualified(word::pick_name(pick))?,
        map(entries)?,
    ])
}

fn listed(among: &[Value]) -> Result<Draft, WriteError> {
    let among = among.iter().cloned().map(Term::Constant);
    let among: Result<Vec<Draft>, WriteError> = among.map(|value| term(&value)).collect();
    Ok(Draft::Tuple(among?))
}

fn write(write: &Write, layered: bool) -> Result<Draft, WriteError> {
    if !write.layer.is_written(layered) {
        return unwritable(Part::Layer, format!("{:?}", write.layer));
    }
    if !matches!(write.pick, Pick::One | Pick::Many) {
        return unwritable(Part::WritePick, format!("{:?}", write.pick));
    }
    let is = match &write.is {
        Written::Each(held) => shape(held)?,
        Written::Fold(held) => fold(held)?,
    };
    let mut entries = vec![
        (text("the"), relation(&write.the)?),
        (text("of"), term(&write.of)?),
        (text("is"), is),
    ];
    if !write.among.is_empty() {
        if !layered {
            return unwritable(Part::Listed, format!("{:?}", write.among));
        }
        entries.push((text("among"), listed(&write.among)?));
    }
    fact(&write.layer, write.pick, entries)
}

fn fold(fold: &Fold) -> Result<Draft, WriteError> {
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
        Fold::Pick {
            greatest,
            of,
            by,
            fits,
        } => {
            let pick = match greatest {
                true => word::MAX,
                false => word::MIN,
            };
            let mut parts = vec![words(pick)?, variable(of)?];
            if let Some(by) = by {
                parts.extend([words(word::BY)?, variable(by)?]);
            }
            if let Some(fits) = fits {
                if names_a_variable(fits) {
                    return unwritable(Part::Fold, format!("{fold:?}"));
                }
                parts.extend([words(word::AS)?, shape(fits)?]);
            }
            parts
        }
    })
}

/// The symbol `name` is, of a domain or of none.
pub(super) fn qualified(name: &str) -> Result<Draft, WriteError> {
    match name.split_once('/') {
        Some((domain, _)) if !domain.is_empty() => name
            .parse()
            .map(|name| Draft::Value(Value::Symbol(name)))
            .map_err(|_| WriteError::Name(name.to_string())),
        _ => words(name),
    }
}

fn relation(the: &The) -> Result<Draft, WriteError> {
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

fn variable(name: &str) -> Result<Draft, WriteError> {
    if name.is_empty() {
        return Err(WriteError::Name(name.to_string()));
    }
    words(&format!("?{name}"))
}

fn typed(kind: Option<&Kind>, held: Draft) -> Result<Draft, WriteError> {
    match kind {
        None => Ok(held),
        Some(said) => list(vec![self::kind(said)?, held]),
    }
}

fn kind(said: &Kind) -> Result<Draft, WriteError> {
    match said {
        Kind::Type(kind) => words(&kind.to_string()),
        Kind::Cases(cases) if cases.is_empty() => {
            unwritable(Part::Term, "a term of no case".to_string())
        }
        Kind::Cases(cases) => {
            let cases = cases.iter().cloned().map(Value::Entity);
            Ok(Draft::Tuple(cases.map(Draft::Value).collect()))
        }
        Kind::Record(members) if members.is_empty() => {
            unwritable(Part::Term, "a term of a record of no member".to_string())
        }
        Kind::Record(members) => {
            let mut written = Vec::with_capacity(members.len());
            for member in members {
                if !bare(&member.key) {
                    return unwritable(Part::Key, super::error::shown(&member.key));
                }
                let held = match &member.kind {
                    None => words(word::ANY)?,
                    Some(said) => kind(said)?,
                };
                let held = match member.optional {
                    true => list(vec![words(word::OPTION)?, held])?,
                    false => held,
                };
                written.push((member.key.clone(), held));
            }
            once(&written)?;
            map(written)
        }
    }
}

/// Whether a constant stands for itself, and not under a quote.
pub(super) fn bare(value: &Value) -> bool {
    !matches!(value, Value::Composite(_)) && !word::is_mark(value)
}

/// `held` as it is written, for a message.
pub(super) fn spelled(held: &Term) -> String {
    match term(held).and_then(|held| held.value().map_err(WriteError::from)) {
        Ok(value) => super::error::shown(&value),
        Err(error) => error.to_string(),
    }
}

fn term(term: &Term) -> Result<Draft, WriteError> {
    match term {
        Term::Variable { name, kind } => typed(kind.as_ref(), variable(name)?),
        Term::Blank { kind } => typed(kind.as_ref(), words(word::BLANK)?),
        Term::Number { kind, value } if kind.is_number() && word::is_number(value) => {
            if kind.held(value).is_none() {
                let found = format!("({kind} {})", super::error::shown(value));
                return Err(WriteError::NotHeld(found));
            }
            typed(Some(&Kind::Type(*kind)), Draft::Value(value.clone()))
        }
        Term::Number { kind, value } => unwritable(
            Part::Term,
            format!("({kind} {})", super::error::shown(value)),
        ),
        Term::Constant(value) if bare(value) => Ok(Draft::Value(value.clone())),
        Term::Constant(value) => list(vec![words(word::QUOTE)?, Draft::Value(value.clone())]),
    }
}

/// `held` as the grammar writes it, or why it cannot be written.
pub(super) fn spelled_shape(held: &Shape) -> String {
    match shape(held).and_then(|held| held.value().map_err(WriteError::from)) {
        Ok(value) => super::error::shown(&value),
        Err(error) => error.to_string(),
    }
}

/// `held` as the grammar writes it, or why it has no way to.
pub(super) fn spelled_premise(held: &Premise) -> String {
    match premise(held).and_then(|held| held.value().map_err(WriteError::from)) {
        Ok(value) => super::error::shown(&value),
        Err(error) => error.to_string(),
    }
}

pub(super) fn shape(held: &Shape) -> Result<Draft, WriteError> {
    match held {
        Shape::Term(held) => term(held),
        // Outside a quasiquote every key is named.
        Shape::Record { each: Some(_), .. } => unwritable(Part::Key, format!("{held:?}")),
        Shape::Record { entries, rest, .. } => record(entries, None, rest.as_deref(), shape),
        Shape::Tuple(items) => Ok(Draft::Tuple(sequence(items, shape)?)),
        Shape::List(_) | Shape::Set(_) => list(vec![words(word::QUASIQUOTE)?, quoted(held)?]),
        Shape::Optional(held) => list(vec![words(word::OPTION)?, shape(held)?]),
        Shape::Spread(_) => unwritable(Part::Shape, format!("{held:?}")),
    }
}

/// A member of a set as it is written under a quasiquote. A list that holds
/// `... ?0` and nothing else would be read as the spread, so it has no value
/// there.
pub(super) fn member_of_set(held: &Shape) -> Result<Draft, WriteError> {
    let spread = |held: &Items| {
        matches!(
            (held.first.as_slice(), &held.rest),
            ([], Some(_)) | ([Shape::Spread(_)], None)
        )
    };
    match held {
        Shape::Spread(held) => list(vec![words(word::REST)?, quoted(held)?]),
        Shape::List(items) if spread(items) => unwritable(Part::Shape, format!("{held:?}")),
        held => quoted(held),
    }
}

/// `held` as it is written under a quasiquote, where all is data but a
/// variable, a blank and `...`.
fn quoted(held: &Shape) -> Result<Draft, WriteError> {
    match held {
        Shape::Record {
            entries,
            each,
            rest,
        } => record(entries, each.as_deref(), rest.as_deref(), quoted),
        Shape::Tuple(items) => Ok(Draft::Tuple(sequence(items, quoted)?)),
        Shape::List(items) => list(sequence(items, quoted)?),
        Shape::Set(members) => Ok(Draft::Set(
            members
                .iter()
                .map(member_of_set)
                .collect::<Result<_, _>>()?,
        )),
        Shape::Term(Term::Constant(value)) if !word::holds_mark(value) => {
            Ok(Draft::Value(value.clone()))
        }
        Shape::Term(Term::Variable { kind: None, .. } | Term::Blank { kind: None }) => shape(held),
        held => {
            let found = super::error::shown(&shape(held)?.value()?);
            Err(match held {
                Shape::Term(Term::Variable { .. } | Term::Blank { .. }) => {
                    WriteError::QuotedType(found)
                }
                _ => WriteError::Quoted(found),
            })
        }
    }
}

type Inside = fn(&Shape) -> Result<Draft, WriteError>;

/// What takes the rest: a variable or a blank.
fn rest(rest: &Term, inside: Inside) -> Result<Draft, WriteError> {
    match rest {
        Term::Constant(value) | Term::Number { value, .. } => {
            unwritable(Part::Rest, super::error::shown(value))
        }
        rest => inside(&Shape::Term(rest.clone())),
    }
}

/// The items of a list or a tuple, each as `inside` writes it.
fn sequence(items: &Items, inside: Inside) -> Result<Vec<Draft>, WriteError> {
    let mut written = Vec::with_capacity(items.first.len());
    for (at, held) in items.first.iter().enumerate() {
        let Shape::Spread(spread) = held else {
            written.push(inside(held)?);
            continue;
        };
        // One before a variable, and last, is the rest, and is held as that.
        let last = at + 1 == items.first.len() && items.rest.is_none();
        if last
            && matches!(
                **spread,
                Shape::Term(Term::Variable { .. } | Term::Blank { .. })
            )
        {
            return unwritable(Part::Rest, format!("{held:?}"));
        }
        written.extend([words(word::REST)?, inside(spread)?]);
    }
    if let Some(taken) = &items.rest {
        written.extend([words(word::REST)?, rest(taken, inside)?]);
    }
    Ok(written)
}

/// `each` stands under a quasiquote alone, and so does a rest that is one.
fn record(
    entries: &[(Value, Shape)],
    each: Option<&(Term, Shape)>,
    taken: Option<&Shape>,
    inside: Inside,
) -> Result<Draft, WriteError> {
    let mut written = Vec::with_capacity(entries.len() + 2);
    for (key, held) in entries {
        if !bare(key) {
            return unwritable(Part::Key, super::error::shown(key));
        }
        written.push((key.clone(), inside(held)?));
    }
    if let Some((key, held)) = each {
        match key {
            Term::Variable { kind: None, .. } | Term::Blank { kind: None } => {
                written.push((term(key)?.value()?, inside(held)?));
            }
            _ => return unwritable(Part::Key, format!("{key:?}")),
        }
    }
    if let Some(taken) = taken {
        let mark = symbol(word::REST).ok_or_else(|| WriteError::Name(word::REST.to_string()))?;
        let taken = match taken {
            Shape::Term(taken) => rest(taken, inside)?,
            // Outside a quasiquote `shape` refuses it.
            taken if taken.is_each() => inside(taken)?,
            taken => return unwritable(Part::Rest, format!("{taken:?}")),
        };
        written.push((mark, taken));
    }
    once(&written)?;
    map(written)
}

/// Refuses a key said twice: a map holds a key's values beside each other, so
/// one is next to itself.
fn once(written: &[(Value, Draft)]) -> Result<(), WriteError> {
    let places = written.iter().enumerate();
    let places = places.map(|(at, (key, _))| (key.clone(), Value::UnsignedInt(at as u128)));
    let mut last = None;
    for (key, _) in Composite::map(places)?.entries() {
        if last.as_ref() == Some(&key) {
            return Err(WriteError::Twice(super::error::shown(&key)));
        }
        last = Some(key);
    }
    Ok(())
}
