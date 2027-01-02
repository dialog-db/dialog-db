//! A value to a [`Definition`].

use super::named::KEY as VERSION_KEY;
use super::settle::names_a_variable;
use super::word::{self, word};
use super::{
    Collected, Collection, Constraint, Deduce, Definition, Fact, Fold, Formula, Gathered, Induce,
    Items, Kind, Layer, Member, Names, Part, Pick, Premise, ReadError, RecordMember, Shape, Term,
    The, Write, Written,
};
use crate::corpus::{Entity, Value};
use dialog_corpus::Relation;
use std::collections::BTreeSet;

const DEDUCE: &str = "deduce";
const INDUCE: &str = "induce";
const FACT: &str = "a fact";
const ENTRY: &str = "a relation of a keyed collection";

fn expected<T>(part: Part, found: &Value) -> Result<T, ReadError> {
    Err(ReadError::expected(part, found))
}

/// The items of the list `value` is.
fn list(value: &Value) -> Option<Vec<Value>> {
    match value {
        Value::Composite(composite) if composite.is_list() => Some(composite.items().collect()),
        _ => None,
    }
}

/// The struct `value` is, its values under `keys`, in their order. A key it
/// holds besides them, or one twice, is refused.
pub(super) fn fields<const N: usize>(
    form: &'static str,
    part: Part,
    value: &Value,
    keys: [&'static str; N],
) -> Result<[Option<Value>; N], ReadError> {
    let Value::Composite(composite) = value else {
        return expected(part, value);
    };
    if !composite.is_map() {
        return expected(part, value);
    }
    let mut held = [const { None }; N];
    for (key, value) in composite.entries() {
        let at = match &key {
            Value::String(name) => keys.iter().position(|key| key == name),
            _ => None,
        };
        let Some(at) = at else {
            return Err(ReadError::UnknownKey {
                form,
                key: super::error::shown(&key),
            });
        };
        if held[at].replace(value).is_some() {
            return Err(ReadError::Twice {
                form,
                key: super::error::shown(&key),
            });
        }
    }
    Ok(held)
}

fn present(
    form: &'static str,
    key: &'static str,
    value: Option<Value>,
) -> Result<Value, ReadError> {
    value.ok_or(ReadError::Missing { form, key })
}

impl Definition {
    /// The definition `value` is, or why it is none. `value` may come from
    /// anyone. What is read has `value` as its [`Definition::write`]: a value
    /// that says the same in another way is refused.
    pub fn read(value: &Value) -> Result<Definition, ReadError> {
        Self::read_as(value, false)
    }

    /// [`read`](Self::read), of a value that holds its version too where it is
    /// `stored`: the version is for the caller to judge.
    pub(super) fn read_as(value: &Value, stored: bool) -> Result<Definition, ReadError> {
        let unversioned = |form, version: Option<Value>| match version {
            Some(_) if !stored => Err(ReadError::UnknownKey {
                form,
                key: super::error::shown(&Value::String(VERSION_KEY.into())),
            }),
            _ => Ok(()),
        };
        let parts = list(value);
        let Some([opens, body]) = parts.as_deref() else {
            return expected(Part::Definition, value);
        };
        match word(opens) {
            Some(DEDUCE) => {
                let form = "a `deduce`";
                let [when, assert, names, version] = fields(
                    form,
                    Part::Definition,
                    body,
                    ["when", "assert", "names", VERSION_KEY],
                )?;
                unversioned(form, version)?;
                let when = present("a `deduce`", "when", when)?;
                let assert = present("a `deduce`", "assert", assert)?;
                Ok(Definition::Deduce(Deduce {
                    when: members(&when)?,
                    assert: writes("a `deduce`", "assert", &assert, false)?,
                    names: match names {
                        Some(names) => super::names::read(&names)?,
                        None => Names::new(),
                    },
                }))
            }
            Some(INDUCE) => {
                let form = "an `induce`";
                let [when, assert, retract, on, version] = fields(
                    form,
                    Part::Definition,
                    body,
                    ["when", "assert", "retract", "on", VERSION_KEY],
                )?;
                unversioned(form, version)?;
                let when = present(form, "when", when)?;
                if assert.is_none() && retract.is_none() {
                    return Err(ReadError::Missing {
                        form,
                        key: "assert",
                    });
                }
                let written = |key, held: Option<Value>| match held {
                    Some(held) => writes(form, key, &held, true),
                    None => Ok(Vec::new()),
                };
                Ok(Definition::Induce(Induce {
                    when: members(&when)?,
                    assert: written("assert", assert)?,
                    retract: written("retract", retract)?,
                    on: match on {
                        None => Vec::new(),
                        Some(Value::Composite(held)) if held.is_set() => held
                            .items()
                            .map(|on| attribute(&on))
                            .collect::<Result<_, _>>()?,
                        Some(on) => vec![attribute(&on)?],
                    },
                }))
            }
            _ => expected(Part::Definition, value),
        }
    }
}

fn set(value: &Value) -> Result<Vec<Value>, ReadError> {
    match value_set(value) {
        Some(items) => Ok(items),
        None => expected(Part::Set, value),
    }
}

fn members(value: &Value) -> Result<Vec<Member>, ReadError> {
    set(value)?.iter().map(member).collect()
}

fn member(value: &Value) -> Result<Member, ReadError> {
    if let Some([opens, absent]) = list(value).as_deref()
        && word(opens) == Some(word::UNLESS)
    {
        return match value_set(absent) {
            Some(facts) => several(absent, &facts),
            None => Ok(Member::Unless(vec![premise(absent)?])),
        };
    }
    premise(value).map(Member::Holds)
}

/// The members of `value` where it is a set.
fn value_set(value: &Value) -> Option<Vec<Value>> {
    match value {
        Value::Composite(composite) if composite.is_set() => Some(composite.items().collect()),
        _ => None,
    }
}

/// `(unless #{fact fact…})`. One premise is said without a set, so that it is
/// said in one way, and none would be an `unless` of nothing.
fn several(value: &Value, facts: &[Value]) -> Result<Member, ReadError> {
    let read = facts.iter().map(premise);
    let read = read.collect::<Result<Vec<_>, _>>()?;
    match read.len() > 1 && read.iter().all(|one| matches!(one, Premise::Fact(_))) {
        true => Ok(Member::Unless(read)),
        false => expected(Part::Premise, value),
    }
}

fn premise(value: &Value) -> Result<Premise, ReadError> {
    match list(value).as_deref() {
        Some([opens, of]) => match (word(opens).and_then(word::NodeWord::new), word(of)) {
            (Some(kind), Some(of)) if of == word::BLANK || is_variable(of) => {
                Ok(Premise::Node { kind, of: mark(of) })
            }
            (Some(_), _) => expected(Part::Premise, value),
            (None, _) => match typed(value)? {
                Some(term @ (Term::Variable { .. } | Term::Blank { .. })) => {
                    Ok(Premise::Typed(term))
                }
                _ => expected(Part::Premise, value),
            },
        },
        Some([layer, pick, body]) if word::pick(pick).is_some() => {
            let pick = word::pick(pick).unwrap_or(Pick::One);
            let [the, of, is, deduced, among] = fields(
                FACT,
                Part::Premise,
                body,
                ["the", "of", "is", "deduced", "among"],
            )?;
            if let Some(is) = is.as_ref().map(fold).transpose()?.flatten() {
                if deduced.is_some()
                    || among.is_some()
                    || matches!(is, Fold::List { .. } | Fold::Pick { .. })
                {
                    return expected(Part::Premise, value);
                }
                return Ok(Premise::Gathered(Gathered {
                    layer: self::layer(layer)?,
                    pick,
                    the: relation(&present(FACT, "the", the)?)?,
                    of: term(&present(FACT, "of", of)?)?,
                    is,
                }));
            }
            Ok(Premise::Fact(Fact {
                layer: self::layer(layer)?,
                pick,
                the: relation(&present(FACT, "the", the)?)?,
                of: term(&present(FACT, "of", of)?)?,
                is: shape(&present(FACT, "is", is)?)?,
                deduced: deduced.as_ref().map(term).transpose()?,
                among: match &among {
                    None => Vec::new(),
                    Some(among) if matches!(pick, Pick::Max | Pick::Min) => listed(among)?,
                    Some(among) => return expected(Part::Listed, among),
                },
            }))
        }
        Some([left, Value::Symbol(name), right]) => {
            let name = name.as_str();
            if let Some(into) = word::collection(name) {
                return collected(value, left, into, right);
            }
            if let Some(is) = word::comparison(name) {
                return Ok(Premise::Constraint(Constraint {
                    left: shape(left)?,
                    is,
                    right: shape(right)?,
                }));
            }
            if !word::is_formula(name) {
                return match word::is_respelled(name) {
                    true => Err(ReadError::spelling(
                        value,
                        "with its name in full, under `dialog/`: `dialog/math-sum`, `dialog/=`, \
                         `dialog/claim-one`",
                    )),
                    false => expected(Part::Premise, value),
                };
            }
            let input = shape(left).map_err(|error| {
                // A query with a word that is no gather's here.
                match fields(GATHER, Part::Premise, left, COLLECTED) {
                    Ok([.., Some(_)]) => ReadError::UnknownGather(name.to_string()),
                    _ => error,
                }
            })?;
            Ok(Premise::Formula(Formula {
                input,
                name: name.to_string(),
                output: shape(right)?,
            }))
        }
        _ => expected(Part::Premise, value),
    }
}

const GATHER: &str = "a gather";

/// The keys of a gather.
const COLLECTED: [&str; 4] = ["of", "per", "order", "when"];

/// `({:of … :per … :order … :when …} dialog/list ?0)`, which `value` is.
fn collected(
    value: &Value,
    body: &Value,
    into: Collection,
    gives: &Value,
) -> Result<Premise, ReadError> {
    let [of, per, order, when] = fields(GATHER, Part::Premise, body, COLLECTED)?;
    let ordered = order.is_some();
    let fits = match into {
        Collection::List | Collection::First => ordered,
        Collection::Max | Collection::Min => true,
        Collection::Count | Collection::Distinct => !ordered,
    };
    if !fits {
        return expected(Part::Premise, value);
    }
    let gives = collected_term(gives)?;
    let when = members(&present(GATHER, "when", when)?)?;
    if when.is_empty() {
        return Err(ReadError::Empty {
            form: GATHER,
            key: "when",
        });
    }
    let named = |held: Option<Value>| match held {
        Some(held) => variables(&held),
        None => Ok(Vec::new()),
    };
    let order = named(order)?;
    // One is the greatest by one thing. By itself is said by no order.
    let picks = matches!(into, Collection::Max | Collection::Min);
    if picks && ordered && order.len() != 1 {
        return expected(Part::Premise, value);
    }
    Ok(Premise::Collected(Box::new(Collected {
        of: shape(&present(GATHER, "of", of)?)?,
        per: variables(&present(GATHER, "per", per)?)?,
        order,
        when,
        into,
        gives,
    })))
}

/// A variable of no type.
fn collected_term(value: &Value) -> Result<Term, ReadError> {
    match term(value)? {
        held @ Term::Variable { kind: None, .. } => Ok(held),
        _ => expected(Part::Fold, value),
    }
}

/// The variables of the tuple `value`.
fn variables(value: &Value) -> Result<Vec<Term>, ReadError> {
    match value {
        Value::Composite(held) if held.is_tuple() => {
            held.items().map(|item| collected_term(&item)).collect()
        }
        _ => expected(Part::Premise, value),
    }
}

/// The values `value` lists, at least one, each a constant.
fn listed(value: &Value) -> Result<Vec<Value>, ReadError> {
    let Value::Composite(composite) = value else {
        return expected(Part::Listed, value);
    };
    let mut listed = Vec::new();
    if composite.is_tuple() {
        for item in composite.items() {
            match term(&item)? {
                Term::Constant(value) => listed.push(value),
                _ => return expected(Part::Listed, value),
            }
        }
    }
    match listed.is_empty() {
        true => expected(Part::Listed, value),
        false => Ok(listed),
    }
}

/// The writes under `key`, each in a layer as a write of an `induce`
/// (`layered`) or of a `deduce` says it ([`Layer::is_written`]).
fn writes(
    form: &'static str,
    key: &'static str,
    value: &Value,
    layered: bool,
) -> Result<Vec<Write>, ReadError> {
    let held = set(value)?;
    if held.is_empty() {
        return Err(ReadError::Empty { form, key });
    }
    held.iter()
        .map(|value| {
            let written = write(value, layered)?;
            match written.is {
                Written::Fold(_) if key == "retract" => expected(Part::Fold, value),
                _ => Ok(written),
            }
        })
        .collect()
}

fn write(value: &Value, layered: bool) -> Result<Write, ReadError> {
    let parts = list(value);
    let Some([layer, pick, body]) = parts.as_deref() else {
        return expected(Part::Write, value);
    };
    let pick = match word::pick(pick) {
        Some(pick @ (Pick::One | Pick::Many)) => pick,
        _ => return expected(Part::WritePick, pick),
    };
    let held = self::layer(layer)?;
    if !held.is_written(layered) {
        return expected(Part::Layer, layer);
    }
    let [the, of, is, among] = fields(FACT, Part::Write, body, ["the", "of", "is", "among"])?;
    Ok(Write {
        layer: held,
        pick,
        the: relation(&present(FACT, "the", the)?)?,
        of: term(&present(FACT, "of", of)?)?,
        is: written(&present(FACT, "is", is)?)?,
        among: match &among {
            None => Vec::new(),
            Some(among) if layered => listed(among)?,
            Some(among) => return expected(Part::Listed, among),
        },
    })
}

fn written(value: &Value) -> Result<Written, ReadError> {
    Ok(match fold(value)? {
        Some(fold) => Written::Fold(fold),
        None => Written::Each(shape(value)?),
    })
}

/// The fold `value` is. `None` where it opens with no word of one.
fn fold(value: &Value) -> Result<Option<Fold>, ReadError> {
    let parts = list(value).unwrap_or_default();
    let fold = parts.first().and_then(word);
    let Some(fold @ (word::COUNT | word::DISTINCT | word::LIST | word::MAX | word::MIN)) = fold
    else {
        return Ok(None);
    };
    let variable = |value: &Value| match term(value)? {
        held @ Term::Variable { .. } => Ok(held),
        _ => expected(Part::Fold, value),
    };
    // What a pick has to be stands last, whatever it ranks by.
    let (said, fits) = match &parts[1..] {
        [said @ .., opens, fits]
            if matches!(fold, word::MAX | word::MIN) && word(opens) == Some(word::AS) =>
        {
            let fits = shape(fits)?;
            if names_a_variable(&fits) {
                return expected(Part::Fold, value);
            }
            (said, Some(fits))
        }
        said => (said, None),
    };
    let fold = match (fold, said) {
        (word::COUNT, [of]) => Fold::Count(variable(of)?),
        (word::DISTINCT, [of]) => Fold::Distinct(variable(of)?),
        (word::LIST, [of, by, position]) if word(by) == Some(word::BY) => Fold::List {
            of: variable(of)?,
            by: variable(position)?,
        },
        (word::MAX | word::MIN, [of]) => Fold::Pick {
            greatest: fold == word::MAX,
            of: variable(of)?,
            by: None,
            fits,
        },
        (word::MAX | word::MIN, [of, by, rank]) if word(by) == Some(word::BY) => Fold::Pick {
            greatest: fold == word::MAX,
            of: variable(of)?,
            by: Some(variable(rank)?),
            fits,
        },
        _ => return expected(Part::Fold, value),
    };
    Ok(Some(fold))
}

/// The variable or the blank `word` is, of no type.
fn mark(word: &str) -> Term {
    match word::variable(word) {
        Some(name) => Term::Variable {
            name: name.to_string(),
            kind: None,
        },
        None => Term::Blank { kind: None },
    }
}

fn layer(value: &Value) -> Result<Layer, ReadError> {
    match value {
        Value::Entity(entity) => Ok(Layer::Named(entity.clone())),
        _ => match word(value) {
            Some(word::BLANK) => Ok(Layer::Unsaid),
            Some(word) if is_variable(word) => Ok(Layer::Variable(word[1..].to_string())),
            _ => expected(Part::Layer, value),
        },
    }
}

fn is_variable(word: &str) -> bool {
    word.len() > 1 && word.starts_with('?')
}

fn attribute(value: &Value) -> Result<Relation, ReadError> {
    match value {
        Value::Entity(entity) => word::named(entity).and_then(|name| name.parse().ok()),
        _ => None,
    }
    .map_or_else(|| expected(Part::Attribute, value), Ok)
}

fn relation(value: &Value) -> Result<The, ReadError> {
    if let Value::Entity(_) = value {
        return attribute(value).map(The::Relation);
    }
    let [domain, name, by] = fields(ENTRY, Part::Relation, value, ["domain", "name", "by"])?;
    let domain = present(ENTRY, "domain", domain)?;
    let named = match &domain {
        Value::Entity(entity) => word::named(entity).and_then(|name| name.parse().ok()),
        _ => None,
    };
    let by_position = |by: &Value| matches!(by, Value::Entity(entity) if is_position(entity));
    let position = match &by {
        None => false,
        Some(by) if by_position(by) => true,
        Some(_) => return expected(Part::Relation, value),
    };
    match named {
        Some(domain) => Ok(The::Entry {
            domain,
            name: term(&present(ENTRY, "name", name)?)?,
            position,
        }),
        None => expected(Part::Relation, value),
    }
}

fn is_position(entity: &Entity) -> bool {
    word::named(entity) == Some("position")
}

/// What `value` says of the term after it: a type by its word, or the cases.
fn kind(value: &Value) -> Result<Option<Kind>, ReadError> {
    let Value::Composite(composite) = value else {
        return Ok(word(value).and_then(word::TypeWord::read).map(Kind::Type));
    };
    if composite.is_map() {
        return record_kind(value, composite.entries()).map(Some);
    }
    if !composite.is_tuple() {
        return Ok(None);
    }
    let mut cases = BTreeSet::new();
    let mut ordered = true;
    for case in composite.items() {
        let Value::Entity(case) = case else {
            return Ok(None);
        };
        ordered &= cases.last().is_none_or(|last| *last < case);
        cases.insert(case);
    }
    match (cases.is_empty(), ordered) {
        (true, _) => Ok(None),
        (_, true) => Ok(Some(Kind::Cases(cases))),
        (_, false) => Err(ReadError::spelling(value, "its cases in order, each once")),
    }
}

/// The type of a record, `{:x text :y (option natural)}`.
fn record_kind(
    value: &Value,
    entries: impl Iterator<Item = (Value, Value)>,
) -> Result<Kind, ReadError> {
    let mut members: Vec<RecordMember> = Vec::new();
    for (key, held) in entries {
        let twice = members.last().is_some_and(|last| last.key == key);
        if twice || !super::write::bare(&key) {
            return expected(Part::Key, value);
        }
        let parts = list(&held).unwrap_or_default();
        let (held, optional) = match parts.as_slice() {
            [opens, inner] if word(opens) == Some(word::OPTION) => (inner.clone(), true),
            _ => (held, false),
        };
        let kind = match word(&held) {
            Some(word::ANY) => None,
            _ => match kind(&held)? {
                None => return expected(Part::Term, value),
                said => said,
            },
        };
        members.push(RecordMember {
            key,
            kind,
            optional,
        });
    }
    match members.is_empty() {
        true => expected(Part::Term, value),
        false => Ok(Kind::Record(members)),
    }
}

/// The term `(type ?0)`, `(type _)` or `(integer 4)` is. `None` where `value` is no list
/// that opens with a type.
fn typed(value: &Value) -> Result<Option<Term>, ReadError> {
    let parts = list(value).unwrap_or_default();
    let kind = parts.first().map(kind).transpose()?.flatten();
    let Some(kind) = kind else {
        return Ok(None);
    };
    let held = parts.get(1).filter(|_| parts.len() == 2);
    if let (Kind::Type(kind), Some(number)) = (&kind, held)
        && kind.is_number()
        && word::is_number(number)
    {
        return Ok(Some(Term::Number {
            kind: *kind,
            value: number.clone(),
        }));
    }
    match held.and_then(word) {
        Some(word::BLANK) => Ok(Some(Term::Blank { kind: Some(kind) })),
        Some(word) if is_variable(word) => Ok(Some(Term::Variable {
            name: word[1..].to_string(),
            kind: Some(kind),
        })),
        _ => expected(Part::Term, value),
    }
}

fn term(value: &Value) -> Result<Term, ReadError> {
    if let Value::Composite(_) = value {
        if let Some(term) = typed(value)? {
            return Ok(term);
        }
        return match list(value).as_deref() {
            Some([opens, held]) if word(opens) == Some(word::QUOTE) => {
                if super::write::bare(held) {
                    return Err(ReadError::spelling(
                        value,
                        "with no quote, which says no more",
                    ));
                }
                Ok(Term::Constant(held.clone()))
            }
            _ => expected(Part::Term, value),
        };
    }
    match word(value) {
        Some(word::BLANK) => Ok(Term::Blank { kind: None }),
        Some(word) if is_variable(word) => Ok(Term::Variable {
            name: word[1..].to_string(),
            kind: None,
        }),
        _ if word::is_mark(value) => expected(Part::Term, value),
        _ => Ok(Term::Constant(value.clone())),
    }
}

/// How the parts of a shape are read.
#[derive(Clone, Copy)]
enum Mode {
    /// As they stand: a list is a form of the grammar.
    Plain,
    /// Under a quasiquote: a list is a list, whatever it opens with.
    Quoted,
}

fn shape(value: &Value) -> Result<Shape, ReadError> {
    if let Some([opens, held]) = list(value).as_deref() {
        match word(opens) {
            Some(word::OPTION) => return shape(held).map(|held| Shape::Optional(Box::new(held))),
            Some(word::QUASIQUOTE) => {
                return match (list(held), held) {
                    (Some(items), _) => sequence(held, items, Mode::Quoted).map(Shape::List),
                    // A set of forms, as a fact of several relations is.
                    (None, Value::Composite(set)) if set.is_set() => {
                        let members = set.items().map(|item| member_of_set(&item));
                        Ok(Shape::Set(members.collect::<Result<_, _>>()?))
                    }
                    _ => Err(ReadError::spelling(
                        value,
                        "with no quasiquote, which only a list and a set stand under",
                    )),
                };
            }
            _ => {}
        }
    }
    parts(value, Mode::Plain)
}

/// A part under a quasiquote. One with no variable, blank or `...` in it is a
/// constant.
fn quoted(value: &Value) -> Result<Shape, ReadError> {
    let read = match list(value) {
        Some(items) => Shape::List(sequence(value, items, Mode::Quoted)?),
        None => parts(value, Mode::Quoted)?,
    };
    let constant = |part: &Shape| matches!(part, Shape::Term(Term::Constant(_)));
    let whole = match &read {
        Shape::Tuple(Items { first, rest }) | Shape::List(Items { first, rest }) => {
            rest.is_none() && first.iter().all(constant)
        }
        Shape::Record {
            entries,
            each,
            rest,
        } => each.is_none() && rest.is_none() && entries.iter().all(|(_, held)| constant(held)),
        _ => false,
    };
    Ok(match whole {
        true => Shape::Term(Term::Constant(value.clone())),
        false => read,
    })
}

fn parts(value: &Value, mode: Mode) -> Result<Shape, ReadError> {
    let Value::Composite(composite) = value else {
        return term(value).map(Shape::Term);
    };
    if composite.is_tuple() {
        return sequence(value, composite.items().collect(), mode).map(Shape::Tuple);
    }
    if composite.is_map() {
        return record(value, composite.entries(), mode);
    }
    if composite.is_set() {
        return match (word::holds_mark(value), mode) {
            (true, Mode::Quoted) => {
                let members = composite.items().map(|item| member_of_set(&item));
                Ok(Shape::Set(members.collect::<Result<_, _>>()?))
            }
            (true, Mode::Plain) => {
                for member in composite.items() {
                    if word(&member) != Some(word::REST) {
                        part(&member, mode)?;
                    }
                }
                Err(ReadError::unsaid(value, "a pattern of a set"))
            }
            (false, Mode::Quoted) => Ok(Shape::Term(Term::Constant(value.clone()))),
            // Outside a quasiquote a constant set is under a quote.
            (false, Mode::Plain) => expected(Part::Shape, value),
        };
    }
    match term(value) {
        Ok(term) => Ok(Shape::Term(term)),
        Err(ReadError::Expected {
            expected: Part::Term,
            ..
        }) if typed(value) == Ok(None) => expected(Part::Shape, value),
        Err(error) => Err(error),
    }
}

fn part(value: &Value, mode: Mode) -> Result<Shape, ReadError> {
    match mode {
        Mode::Plain => shape(value),
        Mode::Quoted => quoted(value),
    }
}

/// A member of a set under a quasiquote: `(... SHAPE)` is a [`Shape::Spread`].
fn member_of_set(value: &Value) -> Result<Shape, ReadError> {
    match list(value).as_deref() {
        Some([opens, held]) if word(opens) == Some(word::REST) => spread(value, held, Mode::Quoted),
        _ => quoted(value),
    }
}

/// `...` before `held`, a part of `value`.
fn spread(value: &Value, held: &Value, mode: Mode) -> Result<Shape, ReadError> {
    if word(held) == Some(word::REST) {
        return expected(Part::Rest, value);
    }
    part(held, mode).map(|held| Shape::Spread(Box::new(held)))
}

/// The items of a list or a tuple, where `...` stands before any part of it.
fn sequence(value: &Value, items: Vec<Value>, mode: Mode) -> Result<Items, ReadError> {
    let mut first = Vec::with_capacity(items.len());
    let mut left = items.iter();
    while let Some(item) = left.next() {
        if word(item) != Some(word::REST) {
            first.push(part(item, mode)?);
            continue;
        }
        let Some(held) = left.next() else {
            return expected(Part::Rest, value);
        };
        // The last, before a variable, takes the rest.
        if left.len() == 0
            && let Some(taken) = rest(held, mode)?
        {
            return Ok(Items {
                first,
                rest: Some(taken),
            });
        }
        first.push(spread(value, held, mode)?);
    }
    Ok(Items { first, rest: None })
}

/// What takes the rest: a variable or a blank. `None` where `value` is
/// something else.
fn rest(value: &Value, mode: Mode) -> Result<Option<Term>, ReadError> {
    let taken = match (value, mode) {
        (Value::Composite(_), Mode::Plain) => typed(value)?,
        (Value::Composite(_), Mode::Quoted) => None,
        _ => Some(term(value)?),
    };
    Ok(taken.filter(|taken| !matches!(taken, Term::Constant(_) | Term::Number { .. })))
}

fn record(
    value: &Value,
    held: impl Iterator<Item = (Value, Value)>,
    mode: Mode,
) -> Result<Shape, ReadError> {
    let mut entries = Vec::new();
    let mut each = None;
    let mut taken = None;
    let quoted = matches!(mode, Mode::Quoted);
    for (key, item) in held {
        if word(&key) == Some(word::REST) {
            let rest = match rest(&item, mode)? {
                Some(rest) => Shape::Term(rest),
                None if quoted => match part(&item, mode)? {
                    rest if rest.is_each() => rest,
                    _ => return expected(Part::Rest, &item),
                },
                None => return expected(Part::Rest, &item),
            };
            if taken.replace(Box::new(rest)).is_some() {
                return expected(Part::Rest, value);
            }
        } else if word::is_mark(&key) {
            let Some(any) = word(&key).filter(|_| quoted) else {
                return expected(Part::Key, &key);
            };
            if any != word::BLANK && !is_variable(any) {
                return expected(Part::Key, &key);
            }
            // Two would say nothing of which takes an entry.
            if each
                .replace(Box::new((mark(any), part(&item, mode)?)))
                .is_some()
            {
                return Err(ReadError::Twice {
                    form: "a record",
                    key: super::error::shown(&key),
                });
            }
        } else if entries.last().is_some_and(|(last, _)| *last == key) {
            // As data a key may have several values.
            if matches!(mode, Mode::Quoted) && !word::holds_mark(value) {
                return Ok(Shape::Term(Term::Constant(value.clone())));
            }
            // A map holds a key's values beside each other.
            return Err(ReadError::Twice {
                form: "a record",
                key: super::error::shown(&key),
            });
        } else {
            entries.push((key, part(&item, mode)?));
        }
    }
    Ok(Shape::Record {
        entries,
        each,
        rest: taken,
    })
}
