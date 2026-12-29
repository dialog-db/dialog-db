//! A stored claim read back, whoever wrote it: only a check against a
//! database needs it.

use dialog_corpus::{CompositeKind, Entity, Value};

use super::{Aside, StoredClaim};
use crate::Syntax;
use crate::phase::claim::{Field, Type, VIRTUAL, mark};
use crate::phase::{Claim, apply, keyword};

/// The claim stored as `value`, whose entity is `this`, by the short name
/// `name`.
///
/// Whoever wrote it, it is taken only where it is a claim a document could
/// have written.
pub(crate) fn read(name: &str, this: &Entity, value: &Value) -> Result<Claim, Aside> {
    let claim = form(name, value)
        .and_then(|form| Claim::read(&form).ok())
        .ok_or(Aside::Unread)?;
    // It is offered to an author as a line to write, so it is one only where
    // that line is read as the same claim: a member called `a b) c` is not.
    let line = crate::parse(&claim.line()).map_err(|_| Aside::Unread)?;
    let [line] = line.as_slice() else {
        return Err(Aside::Unread);
    };
    match Claim::read(line).map(|claim| StoredClaim::of(&claim)) {
        Ok(Ok(stored)) if stored.this == *this => Ok(claim),
        _ => Err(Aside::Unread),
    }
}

/// The claim stored as `value`, whose entity is `this`, under `relation`, the
/// relation or the domain of a collection it claims: it is called by that, as
/// nothing found there says a name.
pub(crate) fn read_of(relation: &str, this: &Entity, value: &Value) -> Result<Claim, Aside> {
    // What is taken is what a document could claim by some name.
    let claim = read("claim/of", this, value)?;
    if claim.the != relation {
        return Err(Aside::Elsewhere);
    }
    Ok(claim.called(relation.to_string()))
}

/// The form of the claim `value` is, by the short name `name`: `None`
/// where it is none.
fn form(name: &str, value: &Value) -> Option<Syntax> {
    let (Value::Symbol(the), kind) = (member(value, "the")?, member(value, "type")?) else {
        return None;
    };
    let the = the.as_str();
    let the = Syntax::Reference(the.strip_prefix('/').unwrap_or(the).to_string());
    // One around a record or a collection is no claim, which reading it says.
    let (kind, optional, deduced) = marks(kind);
    let kind = mark(kind_of(&kind)?.form(), optional, deduced);
    let items = vec![keyword(name), keyword("the"), the, keyword("as"), kind];
    Some(apply("concept", items))
}

/// The type `value` says, by [`data`](super::data). What it gives is read again as a
/// claim's before it is used, so a word that is none is found there.
fn kind_of(value: &Value) -> Option<Type> {
    if let Value::String(word) = value {
        return Some(match word.as_str() {
            "any" => Type::Any,
            "keyword" => Type::Keyword,
            word => Type::Word(word.to_string()),
        });
    }
    let Value::Composite(composite) = value else {
        return None;
    };
    if composite.kind() == CompositeKind::Set {
        let cases = composite.items().map(|case| match case {
            Value::Entity(case) => case.as_str().strip_suffix(':').map(str::to_string),
            _ => None,
        });
        return cases.collect::<Option<Vec<_>>>().map(Type::Enum);
    }
    if let Some(Value::Composite(members)) = member(value, "record") {
        let mut fields = Vec::new();
        for (name, held) in members.entries() {
            let Value::String(name) = name else {
                return None;
            };
            let (held, optional, deduced) = marks(held);
            // A claim's record holds no record: a member's type is a word
            // or a set, and what nests deeper is none.
            let kind = match held {
                kind @ Value::String(_) => kind_of(&kind)?,
                Value::Composite(cases) if cases.kind() == CompositeKind::Set => {
                    kind_of(&Value::Composite(cases))?
                }
                _ => return None,
            };
            let field = Field {
                kind,
                optional,
                deduced,
            };
            fields.push((name, field));
        }
        return Some(Type::Record(fields));
    }
    let (Value::String(key), held) = (member(value, "key")?, member(value, "value")?) else {
        return None;
    };
    if member(&held, "key").is_some() || member(&held, "record").is_some() {
        return None;
    }
    Some(Type::Keyed {
        key,
        value: Box::new(kind_of(&held)?),
    })
}

/// The type `value` marks, whether it is one there may be no value of, and
/// whether only rules give it.
pub(crate) fn marks(value: Value) -> (Value, bool, bool) {
    let (value, optional) = match member(&value, "option") {
        Some(value) => (value, true),
        None => (value, false),
    };
    match member(&value, VIRTUAL) {
        Some(value) => (value, optional, true),
        None => (value, optional, false),
    }
}

/// What the map `value` holds under `key`.
fn member(value: &Value, key: &str) -> Option<Value> {
    let Value::Composite(composite) = value else {
        return None;
    };
    composite
        .entries()
        .find(|(held, _)| matches!(held, Value::String(held) if held == key))
        .map(|(_, value)| value)
}
