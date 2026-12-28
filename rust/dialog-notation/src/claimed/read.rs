//! A stored claim read back, whoever wrote it: only a check against a
//! database needs it.

use dialog_corpus::{CompositeKind, Entity, Value};

use super::{Aside, StoredClaim};
use crate::Syntax;
use crate::phase::claim::{Field, Type};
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

/// The claim stored as `value` on the entity of its own relation, `name`, as a
/// document writes it: `(claim :app.do/part* :the app.do/part :as text)`, with
/// a star, since a claim of no short name is refused without one.
pub(crate) fn in_full(name: &str, value: &Value) -> Option<Syntax> {
    let claim = Claim::read(&form(&format!("{name}*"), value)?).ok()?;
    let line = claim.line().replacen(name, &format!("{name}*"), 1);
    let line = crate::parse(&line).ok()?.pop()?;
    let again = StoredClaim::of(&Claim::read(&line).ok()?).ok()?;
    (again.this == super::entity(value).ok()?).then_some(line)
}

/// The form of the claim `value` is, by the short name `name`: `None`
/// where it is none.
fn form(name: &str, value: &Value) -> Option<Syntax> {
    let (Value::Symbol(the), kind) = (member(value, "the")?, member(value, "type")?) else {
        return None;
    };
    let head = Syntax::Application(
        Box::new(keyword(name)),
        crate::syntax::Parameters {
            items: vec![kind_of(&kind)?.form()],
            terms: Default::default(),
        },
    );
    let the = the.as_str();
    let the = keyword(the.strip_prefix('/').unwrap_or(the));
    Some(apply("claim", vec![head, the]))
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
            let option = member(&held, "option");
            let optional = option.is_some();
            // A claim's record holds no record: a member's type is a word
            // or a set, and what nests deeper is none.
            let kind = match option.unwrap_or(held) {
                kind @ Value::String(_) => kind_of(&kind)?,
                Value::Composite(cases) if cases.kind() == CompositeKind::Set => {
                    kind_of(&Value::Composite(cases))?
                }
                _ => return None,
            };
            fields.push((name, Field { kind, optional }));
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
