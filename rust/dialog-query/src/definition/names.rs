//! What the names in a rule's templates mean: the claims of its author that
//! say so, kept beside the templates under `:names`.
//!
//! A template is written with short names, `:app/greeting`, and is used in
//! documents whose claims are not its author's. A name stays short in the
//! template, since only the forms it comes to say whether it names a relation
//! or is data, and what it means as a relation is here.

use super::word::{self, keyword};
use super::{Items, Part, ReadError, Shape, Term, Write, WriteError, Written};
use crate::corpus::{Draft, Value};
use dialog_corpus::Relation;
use std::collections::{BTreeMap, BTreeSet};

const NAMES: &str = "names";
const CLAIM: &str = "a claim of a name";

/// The claims of each name, by the name with no star and no `!`.
pub type Names = BTreeMap<String, Vec<Claimed>>;

/// `{:the … :many … :type …}`: a claim of a name, as its author's document
/// says it.
#[derive(Clone, Debug, PartialEq)]
pub struct Claimed {
    /// `:the`: the relation. A keyed collection is of a domain alone, the
    /// symbol `/app.todo.list`.
    pub the: Relation,
    /// `:many`: whether an entity has many values of it, as a name with a star
    /// says.
    pub many: bool,
    /// `:type`: the type of its value. What says a type is the notation's to
    /// read: here it is a value like any other.
    pub kind: Value,
}

/// `name` as [`Names`] has it, and whether it has a star: `app/tag` and `true`
/// of `app/tag*` and of `app/tag*!`.
fn bare(name: &str) -> (&str, bool) {
    let name = name.strip_suffix('!').unwrap_or(name);
    match name.strip_suffix('*') {
        Some(bare) => (bare, true),
        None => (name, false),
    }
}

/// The names under `value`, the map a rule has under `:names`.
pub(super) fn read(value: &Value) -> Result<Names, ReadError> {
    let Value::Composite(held) = value else {
        return Err(ReadError::expected(Part::Names, value));
    };
    let mut names = Names::new();
    for (name, claims) in held.is_map().then(|| held.entries()).into_iter().flatten() {
        let Value::String(name) = &name else {
            return Err(ReadError::expected(Part::Names, value));
        };
        if bare(name) != (name, false) || keyword(name).is_none() {
            return Err(ReadError::expected(Part::Names, value));
        }
        let claims = match &claims {
            Value::Composite(claims) if claims.is_set() => claims.items(),
            _ => return Err(ReadError::expected(Part::Names, value)),
        };
        let claims = claims.map(|claim| claimed(&claim));
        let claims = claims.collect::<Result<Vec<_>, _>>()?;
        if claims.is_empty() {
            return Err(ReadError::expected(Part::Names, value));
        }
        if names.insert(name.clone(), claims).is_some() {
            return Err(ReadError::Twice {
                form: "`:names`",
                key: name.clone(),
            });
        }
    }
    // One of none is left out.
    match names.is_empty() {
        true => Err(ReadError::expected(Part::Names, value)),
        false => Ok(names),
    }
}

fn claimed(value: &Value) -> Result<Claimed, ReadError> {
    let [the, many, kind] =
        super::read::fields(CLAIM, Part::Names, value, ["the", "many", "type"])?;
    let missing = |key| ReadError::Missing { form: CLAIM, key };
    let (the, many) = (
        the.ok_or_else(|| missing("the"))?,
        many.ok_or_else(|| missing("many"))?,
    );
    match (the, many) {
        (Value::Symbol(the), Value::Boolean(many)) => Ok(Claimed {
            the,
            many,
            kind: kind.ok_or_else(|| missing("type"))?,
        }),
        _ => Err(ReadError::expected(Part::Names, value)),
    }
}

impl Claimed {
    /// The value it is held as.
    pub fn value(&self) -> Result<Value, WriteError> {
        Ok(self.draft().value()?)
    }

    fn draft(&self) -> Draft {
        let entry = |key: &str, value| (Value::String(key.into()), Draft::Value(value));
        Draft::Map(vec![
            entry("the", Value::Symbol(self.the.clone())),
            entry("many", Value::Boolean(self.many)),
            entry("type", self.kind.clone()),
        ])
    }
}

/// The entry of `names` in a rule: none where there is none.
pub(super) fn write(names: &Names) -> Result<Option<(Value, Draft)>, WriteError> {
    let mut entries = Vec::new();
    for (name, claims) in names {
        if bare(name) != (name, false) || keyword(name).is_none() || claims.is_empty() {
            return Err(WriteError::Name(name.clone()));
        }
        let claims = claims.iter().map(Claimed::draft).collect();
        entries.push((Value::String(name.clone()), Draft::Set(claims)));
    }
    Ok((!entries.is_empty()).then(|| (Value::String(NAMES.into()), Draft::Map(entries))))
}

/// Leaves in `names` the claims of what `writes` name, each once: another says
/// nothing of the rule.
pub(super) fn settle(names: &mut Names, writes: &[Write]) {
    if names.is_empty() {
        return;
    }
    let mut written = BTreeSet::new();
    for write in writes {
        if let Written::Each(shape) = &write.is {
            in_shape(shape, &mut written);
        }
    }
    names.retain(|name, claims| {
        let mut kept: Vec<Claimed> = Vec::new();
        for claim in claims.drain(..) {
            if written.contains(&(name.clone(), claim.many)) && !kept.contains(&claim) {
                kept.push(claim);
            }
        }
        *claims = kept;
        !claims.is_empty()
    });
}

type Found = BTreeSet<(String, bool)>;

fn found(name: &str, written: &mut Found) {
    let (name, many) = bare(name);
    written.insert((name.to_string(), many));
}

/// The names in `shape`, as [`bare`] gives each.
fn in_shape(shape: &Shape, written: &mut Found) {
    match shape {
        Shape::Term(Term::Constant(value)) => in_value(value, written),
        Shape::Term(_) => {}
        Shape::Record {
            entries,
            each,
            rest,
        } => {
            for (key, held) in entries {
                in_key(key, written);
                in_shape(held, written);
            }
            if let Some(each) = each {
                in_shape(&each.1, written);
            }
            if let Some(rest) = rest {
                in_shape(rest, written);
            }
        }
        Shape::Tuple(Items { first, .. }) | Shape::List(Items { first, .. }) => {
            first.iter().for_each(|held| in_shape(held, written));
        }
        Shape::Optional(held) | Shape::Spread(held) => in_shape(held, written),
        Shape::Set(members) => members.iter().for_each(|held| in_shape(held, written)),
    }
}

fn in_value(value: &Value, written: &mut Found) {
    match value {
        Value::Entity(entity) => {
            if let Some(name) = word::named(entity) {
                found(name, written);
            }
        }
        Value::Composite(held) if held.is_map() => {
            for (key, held) in held.entries() {
                in_key(&key, written);
                in_value(&held, written);
            }
        }
        Value::Composite(held) => held.items().for_each(|held| in_value(&held, written)),
        _ => {}
    }
}

/// The key of a map is held as the text of its name.
fn in_key(key: &Value, written: &mut Found) {
    match key {
        Value::String(name) => found(name, written),
        key => in_value(key, written),
    }
}
