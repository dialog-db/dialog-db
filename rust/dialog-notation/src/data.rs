//! Data: what a syntax tree is kept in.
//!
//! A tree is kept as the composite value Dialog-DB has
//! ([`Composite`]): a map, a tuple, a list, a set, or a value that is
//! neither. Nothing here knows what a piece of syntax means, or that there is
//! syntax: which value a [`Syntax`](crate::Syntax) is
//! ([`Syntax::value`](crate::Syntax::value)) is said a layer above.
//!
//! | data | Dialog-DB value | referenced under |
//! |---|---|---|
//! | text | `Value::String` | `text:` |
//! | number | natural, integer, float: one number, kept under the narrowest | the number type |
//! | truth | `Value::Boolean` | `boolean:` |
//! | entity | `Value::Entity` | `entity:` |
//! | symbol, of a domain or of none | `Value::Symbol`, `xyz.todo/text`, `/todo` | `symbol:` |
//! | list | a `Value::Composite` that is a list | the list type |
//! | map | a `Value::Composite` that is a map keyed by text | the map type |
//!
//! The composite gives what a layout of the notation's own gave before
//! it: a name that is the merkle reference of the parts, which no
//! layout of the bytes moves; and one byte string for one piece of
//! data, whatever order a map's entries were given in.
//!
//! What is left here is what the notation adds: how a name is spelled
//! as a symbol, and a map whose keys are names, each held once
//! ([`Entries`]). The composite holds a key once for each value it is
//! given; the notation refuses a key given twice.

use std::str::FromStr;

use std::cmp::Ordering;

use dialog_corpus::{Composite, CompositeError, Relation, Value};

use crate::Error;

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what}: {error}"))
}

/// Text.
pub fn text(text: impl Into<String>) -> Value {
    Value::String(text.into())
}

/// The symbol a name is: itself where it has a domain, and of no
/// domain otherwise. A symbol of no domain is one however it is written,
/// `todo` or `/todo`.
pub fn symbol(name: &str) -> Result<Value, Error> {
    let spelled = match name.strip_prefix('/') {
        _ if domain(name) => name.to_string(),
        Some(bare) if !bare.is_empty() => name.to_string(),
        _ => format!("/{name}"),
    };
    Relation::from_str(&spelled)
        .map(Value::Symbol)
        .map_err(|error| refused("not a symbol", error))
}

/// A symbol's name as written: without the `/` of no domain.
pub fn spelled(value: &Value) -> Option<String> {
    match value {
        Value::Symbol(relation) => {
            let spelled = relation.to_string();
            Some(match spelled.strip_prefix('/') {
                Some(name) if !domain(&spelled) => name.to_string(),
                _ => spelled,
            })
        }
        _ => None,
    }
}

/// The entity a URI is.
pub fn entity(uri: &str) -> Result<Value, Error> {
    dialog_corpus::Entity::from_str(uri)
        .map(Value::Entity)
        .map_err(|error| refused("not an entity", error))
}

/// A tuple of `items`. Refused only for what a composite cannot hold: a
/// float that is not a number, or composites nested past the composite's
/// depth.
pub fn tuple(items: impl IntoIterator<Item = Value>) -> Result<Value, Error> {
    Composite::tuple(items)
        .map(Value::from)
        .map_err(|error| Error::Refused(error.to_string()))
}

/// The set of `members`, each once, in the order a stored set keeps
/// them. Refused only for what a composite cannot hold.
#[cfg(feature = "repository")]
pub fn set(members: impl IntoIterator<Item = Value>) -> Result<Value, Error> {
    Composite::set(members)
        .map(Value::from)
        .map_err(|error| Error::Refused(error.to_string()))
}

/// A map of `entries`, in whatever order. A key is text, and one given
/// twice is refused.
pub fn map<K: Into<String>>(entries: impl IntoIterator<Item = (K, Value)>) -> Result<Value, Error> {
    Entries::new(entries)
        .map_err(|key| Error::Refused(format!("the key {key} is given twice")))?
        .value()
}

/// A map whose keys are names, each the text it is written as.
pub fn record<'a>(fields: impl IntoIterator<Item = (&'a str, Value)>) -> Result<Value, Error> {
    map(fields)
}

/// The map `value` is, when it is a composite map keyed by text with no
/// key twice. A value that is no such map is not one.
pub fn entries(value: &Value) -> Result<Option<Entries>, Error> {
    let Value::Composite(composite) = value else {
        return Ok(None);
    };
    if !composite.is_map() {
        return Ok(None);
    }
    let mut held = Vec::with_capacity(composite.len());
    for (key, value) in composite.entries() {
        match key {
            Value::String(key) => held.push((key, value)),
            _ => return Ok(None),
        }
    }
    Entries::new(held)
        .map(Some)
        .map_err(|key| Error::Read(format!("a map holds the key {key} more than once")))
}

/// The members of the tuple, the list or the set `value` is: a set's in the order
/// it keeps them.
pub fn items(value: &Value) -> Result<Option<Vec<Value>>, Error> {
    match value {
        Value::Composite(composite) if !composite.is_map() => Ok(Some(composite.items().collect())),
        _ => Ok(None),
    }
}

/// What a map holds under the name `field`.
pub fn field<'a>(map: &'a Entries, field: &str) -> Option<&'a Value> {
    map.get(field)
}

/// The entries of a map whose keys are text, each held once, in the
/// order dag-cbor writes a map's keys: the shorter first, and two of one
/// length by their bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Entries {
    entries: Vec<(String, Value)>,
}

fn order(left: &str, right: &str) -> Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

impl Entries {
    /// The map of `entries`, in whatever order they come. Refuses a key
    /// given twice, answering with it.
    pub fn new<K: Into<String>>(
        entries: impl IntoIterator<Item = (K, Value)>,
    ) -> Result<Self, String> {
        let mut entries: Vec<(String, Value)> = entries
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect();
        entries.sort_by(|(left, _), (right, _)| order(left, right));
        if let Some(pair) = entries.windows(2).find(|pair| pair[0].0 == pair[1].0) {
            return Err(pair[1].0.clone());
        }
        Ok(Self { entries })
    }

    /// The value under `key`, if the map holds it.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.entries
            .binary_search_by(|(held, _)| order(held, key))
            .ok()
            .map(|index| &self.entries[index].1)
    }

    /// The entries, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.entries
            .iter()
            .map(|(key, value)| (key.as_str(), value))
    }

    /// The composite value this map is kept as.
    pub fn value(&self) -> Result<Value, Error> {
        Composite::map(
            self.entries
                .iter()
                .map(|(key, value)| (Value::String(key.clone()), value.clone())),
        )
        .map(Value::from)
        .map_err(refusal)
    }
}

fn refusal(error: CompositeError) -> Error {
    Error::Refused(error.to_string())
}

/// Whether a name is written with a domain: something stands before
/// its first `/`. `/`, the operator, and `//` are names of none.
fn domain(name: &str) -> bool {
    name.split_once('/')
        .is_some_and(|(domain, _)| !domain.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn natural(n: u64) -> Value {
        Value::UnsignedInt(n.into())
    }

    #[test]
    fn it_names_a_map_whatever_order_its_entries_came_in() -> Result<(), Error> {
        let one = record([("a", natural(1)), ("b", natural(2))])?;
        let other = record([("b", natural(2)), ("a", natural(1))])?;
        assert_eq!(one, other);
        assert_eq!(one.reference(), other.reference());
        assert_ne!(
            one.reference(),
            record([("a", natural(1)), ("b", natural(3))])?.reference()
        );
        let map = entries(&one)?.expect("a map");
        assert_eq!(field(&map, "b"), Some(&natural(2)));
        assert_eq!(field(&map, "c"), None);
        Ok(())
    }

    #[test]
    fn it_spells_a_name_of_no_domain_and_reads_it_back() -> Result<(), Error> {
        for name in ["todo", "xyz.todo", "xyz.todo/text", "?x", "+", "/", "", "_"] {
            assert_eq!(spelled(&symbol(name)?).as_deref(), Some(name));
        }
        assert_ne!(symbol("")?, symbol("/")?);
        Ok(())
    }

    /// A map's key is text: a name as it is written, or any text.
    #[test]
    fn it_keys_a_map_by_text() -> Result<(), Error> {
        let pair = tuple([natural(1), natural(2)])?;
        let kept = map([
            ("pair", pair.clone()),
            ("xyz.todo/text", text("attribute")),
            ("N1", Value::Boolean(true)),
        ])?;
        let read = entries(&kept)?.expect("a map");
        assert_eq!(read.get("pair"), Some(&pair));
        assert_eq!(field(&read, "xyz.todo/text"), Some(&text("attribute")));
        assert_eq!(read.get("N1"), Some(&Value::Boolean(true)));
        assert_eq!(items(&pair)?, Some(vec![natural(1), natural(2)]));
        assert!(matches!(
            map([("a", natural(1)), ("a", natural(2))]),
            Err(Error::Refused(_))
        ));
        Ok(())
    }

    /// The natural 3 and the float 3.0 are one number to Dialog-DB, so
    /// they are one piece of data: one name and one byte string.
    #[test]
    fn it_keeps_one_number_one_way() -> Result<(), Error> {
        let natural = tuple([natural(3)])?;
        let float = tuple([Value::Float(3.0)])?;
        assert_eq!(natural.reference(), float.reference());
        assert_eq!(natural, float);
        Ok(())
    }

    #[test]
    fn it_refuses_a_key_twice() {
        assert!(matches!(
            record([("a", natural(1)), ("a", natural(2))]),
            Err(Error::Refused(_))
        ));
    }
}
