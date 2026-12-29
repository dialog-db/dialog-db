//! The value of a definition written as text, for the tests that write one no
//! rule compiles to.

use super::{Definition, NamedDefinition, word};
use crate::Value;
use crate::corpus::Composite;

/// The value `text` says: `( )` a list, `[ ]` a tuple, `#{ }` a set, `{ }` a
/// map whose `:name` keys are text. `'x`, `` `x `` and `~x` are the lists they
/// abbreviate, `:name` is an entity and any other word a symbol.
///
/// # Panics
///
/// Where `text` says no value.
pub fn value(text: &str) -> Value {
    let mut rest = text;
    let value = parse(&mut rest);
    assert!(rest.trim().is_empty(), "{rest:?} is left of {text:?}");
    value
}

pub(super) fn symbol(name: &str) -> Value {
    word::symbol(name).expect("a symbol")
}

pub(super) fn list(items: Vec<Value>) -> Value {
    Value::Composite(Composite::list(items).expect("a list"))
}

fn until(rest: &mut &str, close: char) -> Vec<Value> {
    let mut items = Vec::new();
    loop {
        *rest = rest.trim_start();
        if let Some(after) = rest.strip_prefix(close) {
            *rest = after;
            return items;
        }
        items.push(parse(rest));
    }
}

fn parse(rest: &mut &str) -> Value {
    *rest = rest.trim_start();
    for (mark, word) in [("'", "quote"), ("`", "quasiquote"), ("~", "unquote")] {
        if let Some(after) = rest.strip_prefix(mark) {
            *rest = after;
            return list(vec![symbol(word), parse(rest)]);
        }
    }
    if let Some(after) = rest.strip_prefix("#{") {
        *rest = after;
        return Value::Composite(Composite::set(until(rest, '}')).expect("a set"));
    }
    if let Some(after) = rest.strip_prefix('(') {
        *rest = after;
        return list(until(rest, ')'));
    }
    if let Some(after) = rest.strip_prefix('[') {
        *rest = after;
        return Value::Composite(Composite::tuple(until(rest, ']')).expect("a tuple"));
    }
    if let Some(after) = rest.strip_prefix('{') {
        *rest = after;
        let items = until(rest, '}');
        let entries = items.chunks(2).map(|entry| {
            let key = match &entry[0] {
                Value::Entity(name) => Value::String(name.as_str().trim_end_matches(':').into()),
                key => key.clone(),
            };
            (key, entry[1].clone())
        });
        return Value::Composite(Composite::map(entries.collect::<Vec<_>>()).expect("a map"));
    }
    if let Some(after) = rest.strip_prefix('"') {
        let (text, after) = after.split_once('"').expect("a closed text");
        *rest = after;
        return Value::String(text.into());
    }
    let end = rest
        .find(|c: char| c.is_whitespace() || "(){}[]".contains(c))
        .unwrap_or(rest.len());
    let (word, after) = rest.split_at(end);
    *rest = after;
    if let Some(name) = word.strip_prefix(':') {
        return word::keyword(name).expect("a keyword");
    }
    if let Ok(natural) = word.parse::<u128>() {
        return Value::UnsignedInt(natural);
    }
    if word.starts_with(|c: char| c == '-' || c.is_ascii_digit()) {
        if let Ok(integer) = word.parse::<i128>() {
            return Value::SignedInt(integer);
        }
        if let Ok(float) = word.parse::<f64>() {
            return Value::Float(float);
        }
    }
    match word {
        "true" => Value::Boolean(true),
        "false" => Value::Boolean(false),
        _ if word.contains(':') => Value::Entity(word.parse().expect("an entity")),
        _ if word.contains('/') => Value::Symbol(word.parse().expect("a symbol")),
        _ => symbol(word),
    }
}

/// The definition `text` says, in its canonical form under its name, whether or
/// not it is one that runs.
///
/// # Panics
///
/// Where `text` says no definition.
pub fn named(text: &str) -> NamedDefinition {
    let definition = Definition::read(&value(text)).expect("a definition");
    definition.named().expect("a canonical form")
}

/// `value` as [`value`] reads it, on one line, its long texts cut short.
pub fn shown(value: &Value) -> String {
    super::error::shown(value)
}
