//! The plain value a core form is, under the two layouts measured:
//! the one `form-value-design.md` part 4 proposed, and the one decided
//! on 2026-12-24 (#1573), a list and a tuple as two kinds of value.

use std::str::FromStr;

use anyhow::{Result, anyhow, bail};
use dialog_corpus::{Composite, Relation, Value};

/// What a call `(f a)` and a tuple `[a b]` are as values.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Layout {
    /// The design's part 4: `[a b]` is the one kind of sequence; `(f a)`
    /// is the map `{() [f a]}`.
    Proposed,
    /// Decided: `(f a)` is a list and `[a b]` is a tuple, two kinds of
    /// value, and neither holds a mark. `dialog-corpus` has one kind of
    /// sequence today, so here the list is that kind and a tuple is
    /// modelled as `{[] [a b]}`, a stand-in no other value is. What is
    /// one value and what is two is as a fourth kind would have it; the
    /// references themselves are not those a fourth kind would give,
    /// and [`weight`] counts a tuple as the sequence it would be.
    TwoKinds,
}

/// The symbol a word is: itself where it has a domain, of the empty
/// domain otherwise.
pub fn sym(name: &str) -> Result<Value> {
    let domain = name
        .split_once('/')
        .is_some_and(|(domain, _)| !domain.is_empty());
    let spelled = if domain {
        name.to_string()
    } else {
        format!("/{name}")
    };
    Ok(Value::Symbol(Relation::from_str(&spelled).map_err(
        |error| anyhow!("`{name}` is no symbol: {error}"),
    )?))
}

/// The word a symbol is, without the mark of the empty domain.
pub fn word(value: &Value) -> Option<&str> {
    match value {
        Value::Symbol(relation) => {
            let spelled = relation.as_str();
            Some(spelled.strip_prefix('/').unwrap_or(spelled))
        }
        _ => None,
    }
}

pub fn text(value: &str) -> Value {
    Value::String(value.to_string())
}

fn composite(made: Result<Composite, dialog_corpus::CompositeError>) -> Result<Value> {
    Ok(Value::from(made.map_err(|error| anyhow!("{error}"))?))
}

/// A map. A key held twice is refused: the value would hold one of the
/// two entries only.
pub fn map(entries: Vec<(Value, Value)>) -> Result<Value> {
    for (at, (key, _)) in entries.iter().enumerate() {
        if matches!(key, Value::Composite(_)) {
            bail!("a map's key that is a list, a map or a set");
        }
        if entries[..at].iter().any(|(other, _)| other == key) {
            bail!("a map that holds one key twice: {key:?}");
        }
    }
    composite(Composite::map(entries))
}

/// A set. A member given twice is refused, so the writer never loses
/// one without saying so.
pub fn set(members: Vec<Value>) -> Result<Value> {
    for (at, member) in members.iter().enumerate() {
        if members[..at].contains(member) {
            bail!("a set given one member twice: {}", shown(member));
        }
    }
    composite(Composite::set(members))
}

pub fn list(items: Vec<Value>) -> Result<Value> {
    composite(Composite::list(items))
}

/// `(operator part ...)`.
pub fn call(layout: Layout, parts: Vec<Value>) -> Result<Value> {
    match layout {
        Layout::Proposed => map(vec![(sym("()")?, list(parts)?)]),
        Layout::TwoKinds => list(parts),
    }
}

/// `[item ...]`.
pub fn tuple(layout: Layout, items: Vec<Value>) -> Result<Value> {
    match layout {
        Layout::Proposed => list(items),
        Layout::TwoKinds => map(vec![(sym("[]")?, list(items)?)]),
    }
}

/// What a value is as a form.
pub enum Form {
    Call(Vec<Value>),
    Tuple(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Set(Vec<Value>),
    Scalar(Value),
}

/// The form `value` is under `layout`.
pub fn form(layout: Layout, value: &Value) -> Form {
    let Value::Composite(composite) = value else {
        return Form::Scalar(value.clone());
    };
    if composite.is_list() {
        let items = composite.items().collect();
        return match layout {
            Layout::Proposed => Form::Tuple(items),
            Layout::TwoKinds => Form::Call(items),
        };
    }
    if composite.is_set() {
        return Form::Set(composite.items().collect());
    }
    let entries: Vec<(Value, Value)> = composite.entries().collect();
    if let [(key, Value::Composite(parts))] = entries.as_slice()
        && parts.is_list()
    {
        let mark = match layout {
            Layout::Proposed => "()",
            Layout::TwoKinds => "[]",
        };
        if word(key) == Some(mark) {
            let items = parts.items().collect();
            return match layout {
                Layout::Proposed => Form::Call(items),
                Layout::TwoKinds => Form::Tuple(items),
            };
        }
    }
    Form::Map(entries)
}

/// The bytes a value is stored as.
pub fn bytes(value: &Value) -> Vec<u8> {
    match value {
        Value::Composite(composite) => composite.to_bytes().into_owned(),
        other => other.to_bytes(),
    }
}

/// The bytes a value would be stored as under `layout`: its own, but
/// under [`Layout::TwoKinds`] with each tuple counted as the plain
/// sequence of its items, which is what a kind of its own would cost
/// if it is framed as today's list is.
pub fn weight(layout: Layout, value: &Value) -> Result<usize> {
    Ok(match layout {
        Layout::Proposed => bytes(value).len(),
        Layout::TwoKinds => bytes(&unmarked(value)?).len(),
    })
}

/// `value` with each stand-in for a tuple replaced by the sequence it
/// stands for.
fn unmarked(value: &Value) -> Result<Value> {
    match form(Layout::TwoKinds, value) {
        Form::Call(items) | Form::Tuple(items) => {
            list(items.iter().map(unmarked).collect::<Result<_>>()?)
        }
        Form::Set(members) => {
            // Two members that differ only as a list and a tuple of the
            // same items would be one here; the measure keeps both by
            // not building the set.
            let mut unique: Vec<Value> = Vec::new();
            for member in members.iter().map(unmarked).collect::<Result<Vec<_>>>()? {
                if !unique.contains(&member) {
                    unique.push(member);
                }
            }
            set(unique)
        }
        Form::Map(entries) => map(entries
            .iter()
            .map(|(key, value)| Ok((key.clone(), unmarked(value)?)))
            .collect::<Result<_>>()?),
        Form::Scalar(value) => Ok(value),
    }
}

/// A value in the notation's own marks, to be read by a person.
pub fn shown(value: &Value) -> String {
    match form(Layout::Proposed, value) {
        Form::Call(parts) => match parts.as_slice() {
            [operator, part] if word(operator) == Some("quote") => format!("'{}", shown(part)),
            [operator, part] if word(operator) == Some("quasiquote") => {
                format!("`{}", shown(part))
            }
            [operator, part] if word(operator) == Some("unquote") => format!("~{}", shown(part)),
            [operator, part] if word(operator) == Some("...") => format!("... {}", shown(part)),
            _ => format!("({})", each(&parts)),
        },
        Form::Tuple(items) => format!("[{}]", each(&items)),
        Form::Set(members) => format!("#{{{}}}", each(&members)),
        Form::Map(entries) => format!(
            "{{{}}}",
            entries
                .iter()
                .map(|(key, value)| {
                    let key = match key {
                        Value::String(name) => format!(":{name}"),
                        other => shown(other),
                    };
                    format!("{key} {}", shown(value))
                })
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Form::Scalar(value) => match &value {
            Value::Symbol(_) => word(&value).unwrap_or_default().to_string(),
            Value::Entity(entity) => match entity.as_str().strip_suffix(':') {
                Some(name) if !name.contains(':') => format!(":{name}"),
                _ => entity.as_str().to_string(),
            },
            Value::String(text) => format!("{text:?}"),
            Value::Boolean(flag) => flag.to_string(),
            Value::UnsignedInt(natural) => natural.to_string(),
            Value::SignedInt(integer) => integer.to_string(),
            Value::Float(float) => format!("{float:?}"),
            other => format!("{other:?}"),
        },
    }
}

fn each(values: &[Value]) -> String {
    values.iter().map(shown).collect::<Vec<_>>().join(" ")
}
