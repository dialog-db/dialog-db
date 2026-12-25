//! Why a value is no definition, and why a definition has no value.

use std::fmt;

use thiserror::Error;

use crate::corpus::{CompositeError, CompositeKind, Value};

/// A part of the grammar, as an error names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    /// `(deduce {…})` or `(induce {…})`.
    Definition,
    /// The set under `:when`, `:assert` or `:retract`.
    Set,
    /// A premise.
    Premise,
    /// What a rule concludes, asserts or retracts.
    Write,
    /// The layer of a fact.
    Layer,
    /// How a write stands beside other values: `claim/one` or `claim/many`.
    WritePick,
    /// The relation of a fact.
    Relation,
    /// A relation's name, `:domain/name`.
    Attribute,
    /// A variable, a blank or a constant.
    Term,
    /// What stands where a value does.
    Shape,
    /// A constant that is no composite, or a variable under a quasiquote.
    Key,
    /// What stands after `...`, and last.
    Rest,
    /// `(count ?0)`.
    Fold,
}

impl fmt::Display for Part {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Part::Definition => "a definition, `(deduce {…})` or `(induce {…})`",
            Part::Set => "a set",
            Part::Premise => {
                "a premise: a fact `(layer pick {…})`, `(input name output)`, `(type term)` or a node of a form, `(keyword term)`"
            }
            Part::Write => "a fact to write, `(layer pick {:the … :of … :is …})`",
            Part::Layer => {
                "a layer: a name such as `:memory`, `_` or a variable. A conclusion of a \
                 `deduce` has `_`, and a write of an `induce` has not"
            }
            Part::WritePick => "`claim/one` or `claim/many`, the two a write has",
            Part::Relation => "a relation, `:domain/name` or `{:domain … :name … :by :position}`",
            Part::Attribute => "the name of a relation, `:domain/name`",
            Part::Term => "a term: `?0`, `_`, `(type ?0)`, `(type _)` or a constant, a type being a word such as \
                 `text` or cases such as `[:done :todo]`",
            Part::Shape => {
                "a value: a term, `{…}`, `[…]`, `(option …)`, `(quote …)` or `(quasiquote …)`"
            }
            Part::Key => "a key of a record, a constant that is no composite, or one variable or `_` under a quasiquote",
            Part::Rest => "`...` before the last item, with a variable or `_` after it, or `{?0 ?1}` in a map under a quasiquote",
            Part::Fold => {
                "a fold of a variable, `(count ?0)`, `(distinct ?0)` or `(list ?0 by ?1)`, and none \
                 in a retraction"
            }
        })
    }
}

/// Why a value is no [`Definition`](super::Definition).
#[derive(Clone, Debug, PartialEq, Error)]
pub enum ReadError {
    /// Something else stands where the grammar has `expected`.
    #[error("{found} is not {expected}")]
    Expected {
        /// What the grammar has there.
        expected: Part,
        /// What stands there, cut short where it is long.
        found: String,
    },
    /// A struct of the grammar holds a key it does not have.
    #[error("{form} has no key {key}")]
    UnknownKey {
        /// The form whose struct it is.
        form: &'static str,
        /// The key.
        key: String,
    },
    /// A struct of the grammar, or a record, holds a key with two values.
    #[error("{form} has the key {key} more than once")]
    Twice {
        /// The form whose struct it is.
        form: &'static str,
        /// The key.
        key: String,
    },
    /// A part is written in another way than the one a definition has for it.
    #[error("{found} is written another way in a definition: {instead}")]
    Spelling {
        /// The part, cut short where it is long.
        found: String,
        /// How it is written.
        instead: &'static str,
    },
    /// A part that a pattern may be written with and the grammar has no words
    /// for. That it is of a newer release is said of its version alone
    /// ([`NamedError::Newer`](super::NamedError::Newer)).
    #[error("{found} has {what}, which a stored rule cannot say")]
    Unsaid {
        /// The part, cut short where it is long.
        found: String,
        /// What it has.
        what: &'static str,
    },
    /// A struct of the grammar lacks a key.
    #[error("{form} has no `:{key}`")]
    Missing {
        /// The form whose struct it is.
        form: &'static str,
        /// The key.
        key: &'static str,
    },
    /// A rule writes nothing, or says so with an empty set.
    #[error(
        "{form} has an empty `:{key}`: a rule writes at least one fact, and leaves out a set of none"
    )]
    Empty {
        /// The form whose struct it is.
        form: &'static str,
        /// The key.
        key: &'static str,
    },
}

impl ReadError {
    pub(super) fn expected(expected: Part, found: &Value) -> Self {
        ReadError::Expected {
            expected,
            found: shown(found),
        }
    }

    pub(super) fn unsaid(found: &Value, what: &'static str) -> Self {
        ReadError::Unsaid {
            found: shown(found),
            what,
        }
    }

    pub(super) fn spelling(found: &Value, instead: &'static str) -> Self {
        ReadError::Spelling {
            found: shown(found),
            instead,
        }
    }
}

/// `value` for a message, in the notation's marks and cut short after about
/// 200 bytes.
pub(super) fn shown(value: &Value) -> String {
    let mut text = String::new();
    show(value, &mut text);
    text
}

const LENGTH: usize = 200;

fn show(value: &Value, text: &mut String) {
    let Value::Composite(composite) = value else {
        let word = match value {
            Value::Symbol(symbol) => {
                let name = symbol.as_str();
                name.strip_prefix('/').unwrap_or(name).to_string()
            }
            Value::Entity(entity) => match super::word::named(entity) {
                Some(name) if !name.contains(':') => format!(":{name}"),
                _ => entity.to_string(),
            },
            Value::String(held) => {
                let end = held.char_indices().nth(LENGTH).map(|(end, _)| end);
                format!("{:?}", &held[..end.unwrap_or(held.len())])
            }
            Value::Bytes(_) | Value::Record(_) => "bytes".to_string(),
            Value::Boolean(held) => held.to_string(),
            Value::UnsignedInt(held) => held.to_string(),
            Value::SignedInt(held) => held.to_string(),
            Value::Float(held) => format!("{held:?}"),
            other => format!("{other:?}"),
        };
        text.push_str(&word);
        return;
    };
    let (open, close) = match composite.kind() {
        CompositeKind::Map => ("{", "}"),
        CompositeKind::Set => ("#{", "}"),
        CompositeKind::Tuple => ("[", "]"),
        CompositeKind::List => ("(", ")"),
    };
    text.push_str(open);
    let parts: Box<dyn Iterator<Item = Value>> = if composite.is_map() {
        Box::new(composite.entries().flat_map(|(key, value)| [key, value]))
    } else {
        Box::new(composite.items())
    };
    for (at, part) in parts.enumerate() {
        if at > 0 {
            text.push(' ');
        }
        if text.len() > LENGTH {
            text.push('…');
            break;
        }
        show(&part, text);
    }
    text.push_str(close);
}

/// Why a [`Definition`](super::Definition) has no value.
#[derive(Clone, Debug, PartialEq, Error)]
pub enum WriteError {
    /// A part holds what the grammar has no spelling for.
    #[error("{found} is not {expected}")]
    Unwritable {
        /// What the grammar has there.
        expected: Part,
        /// What the definition holds there.
        found: String,
    },
    /// A list with a variable in it holds what has no spelling there. Under a
    /// backtick `?0`, `_` and `...` are a variable, a blank and the rest, and
    /// any other part is data.
    #[error(
        "{0} cannot stand under a backtick: `?0`, `_` and `...` are no data there, and no part is \
         optional"
    )]
    Quoted(String),
    /// A list with a variable in it holds one with a type, which is data under
    /// a backtick.
    #[error(
        "{0} cannot stand under a backtick: name the variable there, `?0`, and say its type in a \
         premise beside it, `(text ?0)`"
    )]
    QuotedType(String),
    /// [`WriteError::QuotedType`] under `unless`. It holds one premise, and
    /// outside it the type would say something else.
    #[error(
        "{0} cannot stand under a backtick, and `unless` has no room for a premise of its type: \
         conclude the list and the type in a rule of their own, and say `unless` of what that \
         concludes"
    )]
    AbsentQuotedType(String),
    /// A name is too long to be a symbol or an entity, or holds what neither
    /// does.
    #[error("{0:?} is no name of a variable, a formula or a relation")]
    Name(String),
    /// A record names a key twice.
    #[error("a record has the key {0} more than once")]
    Twice(String),
    /// A rule writes nothing.
    #[error("a rule writes at least one fact")]
    Empty,
    /// The value is one the store does not hold.
    #[error(transparent)]
    Composite(#[from] CompositeError),
}

/// Why a rule has no canonical value.
#[derive(Debug, PartialEq, Error)]
pub enum CanonicalError {
    /// It holds what no value says.
    #[error(transparent)]
    Write(#[from] WriteError),
    /// Telling its variables apart takes more than is done for one rule: it
    /// is very large, or many of them do the same.
    #[error(
        "it takes too much to number the variables of the rule: split it, or remove premises \
         that say again what others say"
    )]
    Alike,
    /// It is larger than a definition is stored.
    #[error(
        "it is {size} bytes, and a definition is at most {}",
        super::named::SIZE
    )]
    Large {
        /// How large it is.
        size: usize,
    },
    /// Its value is not one that reads back.
    #[error("its value does not read back: {0}")]
    Unread(Box<ReadError>),
}

impl From<CompositeError> for CanonicalError {
    fn from(error: CompositeError) -> Self {
        CanonicalError::Write(error.into())
    }
}
