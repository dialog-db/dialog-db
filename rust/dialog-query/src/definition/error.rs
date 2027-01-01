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
    /// How a write stands beside other values: `dialog/claim-one` or `dialog/claim-many`.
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
    /// What stands under `:names`.
    Names,
    /// What stands under `:among`.
    Listed,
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
            Part::WritePick => "`dialog/claim-one` or `dialog/claim-many`, the two a write has",
            Part::Relation => "a relation, `:domain/name` or `{:domain … :name … :by :position}`",
            Part::Attribute => "the name of a relation, `:domain/name`",
            Part::Term => "a term: `?0`, `_`, `(type ?0)`, `(type _)`, `(integer 4)` or a constant, a type being a word such as \
                 `text` or cases such as `#[:done :todo]`, and a constant with a type a number",
            Part::Shape => {
                "a value: a term, `{…}`, `[…]`, `(option …)`, `(quote …)` or `(quasiquote …)`"
            }
            Part::Key => "a key of a record, a constant that is no composite, or one variable or `_` under a quasiquote",
            Part::Rest => "`...` before the last item, with a variable or `_` after it, or `{?0 ?1}` in a map under a quasiquote",
            Part::Listed => "the values a relation lists, `[:low :high]`: at least one, each a constant, in a read by `dialog/claim-max` or `dialog/claim-min` or in a write of an `induce`",
            Part::Names => "what the names of a rule mean, `{:app/name #{{:the … :many … :type …}}}`: a map of at least one name, with no `*` and no `!`, to the set of its claims, and left out where there is none",
            Part::Fold => {
                "a fold of a variable, `(count ?0)`, `(distinct ?0)`, `(max ?0)`, `(min ?0)`, `(max ?0 \
                 by ?1)`, `(min ?0 by ?1)` or `(list ?0 by ?1)`, a `max` or a `min` with `as` and \
                 what it has to be, which names no variable, after it, and none in a retraction"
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
    /// What a query of its own finds is gathered in a way that this release
    /// does not know: a later one's.
    #[error("{0} is no way to gather what a query finds that this release knows")]
    UnknownGather(String),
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
         optional or a number with a type"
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
    /// A number is said to be of a type that does not have it.
    #[error("{0} is no number: its type does not have it")]
    NotHeld(String),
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

/// Why a rule built in Rust is no [`Definition`](super::Definition).
#[derive(Clone, Debug, Error, PartialEq)]
pub enum BuildError {
    /// One of its premises says what the grammar does not have.
    #[error("the premise `{premise}` has no primitive form: {why}")]
    Premise {
        /// The premise, as the engine shows it.
        premise: String,
        /// What it says.
        why: Unsayable,
    },
    /// One of the facts it writes says what the grammar does not have.
    #[error("the write of `{the}` has no primitive form: {why}")]
    Write {
        /// The relation written.
        the: String,
        /// What it says.
        why: Unsayable,
    },
    /// The rule as a whole does.
    #[error("the rule has no primitive form: {0}")]
    Rule(Unsayable),
}

/// What a rule built in Rust can say and the grammar cannot.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum Unsayable {
    /// A concept under `unless` whose facts are of several entities, or may be
    /// missing, by their relations.
    #[error(
        "it says of {} that they do not hold together, and one `unless` says so of facts of one \
         entity, each with a value that is there. Conclude them as one relation with a rule of \
         its own, and leave that out",
        .0.join(" and ")
    )]
    Together(Vec<String>),
    /// A term that may be absent, for a field that is required.
    #[error("the field `{0}` is required and its term may be absent")]
    MayBeAbsent(String),
    /// A record or a list, for a field whose value is of a concept.
    #[error("the value of `{0}` is of a concept, so it is an entity and has no parts")]
    ShapedEntity(String),
    /// A read of the cause of a claim.
    #[error("it reads the cause of a claim")]
    Cause,
    /// A read of a field in the layer a slot names, with the slot left
    /// unbound: it reads the facts stored in each layer, which `_` does not
    /// say, since `_` reads what rules conclude too.
    #[error("it reads a field in each layer, and binds no variable to the layer")]
    UnboundLayer,
    /// A layer that is no entity.
    #[error("{0} is no layer")]
    Layer(String),
    /// A channel, for what a deductive rule concludes.
    #[error("it concludes a fact in a channel, which lasts one invocation")]
    ChannelConclusion,
    /// A relation that is a variable.
    #[error("its relation is a variable")]
    VariableRelation,
    /// A relation that is no name.
    #[error("{0} is no relation")]
    Relation(String),
    /// A type there is no word for.
    #[error("there is no word for the type {0}")]
    Type(String),
    /// A blank of another type than its field is declared as.
    #[error("the field `{0}` is declared of one type and left blank under another")]
    TwoTypes(String),
    /// A type of the fallback of a `coalesce`, where it may be missing.
    #[error(
        "it falls back on `?{0}`, which may be missing, and says its type. Say the type where \
         `?{0}` is read"
    )]
    TypeOfMissing(String),
    /// A constant, and a type said of it or of its relation that it is not of.
    #[error("{0} is not of the type {1}")]
    NotOfType(String, String),
    /// An `unless` of what holds in every match.
    #[error("it always holds, so an `unless` of it never does")]
    Always,
    /// A fold but `count`, `distinct`, `list`, `max` and `min` of a variable.
    #[error(
        "it folds with `{0}`, and a rule writes a `count`, a `distinct`, a `list`, a `max` or a `min` \
         of a variable"
    )]
    Fold(String),
    /// The type of a part of a list, where a premise beside it would say
    /// something else: under `unless`, or in what may be absent.
    #[error(
        "it says the type of a part of a list, {0}, and has no room for a premise of it. Conclude \
         the list and the type as one relation with a rule of its own, and read that"
    )]
    TypeInList(String),
    /// What has no spelling in a list that holds a variable.
    #[error("{0} is no part of a list")]
    PartOfList(String),
    /// A set built by what a premise compares with it, where a set in a premise
    /// is taken apart.
    #[error("it builds the set in {0}, and a set in a premise is taken apart")]
    Pattern(String),
    /// Relations a rule needs another to derive.
    #[error("it needs a rule to derive {0}")]
    Needs(String),
    /// The engine's quotient of a number read as a float and one that may be
    /// whole, or the other way round.
    #[error("it divides a number read as a float and one that is not: read both as a float")]
    WholeQuotient,
    /// What an effect fires on that is no relation.
    #[error("its `:on` names {0}, which is no relation")]
    Trigger(String),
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
        "it is {size} bytes, and a rule about syntax is at most {}",
        super::named::SIZE
    )]
    Large {
        /// How large it is.
        size: usize,
    },
    /// Its value is not one that reads back.
    #[error("its value does not read back: {0}")]
    Unread(Box<ReadError>),
    /// It is not a definition.
    #[error(transparent)]
    Read(#[from] ReadError),
    /// It is a value of a rule, and another one is the canonical one.
    #[error("it says a rule in another way than the one it is stored in")]
    Other,
}

impl From<CompositeError> for CanonicalError {
    fn from(error: CompositeError) -> Self {
        CanonicalError::Write(error.into())
    }
}
