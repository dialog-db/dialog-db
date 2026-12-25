//! The words of the primitive forms, and the values they are.

use super::{Comparison, Pick};
use crate::Aggregator;
use crate::corpus::{Entity, Type as ValueType, Value};
use dialog_corpus::Relation;

/// Opens a list that is a value as it stands.
pub(super) const QUOTE: &str = "quote";
/// Opens a list that is data with variables in it.
pub(super) const QUASIQUOTE: &str = "quasiquote";
/// Opens a term inside a quasiquote.
pub(super) const UNQUOTE: &str = "unquote";
/// Stands before what takes the rest.
pub(super) const REST: &str = "...";
/// Stands where nothing is said.
pub(super) const BLANK: &str = "_";
/// Opens a value that may be absent.
pub(super) const OPTION: &str = "option";
/// Opens a premise that must not hold.
pub(super) const UNLESS: &str = "unless";
/// Stands before the position of a `list` fold.
pub(super) const BY: &str = "by";

/// The symbol a word of no domain is. `None` where it is too long for one, or
/// holds a zero byte.
pub(super) fn symbol(word: &str) -> Option<Value> {
    Relation::try_from(format!("/{word}"))
        .ok()
        .map(Value::Symbol)
}

/// The word of no domain `value` is.
pub(super) fn word(value: &Value) -> Option<&str> {
    match value {
        Value::Symbol(symbol) => symbol.as_str().strip_prefix('/'),
        _ => None,
    }
}

/// The entity `:name` is.
pub(super) fn keyword(name: &str) -> Option<Value> {
    format!("{name}:").parse().ok().map(Value::Entity)
}

/// The name of the keyword `entity` is.
pub(super) fn named(entity: &Entity) -> Option<&str> {
    entity.as_str().strip_suffix(':')
}

/// Whether `value` stands for something else than itself where a term does:
/// it is a symbol that reads as a variable, a blank or `...`.
pub(super) fn is_mark(value: &Value) -> bool {
    word(value).is_some_and(|word| word.starts_with('?') || word == BLANK || word == REST)
}

/// The types a term is said to be of.
const TYPES: [(&str, ValueType); 21] = [
    ("bytes", ValueType::Bytes),
    ("entity", ValueType::Entity),
    ("boolean", ValueType::Boolean),
    ("text", ValueType::String),
    ("symbol", ValueType::Symbol),
    ("natural", ValueType::UnsignedInt),
    ("integer", ValueType::SignedInt),
    ("float", ValueType::Float),
    ("decimal", ValueType::Decimal),
    ("natural8", ValueType::U8),
    ("natural16", ValueType::U16),
    ("natural32", ValueType::U32),
    ("natural64", ValueType::U64),
    ("natural128", ValueType::U128),
    ("integer8", ValueType::I8),
    ("integer16", ValueType::I16),
    ("integer32", ValueType::I32),
    ("integer64", ValueType::I64),
    ("integer128", ValueType::I128),
    ("float32", ValueType::F32),
    ("float64", ValueType::F64),
];

const PICKS: [(&str, Pick); 4] = [
    ("claim/one", Pick::One),
    ("claim/many", Pick::Many),
    ("claim/max", Pick::Max),
    ("claim/min", Pick::Min),
];

const COMPARISONS: [(&str, Comparison); 6] = [
    ("=", Comparison::Equal),
    ("<", Comparison::Less),
    ("<=", Comparison::LessOrEqual),
    (">", Comparison::Greater),
    (">=", Comparison::GreaterOrEqual),
    ("starts-with", Comparison::StartsWith),
];

const FOLDS: [(&str, Aggregator); 3] = [
    ("count", Aggregator::Count),
    ("distinct", Aggregator::Distinct),
    ("list", Aggregator::List),
];

/// What `word` names in `table`.
fn find<T: Copy>(table: &[(&str, T)], word: &str) -> Option<T> {
    table
        .iter()
        .find_map(|(name, what)| (*name == word).then_some(*what))
}

/// The word that names `what` in `table`.
fn name<T: Copy + PartialEq>(table: &[(&'static str, T)], what: T) -> Option<&'static str> {
    table
        .iter()
        .find_map(|(name, held)| (*held == what).then_some(*name))
}

pub(super) fn kind(word: &str) -> Option<ValueType> {
    find(&TYPES, word)
}

/// `None` for a type the grammar has no word for: a kind of composite, a
/// decimal of so many places, and the types that are several.
pub(super) fn kind_name(kind: ValueType) -> Option<&'static str> {
    name(&TYPES, kind)
}

/// The pick a symbol names.
pub(super) fn pick(value: &Value) -> Option<Pick> {
    match value {
        Value::Symbol(symbol) => find(&PICKS, symbol.as_str()),
        _ => None,
    }
}

pub(super) fn pick_name(pick: Pick) -> &'static str {
    match pick {
        Pick::One => "claim/one",
        Pick::Many => "claim/many",
        Pick::Max => "claim/max",
        Pick::Min => "claim/min",
    }
}

pub(super) fn comparison(word: &str) -> Option<Comparison> {
    find(&COMPARISONS, word)
}

pub(super) fn comparison_name(comparison: Comparison) -> &'static str {
    match comparison {
        Comparison::Equal => "=",
        Comparison::Less => "<",
        Comparison::LessOrEqual => "<=",
        Comparison::Greater => ">",
        Comparison::GreaterOrEqual => ">=",
        Comparison::StartsWith => "starts-with",
    }
}

pub(super) fn fold(word: &str) -> Option<Aggregator> {
    find(&FOLDS, word)
}

/// `None` for an aggregate no rule writes by.
pub(super) fn fold_name(fold: Aggregator) -> Option<&'static str> {
    name(&FOLDS, fold)
}

/// Whether `name` can name a formula: no word of the grammar that stands
/// between two shapes.
pub(super) fn is_formula(name: &str) -> bool {
    !name.is_empty()
        && comparison(name).is_none()
        && find(&PICKS, name).is_none()
        && name != BLANK
        && name != REST
        && !name.starts_with('?')
}
