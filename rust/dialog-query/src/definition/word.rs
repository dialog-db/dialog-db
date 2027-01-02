//! The words of the primitive forms, and the values they are.

use super::{Collection, Comparison, Pick};
use crate::corpus::{Entity, Type as ValueType, Value};
use crate::formula::name::{self as formula, NAMESPACE};
use dialog_corpus::Relation;
use std::fmt;

/// Opens a list that is a value as it stands.
pub(super) const QUOTE: &str = "quote";
/// Opens a list that is data with variables in it.
pub(super) const QUASIQUOTE: &str = "quasiquote";
/// Stands before what takes the rest.
pub(super) const REST: &str = "...";
/// Stands where nothing is said.
pub(super) const BLANK: &str = "_";
/// The type of every value, as a member of a record's type.
pub(super) const ANY: &str = "any";
/// Opens a value that may be absent.
pub(super) const OPTION: &str = "option";
/// What a gather gives, by its name.
const COLLECTIONS: [(&str, Collection); 6] = [
    ("dialog/count", Collection::Count),
    ("dialog/distinct", Collection::Distinct),
    ("dialog/list", Collection::List),
    ("dialog/first", Collection::First),
    ("dialog/max", Collection::Max),
    ("dialog/min", Collection::Min),
];

/// What the gather `name` gives.
pub(super) fn collection(name: &str) -> Option<Collection> {
    find(&COLLECTIONS, name)
}

/// What an author writes for the gather that gives `into`, `count`.
pub(super) fn gather_word(into: Collection) -> &'static str {
    collection_name(into).trim_start_matches("dialog/")
}

/// The name of the gather that gives `into`.
pub(super) fn collection_name(into: Collection) -> &'static str {
    match into {
        Collection::Count => COLLECTIONS[0].0,
        Collection::Distinct => COLLECTIONS[1].0,
        Collection::List => COLLECTIONS[2].0,
        Collection::First => COLLECTIONS[3].0,
        Collection::Max => COLLECTIONS[4].0,
        Collection::Min => COLLECTIONS[5].0,
    }
}

/// Opens a premise that must not hold.
pub(super) const UNLESS: &str = "unless";
/// Opens a fold to how many there are.
pub(super) const COUNT: &str = "count";
/// Opens a fold to a set.
pub(super) const DISTINCT: &str = "distinct";
/// Opens a fold to a sequence.
pub(super) const LIST: &str = "list";
/// Opens a fold to the greatest.
pub(super) const MAX: &str = "max";
/// Opens a fold to the least.
pub(super) const MIN: &str = "min";
/// Stands before the position of a `list` fold, and before what a `max` or
/// a `min` ranks by.
pub(super) const BY: &str = "by";

/// Stands before what the value a `max` or a `min` picks has to be.
pub(super) const AS: &str = "as";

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

/// The name of the variable `word` is.
pub(super) fn variable(word: &str) -> Option<&str> {
    word.strip_prefix('?').filter(|name| !name.is_empty())
}

/// Whether a symbol that [is a mark](is_mark) stands anywhere in `value`.
pub(super) fn holds_mark(value: &Value) -> bool {
    match value {
        Value::Composite(held) if held.is_map() => held
            .entries()
            .any(|(key, value)| is_mark(&key) || holds_mark(&value)),
        Value::Composite(held) => held.items().any(|item| holds_mark(&item)),
        value => is_mark(value),
    }
}

/// The types a term is said to be of, but a decimal of so many places.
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
    ("number", ValueType::Number),
    ("record", ValueType::Record),
];

/// The kinds of node a part of a form is asked to be, but `text`, which is the
/// type.
const NODES: [&str; 8] = [
    "keyword",
    "application",
    "list",
    "set",
    "map",
    "variable",
    "fact",
    "relation",
];

/// A kind of node the grammar has a word for: `keyword`, `list`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeWord(&'static str);

impl NodeWord {
    /// The kind `word` names. `None` where the grammar has none of the name.
    pub fn new(word: &str) -> Option<Self> {
        NODES.into_iter().find(|node| *node == word).map(NodeWord)
    }
}

impl fmt::Display for NodeWord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

const PICKS: [(&str, Pick); 4] = [
    ("dialog/claim-one", Pick::One),
    ("dialog/claim-many", Pick::Many),
    ("dialog/claim-max", Pick::Max),
    ("dialog/claim-min", Pick::Min),
];

const COMPARISONS: [(&str, Comparison); 6] = [
    ("dialog/=", Comparison::Equal),
    ("dialog/<", Comparison::Less),
    ("dialog/<=", Comparison::LessOrEqual),
    ("dialog/>", Comparison::Greater),
    ("dialog/>=", Comparison::GreaterOrEqual),
    ("dialog/starts-with", Comparison::StartsWith),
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

/// A type the grammar has a word for: `text`, `natural8`, `decimal` or
/// `decimal2`, a decimal of two places. It has none for a kind of composite,
/// a float of so many bits, or a type that is several.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TypeWord(ValueType);

impl TypeWord {
    /// The word of `kind`. `None` where the grammar has none.
    pub fn new(kind: ValueType) -> Option<Self> {
        let said = match kind {
            ValueType::DecimalPlaces(places) => {
                u64::from(places) <= dialog_number::MAX_DECIMAL_PLACES
            }
            kind => name(&TYPES, kind).is_some(),
        };
        said.then_some(TypeWord(kind))
    }

    /// The type it is.
    pub fn value_type(self) -> ValueType {
        self.0
    }

    /// Whether it is a type of numbers.
    pub fn is_number(self) -> bool {
        self.0.is_number()
    }

    /// The number this type has for `number`: a float the one nearest to it, and
    /// any other type `number` alone. `None` where it has none, as `natural`
    /// has none for `4.3` or `-4`, and a float none past its range.
    pub(super) fn held(self, number: &Value) -> Option<Value> {
        let seen = number.clone().viewed_as(self.0)?;
        if seen.same_number(number) {
            return Some(number.clone());
        }
        matches!(&seen, Value::Float(near) if near.is_finite()).then_some(seen)
    }

    /// The type `word` names.
    pub(super) fn read(word: &str) -> Option<Self> {
        if let Some(kind) = find(&TYPES, word) {
            return Some(TypeWord(kind));
        }
        let places: u32 = word.strip_prefix("decimal")?.parse().ok()?;
        // A number is written in one way: `decimal02` is no word.
        TypeWord::new(ValueType::DecimalPlaces(places)).filter(|kind| kind.to_string() == word)
    }
}

impl fmt::Display for TypeWord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            ValueType::DecimalPlaces(places) => write!(f, "decimal{places}"),
            kind => f.write_str(name(&TYPES, kind).unwrap_or_default()),
        }
    }
}

/// Whether `value` is a number.
pub(super) fn is_number(value: &Value) -> bool {
    value.data_type().is_number()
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
        Pick::One => "dialog/claim-one",
        Pick::Many => "dialog/claim-many",
        Pick::Max => "dialog/claim-max",
        Pick::Min => "dialog/claim-min",
    }
}

pub(super) fn is_equality(value: &Value) -> bool {
    matches!(value, Value::Symbol(is) if comparison(is.as_str()) == Some(Comparison::Equal))
}

pub(super) fn comparison(word: &str) -> Option<Comparison> {
    find(&COMPARISONS, word)
}

pub(super) fn comparison_name(comparison: Comparison) -> &'static str {
    match comparison {
        Comparison::Equal => "dialog/=",
        Comparison::Less => "dialog/<",
        Comparison::LessOrEqual => "dialog/<=",
        Comparison::Greater => "dialog/>",
        Comparison::GreaterOrEqual => "dialog/>=",
        Comparison::StartsWith => "dialog/starts-with",
    }
}

/// Whether `name` can name a formula: it is under `dialog/`, and no word of
/// the grammar that stands between two shapes.
pub(super) fn is_formula(name: &str) -> bool {
    name.strip_prefix(NAMESPACE)
        .is_some_and(|short| !short.is_empty() && !short.contains('/'))
        && comparison(name).is_none()
        && find(&PICKS, name).is_none()
        && collection(name).is_none()
}

/// Whether `name`, which stands between two shapes, is one of Dialog's
/// written in another way than a definition has it: short, `math-sum`, as the
/// engine spells it, `math/sum`, or with a `/` before it.
pub(super) fn is_respelled(name: &str) -> bool {
    if let Some(name) = name.strip_prefix('/') {
        return is_formula(name) || comparison(name).is_some() || is_respelled(name);
    }
    if !name.contains('/') {
        return !name.is_empty() && !name.starts_with('?') && name != BLANK && name != REST;
    }
    let full = format!("{NAMESPACE}{}", name.replacen('/', "-", 1));
    comparison(&full).is_some() || find(&PICKS, &full).is_some() || formula::engine(&full).is_some()
}
