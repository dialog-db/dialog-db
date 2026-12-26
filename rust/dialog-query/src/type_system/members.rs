//! The types a reader gives the members of a composite.
//!
//! A read of a value written as a map or a list types what it takes out
//! of it: `{:m (text ?v)}` reads a record whose `:m` is a text. The type of
//! the value itself says only that it is a map. [`Members`] says the rest,
//! so that a read of a relation of one value elects among the records whose
//! members it reads, as it elects a plain value among those of its type.

use std::cmp::Ordering;

use crate::corpus::{Value, encode_value_owned};
use crate::matching::reads_several;
use crate::pattern::Pattern;
use crate::term::Term;
use crate::type_system::{Primitive, Type};
use crate::types::Any;
use dialog_corpus::CompositeKind;

/// The types of the members of a composite: which composite it is, and each
/// member that has a type. A member left out is of any type, and may not be
/// there. Never empty.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Members {
    kind: CompositeKind,
    typed: Vec<(Place, Member)>,
}

/// Where a member stands in its composite.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Place {
    /// Under a key of a map.
    Key(Value),
    /// At a position of a tuple or a list.
    Item(usize),
}

/// What a member is.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Member {
    /// A value of a type. One that may be absent may be left out.
    Value(Type),
    /// A composite with members of its own.
    Within(Members),
}

impl Members {
    /// The types `pattern`, a map or a list, gives its members, where
    /// `kind` says the type of each of its leaves. `None` where it types
    /// none of them, or is no map or list.
    pub(crate) fn of(
        pattern: &Pattern,
        kind: &impl Fn(&Term<Any>) -> Option<Type>,
    ) -> Option<Self> {
        let member = |part: &Pattern| match part {
            Pattern::Term(Term::Constant(value)) => Some(Member::of_value(value)),
            Pattern::Term(term) => kind(term).filter(says_type).map(Member::Value),
            part => Self::of(part, kind).map(Member::Within),
        };
        let (kind, typed) = match pattern {
            Pattern::Term(_) => return None,
            Pattern::Map(map) => (
                CompositeKind::Map,
                map.entries()
                    .iter()
                    .filter_map(|(key, part)| Some((Place::Key(key.clone()), member(part)?)))
                    .collect::<Vec<_>>(),
            ),
            Pattern::List(list) => (
                list.kind(),
                list.items()
                    .iter()
                    .enumerate()
                    .filter_map(|(at, part)| Some((Place::Item(at), member(part)?)))
                    .collect(),
            ),
        };
        (!typed.is_empty()).then_some(Self { kind, typed })
    }

    /// The types of the members of `value`, a composite written out. `None`
    /// for any other value, and for one with no member.
    pub(crate) fn of_value(value: &Value) -> Option<Self> {
        let Value::Composite(composite) = value else {
            return None;
        };
        let kind = composite.kind();
        let typed: Vec<_> = match kind {
            CompositeKind::Map => composite
                .entries()
                .map(|(key, value)| (Place::Key(key), Member::of_value(&value)))
                .collect(),
            CompositeKind::Tuple | CompositeKind::List => composite
                .items()
                .enumerate()
                .map(|(at, value)| (Place::Item(at), Member::of_value(&value)))
                .collect(),
            _ => Vec::new(),
        };
        (!typed.is_empty()).then_some(Self { kind, typed })
    }

    /// Whether `value` is this composite, with a value of its type at each
    /// member that has one.
    pub(crate) fn admits(&self, value: &Value) -> bool {
        let Value::Composite(composite) = value else {
            return false;
        };
        composite.kind() == self.kind
            && self.typed.iter().all(|(place, member)| match place {
                Place::Key(key) => match composite.get(key).as_slice() {
                    [] => member.may_be_absent(),
                    [value] => member.admits(value),
                    _ => false,
                },
                Place::Item(at) => composite
                    .items()
                    .nth(*at)
                    .is_some_and(|value| member.admits(&value)),
            })
    }

    /// Both constraints. `None` where no composite is of both kinds.
    pub(crate) fn meet(&self, other: &Self) -> Option<Self> {
        if self.kind != other.kind {
            return None;
        }
        let mut met = self.clone();
        for typed in &other.typed {
            if !met.typed.contains(typed) {
                met.typed.push(typed.clone());
            }
        }
        Some(met)
    }

    /// Whether every constraint of this is one of `other`'s.
    pub(crate) fn implied_by(&self, other: &Self) -> bool {
        self.kind == other.kind && self.typed.iter().all(|typed| other.typed.contains(typed))
    }
}

/// Whether `kind` tells one present value from another.
fn says_type(kind: &Type) -> bool {
    kind.refinement().is_some() || kind.primitive_part().required() != Primitive::ALL
}

impl Member {
    /// The type of `value`, written out: a number is met by the same
    /// number of any type (#1145).
    fn of_value(value: &Value) -> Self {
        match Members::of_value(value) {
            Some(members) => Self::Within(members),
            None if value.data_type().is_number() => Self::Value(Type::from(Primitive::NUMBERS)),
            None => Self::Value(Type::from(value.data_type())),
        }
    }

    fn may_be_absent(&self) -> bool {
        matches!(self, Self::Value(kind) if kind.is_optional())
    }

    /// Whether `value` is one a pattern with this member takes: a type
    /// reads a member only where it reads the value it is, so `(natural
    /// ?v)` does not take a `4.3`, except one that reads several numbers as
    /// one through a view.
    fn admits(&self, value: &Value) -> bool {
        match self {
            Self::Within(members) => members.admits(value),
            Self::Value(kind) => kind.view(value.clone()).is_some_and(|read| {
                read.same_number(value) || (kind.refinement().is_some() && reads_several(kind))
            }),
        }
    }
}

impl PartialOrd for Members {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Members {
    fn cmp(&self, other: &Self) -> Ordering {
        let kind = |members: &Self| members.kind as u8;
        kind(self)
            .cmp(&kind(other))
            .then_with(|| self.typed.cmp(&other.typed))
    }
}

impl PartialOrd for Place {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Place {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Key(one), Self::Key(other)) => {
                encode_value_owned(one).cmp(&encode_value_owned(other))
            }
            (Self::Item(one), Self::Item(other)) => one.cmp(other),
            (Self::Key(_), Self::Item(_)) => Ordering::Less,
            (Self::Item(_), Self::Key(_)) => Ordering::Greater,
        }
    }
}

impl PartialOrd for Member {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Member {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Value(one), Self::Value(other)) => one.cmp(other),
            (Self::Within(one), Self::Within(other)) => one.cmp(other),
            (Self::Value(_), Self::Within(_)) => Ordering::Less,
            (Self::Within(_), Self::Value(_)) => Ordering::Greater,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::corpus::Type as Kind;
    use crate::pattern::MapPattern;
    use dialog_corpus::Composite;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    fn text(value: &str) -> Value {
        Value::String(value.into())
    }

    fn map(entries: &[(&str, Value)]) -> Value {
        let entries = entries
            .iter()
            .map(|(key, value)| (text(key), value.clone()));
        Value::Composite(Composite::map(entries).expect("a map"))
    }

    fn typed(name: &str, kind: Type) -> Pattern {
        Pattern::Term(Term::typed_var(name.to_string(), kind))
    }

    fn pattern(entries: &[(&str, Pattern)]) -> Pattern {
        let entries = entries.iter().map(|(key, part)| (text(key), part.clone()));
        Pattern::Map(MapPattern::new(entries).expect("a pattern"))
    }

    fn members(entries: &[(&str, Pattern)]) -> Option<Members> {
        Members::of(&pattern(entries), &|term| term.kind())
    }

    fn string() -> Type {
        Type::from(Kind::String)
    }

    #[dialog_common::test]
    fn it_admits_a_record_whose_members_are_of_their_types() {
        let read = members(&[("m", typed("v", string()))]).expect("a typed member");
        assert!(read.admits(&map(&[("m", text("a"))])));
        assert!(read.admits(&map(&[("m", text("a")), ("n", text("b"))])));
        assert!(!read.admits(&map(&[("m", Value::Boolean(true))])));
        assert!(!read.admits(&map(&[("n", text("a"))])));
        assert!(!read.admits(&text("a")));
    }

    #[dialog_common::test]
    fn it_admits_a_record_without_a_member_that_may_be_absent() {
        let read = members(&[("m", typed("v", string().optional()))]).expect("a typed member");
        assert!(read.admits(&map(&[("n", text("a"))])));
        assert!(read.admits(&map(&[("m", text("a"))])));
        assert!(!read.admits(&map(&[("m", Value::Boolean(true))])));
    }

    #[dialog_common::test]
    fn it_says_nothing_of_a_pattern_that_types_no_member() {
        let any = Type::from(Primitive::ALL);
        for part in [
            Pattern::Term(Term::var("v")),
            typed("v", any.clone()),
            typed("v", any.optional()),
        ] {
            assert_eq!(members(&[("m", part)]), None);
        }
    }

    #[dialog_common::test]
    fn it_types_what_is_within_a_member() {
        let within = pattern(&[("a", typed("v", string()))]);
        let read = members(&[("m", within)]).expect("a typed member");
        assert!(read.admits(&map(&[("m", map(&[("a", text("x"))]))])));
        assert!(!read.admits(&map(&[("m", map(&[("a", Value::Boolean(true))]))])));
        assert!(!read.admits(&map(&[("m", text("x"))])));
    }

    #[dialog_common::test]
    fn it_types_the_items_of_a_tuple_by_their_places() {
        let items = [Pattern::Term(Term::var("any")), typed("v", string())];
        let read = Members::of(&Pattern::tuple(items), &|term| term.kind()).expect("typed");
        let pair = |one: Value, two: Value| {
            Value::Composite(Composite::tuple([one, two]).expect("a tuple"))
        };
        assert!(read.admits(&pair(Value::Boolean(true), text("a"))));
        assert!(!read.admits(&pair(text("a"), Value::Boolean(true))));
        let list = Composite::list([text("a"), text("b")]).expect("a list");
        assert!(!read.admits(&Value::Composite(list)));
    }

    #[dialog_common::test]
    fn it_reads_a_number_as_the_number_it_is() {
        let natural = Type::from(Kind::UnsignedInt);
        let read = members(&[("m", typed("v", natural))]).expect("a typed member");
        assert!(read.admits(&map(&[("m", Value::UnsignedInt(4))])));
        assert!(read.admits(&map(&[("m", Value::Float(4.0))])));
        assert!(!read.admits(&map(&[("m", Value::Float(4.3))])));
    }

    #[dialog_common::test]
    fn it_meets_two_records_as_one_with_the_members_of_both() {
        let one = members(&[("m", typed("v", string()))]).expect("typed");
        let other = members(&[("n", typed("w", string()))]).expect("typed");
        let met = one.meet(&other).expect("both are maps");
        assert!(met.admits(&map(&[("m", text("a")), ("n", text("b"))])));
        assert!(!met.admits(&map(&[("m", text("a"))])));
        assert!(one.implied_by(&met) && !met.implied_by(&one));

        let tuple = Members::of(&Pattern::tuple([typed("v", string())]), &|term| term.kind());
        assert_eq!(one.meet(&tuple.expect("typed")), None);
    }
}
