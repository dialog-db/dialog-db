//! The shapes a type's values have.
//!
//! `[4 ?x]` reads tuples of two whose first member is a number, as `4` reads
//! numbers and `?v` of a type the values of it. A read of one value elects
//! among the values its type reads, so the shape a rule takes a value apart
//! by is part of the type of the variable that holds it: a value of another
//! shape is passed over before one is elected, and hides none.

use crate::corpus::{Type as ValueType, Value};
use crate::matching::reads_several;
use crate::pattern::{MapPattern, MapPatternError, Pattern};
use crate::selection::Match;
use crate::term::Term;
use crate::type_system::{Primitive, Type};
use crate::types::Any;
use merkle_reference::Reference;
use std::cell::Cell;
use std::cmp::Ordering;
use std::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::hash::{Hash, Hasher};
use std::sync::OnceLock;

/// A pattern of leaves, each of the type of what stands there: a value is of
/// the shape where the pattern takes it apart. What the values are, and
/// whether two of them are one, is no part of it.
pub struct ValueShape {
    blanks: Pattern,
    /// The members a type states a record of, a key and the type of what
    /// stands under it; empty for a shape that a rule's premises say.
    stated: Vec<(Value, Type)>,
    /// What tells this shape from another, made when it is first asked. A
    /// blank's type may hold a shape itself, so one shape can stand in many
    /// places of another: it is told by this wherever it stands, and not by
    /// what it holds.
    digest: OnceLock<Reference>,
    /// How many leaves are looked at, at most, to tell whether a value is of
    /// this shape: its own, and those of each shape a leaf's type holds.
    checks: usize,
}

impl ValueShape {
    /// The shape of `pattern`, each of its variables of the type it declares.
    pub(crate) fn of(pattern: &Pattern) -> Self {
        let leaves = Cell::new(0);
        let checks = Cell::new(1_usize);
        Self {
            blanks: pattern.of_any_members().map_terms(&|term| {
                let kind = match term {
                    Term::Constant(value) => Some(Type::of_equal(value)),
                    // An interval is checked by the comparison that proved
                    // it, after a value is elected, as a plain read's is.
                    variable => variable.kind().map(|kind| kind.without_interval()),
                };
                let within = kind.as_ref().map_or(0, Type::shape_checks);
                checks.set(checks.get().saturating_add(1).saturating_add(within));
                match kind {
                    // Within a pattern a variable takes the number its type
                    // reads and no other, and a blank takes one its type
                    // reads as another. So such a leaf has a name of its own.
                    Some(kind) if term.name().is_some() && reads_several(&kind) => {
                        leaves.set(leaves.get() + 1);
                        Term::typed_var(format!("leaf{}", leaves.get()), kind)
                    }
                    Some(kind) => Term::<Any>::blank().with_kind(kind),
                    None => Term::blank(),
                }
            }),
            stated: Vec::new(),
            digest: OnceLock::new(),
            checks: checks.get(),
        }
    }

    /// The maps that hold, under each key of `members`, a value of its type,
    /// or no entry where that type admits absence. Other entries are let
    /// through. A member is read as a pattern's variable reads it.
    ///
    /// Unlike the shape a rule's premises say, this one is part of the type
    /// as it is written and stored.
    pub(crate) fn record(
        members: impl IntoIterator<Item = (Value, Type)>,
    ) -> Result<Self, MapPatternError> {
        let pattern = MapPattern::new(members.into_iter().map(|(key, kind)| {
            // Named, as a variable written there would be: a blank takes a
            // number that its type reads as another.
            let member = Term::<Any>::typed_var("member", kind.without_interval());
            (key, Pattern::Term(member))
        }))?;
        let stated = pattern
            .entries()
            .iter()
            .filter_map(|(key, member)| match member {
                Pattern::Term(member) => Some((key.clone(), member.kind()?)),
                _ => None,
            })
            .collect();
        let shape = Self::of(&Pattern::Map(pattern.with_rest(Term::blank())));
        Ok(Self { stated, ..shape })
    }

    /// The members of the record a type states, in the order a map holds
    /// their keys; empty for a shape that a rule's premises say.
    pub(crate) fn stated(&self) -> &[(Value, Type)] {
        &self.stated
    }

    /// [`Self::of`], or where that takes more than `most` checks, the shape
    /// of `pattern` alone, of whatever its variables hold. The records that
    /// their types state are kept: a rule writes each of them.
    pub(crate) fn within(pattern: &Pattern, most: usize) -> Self {
        let shape = Self::of(pattern);
        if shape.checks <= most {
            return shape;
        }
        Self::of(&pattern.map_terms(&|term| match (term, term.kind()) {
            (Term::Variable { .. }, Some(kind)) if kind.has_shape() => {
                term.clone().with_kind(kind.of_stated_shapes())
            }
            _ => term.clone(),
        }))
    }

    pub(crate) fn checks(&self) -> usize {
        self.checks
    }

    /// The members of a type a value of this shape is of.
    pub(crate) fn membership(&self) -> Primitive {
        match &self.blanks {
            Pattern::Map(_) => Primitive::from(ValueType::Map),
            Pattern::List(list) if list.is_tuple() => Primitive::from(ValueType::Tuple),
            // A set is typed as a list is.
            Pattern::List(_) | Pattern::Set(_) => Primitive::from(ValueType::List),
            Pattern::Term(_) => Primitive::ALL,
        }
    }

    /// Whether `value` is of this shape.
    pub fn admits(&self, value: &Value) -> bool {
        // An `Err` is a part this release cannot take apart: the value is
        // left to the premise that does.
        self.blanks.unify(value, &mut Match::new()).unwrap_or(true)
    }

    /// `value` with each part as the type this shape has there reads it, or
    /// `None` where that type reads nothing of a part. A value taken apart
    /// otherwise is as it was, and [`Self::admits`] tells.
    pub(crate) fn reading(&self, value: &Value) -> Option<Value> {
        self.blanks.viewed(value)
    }

    fn digest(&self) -> &Reference {
        self.digest.get_or_init(|| {
            let stated = match self.stated.is_empty() {
                true => "",
                false => "stated ",
            };
            Value::String(format!("{stated}{:?}", self.blanks)).reference()
        })
    }
}

impl Debug for ValueShape {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "ValueShape({:?})", self.digest())
    }
}

impl Display for ValueShape {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(&self.blanks, f)
    }
}

impl PartialEq for ValueShape {
    fn eq(&self, other: &Self) -> bool {
        self.digest() == other.digest()
    }
}

impl Eq for ValueShape {}

impl Hash for ValueShape {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.digest().hash(state);
    }
}

impl PartialOrd for ValueShape {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ValueShape {
    fn cmp(&self, other: &Self) -> Ordering {
        self.digest().cmp(other.digest())
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::constraint::{Constraint, Equality};
    use crate::corpus::Composite;
    use crate::premise::Premise;
    use crate::rule::types::TypeEnv;
    use std::sync::Arc;

    fn tuple(items: impl IntoIterator<Item = Value>) -> anyhow::Result<Value> {
        Ok(Value::Composite(Composite::tuple(items)?))
    }

    fn map(entries: impl IntoIterator<Item = (Value, Value)>) -> anyhow::Result<Value> {
        Ok(Value::Composite(Composite::map(entries)?))
    }

    /// Past the bound a shape is read without what a rule's premises say of
    /// its members, and still with the record a member's type states.
    #[dialog_common::test]
    fn it_keeps_a_stated_record_past_the_bound() -> anyhow::Result<()> {
        let stated = ValueShape::record([(text("x"), Type::from(ValueType::String))])?;
        let inferred = ValueShape::of(&Pattern::Map(
            MapPattern::new([(text("y"), Pattern::Term(Term::blank()))])?.with_rest(Term::blank()),
        ));
        let both = Type::from(ValueType::Map)
            .with_shape(Arc::new(stated))
            .and_then(|kind| kind.with_shape(Arc::new(inferred)))
            .expect("a type of both shapes");
        let holding = Pattern::Map(MapPattern::new([(
            text("held"),
            Pattern::Term(Term::<Any>::typed_var("held", both)),
        )])?);
        let holds = |value: Value| map([(text("held"), value)]);
        let bare = holds(map([(text("x"), text("a"))])?)?;
        let other = holds(map([(text("x"), number(1)), (text("y"), number(1))])?)?;

        let whole = ValueShape::within(&holding, usize::MAX);
        assert!(!whole.admits(&bare));
        assert!(!whole.admits(&other));
        let bounded = ValueShape::within(&holding, 1);
        assert!(bounded.admits(&bare));
        assert!(!bounded.admits(&other));
        Ok(())
    }

    fn number(number: u128) -> Value {
        Value::UnsignedInt(number)
    }

    fn text(text: &str) -> Value {
        Value::String(text.to_string())
    }

    /// `[4 ?x]` and `'[4 5]` type a variable by the same shape but for what
    /// `?x` is: tuples of two whose first member is a number.
    #[dialog_common::test]
    fn it_types_a_variable_by_the_shape_it_is_equal_to() -> anyhow::Result<()> {
        let written = tuple([number(4), number(5)])?;
        let pattern = Pattern::tuple([Term::Constant(number(4)), Term::<Any>::var("x")]);
        for (shape, open) in [(pattern, true), (Pattern::from(written), false)] {
            let equality = Equality::between(Pattern::from(Term::<Any>::var("v")), shape);
            let types = TypeEnv::infer(&[Premise::from(Constraint::Equality(equality))])?;
            let kind = types.get("v").expect("typed").clone();
            for (value, stands) in [
                (tuple([number(4), number(5)])?, true),
                (tuple([number(6), Value::Float(1.5)])?, true),
                (tuple([number(4), text("a")])?, open),
                (tuple([text("a"), number(5)])?, false),
                (tuple([number(4)])?, false),
                (tuple([number(4), number(5), number(6)])?, false),
                (number(4), false),
            ] {
                assert_eq!(kind.reads(&value), stands, "{kind} of {value:?}");
                assert_eq!(kind.admits(&value), stands, "{kind} of {value:?}");
            }
        }
        Ok(())
    }

    /// A member is the number it is: a natural takes a `4` of a record, and
    /// no `4.3`, which it reads as a `4` where it stands alone.
    #[dialog_common::test]
    fn it_takes_a_number_within_a_shape_as_the_number_it_is() -> anyhow::Result<()> {
        let natural = Type::from(ValueType::UnsignedInt);
        let shape = ValueShape::of(&Pattern::tuple([
            Term::<Any>::typed_var("x", natural.clone()),
            Term::typed_var("x", natural),
        ]));
        assert!(shape.admits(&tuple([number(4), number(5)])?));
        assert!(!shape.admits(&tuple([number(4), Value::Float(4.3)])?));
        assert!(!shape.admits(&tuple([number(4), text("a")])?));
        Ok(())
    }

    /// A record's type takes the maps that hold a value of each member's
    /// type, whatever else they hold, and an optional member may be missing.
    #[dialog_common::test]
    fn it_takes_the_records_a_type_states() -> anyhow::Result<()> {
        let map = |entries: &[(&str, Value)]| -> anyhow::Result<Value> {
            let entries = entries.iter().map(|(key, held)| (text(key), held.clone()));
            Ok(Value::Composite(Composite::map(entries)?))
        };
        let record = ValueShape::record([
            (text("y"), Type::from(ValueType::UnsignedInt).optional()),
            (text("x"), Type::from(ValueType::String)),
        ])?;
        for (value, held) in [
            (map(&[("x", text("a"))])?, true),
            (map(&[("x", text("a")), ("y", number(1))])?, true),
            (map(&[("x", text("a")), ("z", number(1))])?, true),
            (map(&[("x", text("a")), ("y", text("b"))])?, false),
            (map(&[("x", text("a")), ("y", Value::Float(4.3))])?, false),
            (map(&[("x", number(1))])?, false),
            (map(&[("y", number(1))])?, false),
            (map(&[])?, false),
            (tuple([number(1), number(2)])?, false),
            (number(7), false),
        ] {
            assert_eq!(record.admits(&value), held, "{value:?}");
        }
        Ok(())
    }

    /// A set, written out or taken apart, is of the shape of every set, alone
    /// or within a value: which part holds a member is no question of a type.
    #[dialog_common::test]
    fn it_takes_any_set_for_a_set() -> anyhow::Result<()> {
        use crate::pattern::SetPart;
        let set = |items: &[u128]| -> anyhow::Result<Value> {
            let items = items.iter().copied().map(number);
            Ok(Value::Composite(Composite::set(items)?))
        };
        let parted = Pattern::set([
            SetPart::one(Term::Constant(number(4))),
            SetPart::run(Term::<Any>::typed_var("r", Type::from(ValueType::List))),
        ])?;
        let Value::Composite(written) = set(&[4, 5])? else {
            anyhow::bail!("a set is a composite");
        };
        for pattern in [parted, Pattern::holding(&written).expect("a pattern")] {
            let shape = ValueShape::of(&pattern);
            let within = ValueShape::of(&Pattern::tuple([pattern]));
            for (value, stands) in [
                (set(&[4, 5])?, true),
                (set(&[6])?, true),
                (set(&[])?, true),
                (tuple([number(4), number(5)])?, false),
                (number(4), false),
            ] {
                assert_eq!(shape.admits(&value), stands, "{shape} of {value:?}");
                let held = tuple([value])?;
                assert_eq!(within.admits(&held), stands, "{within} of {held:?}");
            }
        }
        Ok(())
    }

    /// A variable of the pattern each item of a run matches holds the tuple
    /// of what it took of them. That is no type of what stands in an item.
    #[dialog_common::test]
    fn it_types_no_item_of_a_run_by_what_the_run_took() -> anyhow::Result<()> {
        use crate::pattern::ListPattern;
        let taken = Type::from(ValueType::Tuple);
        let each = Pattern::tuple([
            Term::Constant(number(4)),
            Term::<Any>::typed_var("x", taken),
        ]);
        let shape = ValueShape::of(&Pattern::List(
            ListPattern::tuple(Vec::<Pattern>::new()).with_each(each),
        ));
        for (items, stands) in [
            (vec![tuple([number(4), text("a")])?], true),
            (
                vec![
                    tuple([number(6), number(5)])?,
                    tuple([number(4), text("a")])?,
                ],
                true,
            ),
            (vec![], true),
            (vec![tuple([text("a"), number(5)])?], false),
            (vec![tuple([number(4), number(5)])?, number(5)], false),
        ] {
            let value = tuple(items)?;
            assert_eq!(shape.admits(&value), stands, "{shape} of {value:?}");
        }
        Ok(())
    }

    /// `?v0` is equal to two maps that each hold `?v1`, which is equal to two
    /// that each hold `?v2`, and so on: what a peer may write. The shapes of
    /// the first look at a bounded number of leaves, the same whatever order
    /// the premises are in, and take the value the rule does.
    #[dialog_common::test]
    fn it_bounds_the_shapes_a_rule_uses_many_times_over() -> anyhow::Result<()> {
        use crate::pattern::MapPattern;
        const LEVELS: usize = 60;
        let key = |key: &str| Value::String(key.to_string());
        let mut premises = Vec::new();
        for level in 0..LEVELS {
            for beside in ["k0", "k1"] {
                let map = MapPattern::new([
                    (
                        key("a"),
                        Pattern::from(Term::<Any>::var(format!("v{}", level + 1))),
                    ),
                    (key(beside), Pattern::from(Term::<Any>::blank())),
                ])?
                .with_rest(Term::<Any>::blank());
                premises.push(Premise::from(Constraint::Equality(Equality::between(
                    Pattern::from(Term::<Any>::var(format!("v{level}"))),
                    Pattern::Map(map),
                ))));
            }
        }
        let kind = |premises: &[Premise]| -> anyhow::Result<Type> {
            Ok(TypeEnv::infer(premises)?.get("v0").expect("typed").clone())
        };
        let forward = kind(&premises)?;
        assert!(forward.shape_checks() <= 2048, "{}", forward.shape_checks());
        premises.reverse();
        assert_eq!(forward, kind(&premises)?);
        let nest = |inmost: Value, levels: usize| -> anyhow::Result<Value> {
            (0..levels).try_fold(inmost, |held, _| {
                Ok(Value::Composite(Composite::map([
                    (key("a"), held),
                    (key("k0"), number(0)),
                    (key("k1"), number(1)),
                ])?))
            })
        };
        assert!(forward.admits(&nest(number(4), LEVELS)?));
        assert!(!forward.admits(&nest(number(4), 1)?));
        assert!(!forward.admits(&number(4)));
        Ok(())
    }
}
