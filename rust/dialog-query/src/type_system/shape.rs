//! The shapes a type's values have.
//!
//! `[4 ?x]` reads tuples of two whose first member is a number, as `4` reads
//! numbers and `?v` of a type the values of it. A read of one value elects
//! among the values its type reads, so the shape a rule takes a value apart
//! by is part of the type of the variable that holds it: a value of another
//! shape is passed over before one is elected, and hides none.

use crate::corpus::{Type as ValueType, Value};
use crate::matching::reads_several;
use crate::pattern::Pattern;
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
    /// What tells this shape from another, made when it is first asked. A
    /// blank's type may hold a shape itself, so one shape can stand in many
    /// places of another: it is told by this wherever it stands, and not by
    /// what it holds.
    digest: OnceLock<Reference>,
}

impl ValueShape {
    /// The shape of `pattern`, each of its variables of the type it declares.
    pub(crate) fn of(pattern: &Pattern) -> Self {
        let leaves = Cell::new(0);
        Self {
            blanks: pattern.map_terms(&|term| {
                let kind = match term {
                    Term::Constant(value) => Some(Type::of_equal(value)),
                    // An interval is checked by the comparison that proved
                    // it, after a value is elected, as a plain read's is.
                    variable => variable.kind().map(|kind| kind.without_interval()),
                };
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
            digest: OnceLock::new(),
        }
    }

    /// The members of a type a value of this shape is of.
    pub(crate) fn membership(&self) -> Primitive {
        match &self.blanks {
            Pattern::Map(_) => Primitive::from(ValueType::Map),
            Pattern::List(list) if list.is_tuple() => Primitive::from(ValueType::Tuple),
            Pattern::List(_) => Primitive::from(ValueType::List),
            Pattern::Term(_) => Primitive::ALL,
        }
    }

    /// Whether `value` is of this shape.
    pub fn admits(&self, value: &Value) -> bool {
        // An `Err` is a part this release cannot take apart: the value is
        // left to the premise that does.
        self.blanks.unify(value, &mut Match::new()).unwrap_or(true)
    }

    fn digest(&self) -> &Reference {
        self.digest
            .get_or_init(|| Value::String(format!("{:?}", self.blanks)).reference())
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

    fn tuple(items: impl IntoIterator<Item = Value>) -> anyhow::Result<Value> {
        Ok(Value::Composite(Composite::tuple(items)?))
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
}
