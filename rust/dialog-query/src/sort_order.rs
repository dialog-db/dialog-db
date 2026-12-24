//! The variable a scan's output stream is sorted on.
//!
//! Every fact scan reads one of the three index orderings (EAV, AEV, VAE) and
//! yields entries in that index's key order. Which ordering it reads is decided
//! by which term positions are constrained: entity wins, then value, then
//! attribute (see `dialog-corpus` `selector_range`). The chosen ordering
//! sorts primarily by its first component, then its second, then its third; a
//! component that is already bound to a constant is fixed across the whole
//! scan, so the stream is effectively sorted on the first component that is
//! still a *variable*.
//!
//! [`SortOrder`] names that variable. It is the physical property a merge join
//! needs: two scans can be merge-joined on a variable only if both yield their
//! output sorted on it. The terms are all a plan has to go by, so it says which
//! reads may be merged. Whether a read answers in that order is asked again when
//! the merge runs. One that does not is joined as it streams, and the others are
//! held as far as they are read (`held_merge_join`), so what the merge answers is
//! in the order of that one. Where two do not, where the one that does not is an
//! optional field, and where rows are kept to one a place, the merge sorts them
//! first:
//!
//! | read | joined on | answers in its order |
//! |---|---|---|
//! | a relation, of one value or many | the entity | yes |
//! | a relation, its value written out or bound | the entity | yes |
//! | every relation of one entity | the relation | yes |
//! | an attribute concept, stored or derived | the entity | yes |
//! | a keyed collection's entry at one key | the entity | yes |
//! | a keyed collection's entries | the entity | no: the key leads |
//! | a relation some rule derives | either | no: as it is gathered |
//! | a relation of one entity, in a layer or not | the value | no: long values are led by a hash, and a layer's winner is met where its first claim is |
//! | a relation, the entity left blank | the value | no: the entity leads |
//! | a relation, its text by its beginning | the entity | no: the text leads |
//! | the relations of a domain | the entity | no: the relation leads |
//! | every relation, the value bound | the entity | no: the relation leads |
//!
//! A merge takes every step of a body, so what it answers is no input of
//! another merge but as a relation some rule derives: out of order as a fact,
//! and sorted by the read of its attribute concept.

use crate::attribute::Relation;
use crate::attribute::query::all::{AttributeQueryAll, selects_value_range};
use crate::attribute::query::dynamic::DynamicAttributeQuery;
use crate::types::{Any, Typed};
use crate::{Entity, Term};

/// The variable a scan's output is sorted on, or that it carries no useful
/// order (a fully-constrained point lookup, or an ordering led by a variable
/// the caller did not ask about).
///
/// This describes the *leading free dimension* of the index the scan reads: the
/// first of the ordering's components that is a variable rather than a bound
/// constant. A scan whose leading components are all bound to constants returns
/// at most the facts sharing those constants, in the order of whatever
/// component comes next; when that next component is also bound (a full point
/// lookup) there is no meaningful sort variable and the result is
/// [`None`](SortOrder::None).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SortOrder {
    /// Output is sorted on the named variable, ascending by its key encoding.
    On(String),
    /// Output carries no join-useful order: a point lookup, or an ordering
    /// whose leading free dimension is not a variable name a caller can join
    /// on.
    None,
}

impl SortOrder {
    /// The variable name this order sorts on, if any.
    pub fn variable(&self) -> Option<&str> {
        match self {
            SortOrder::On(name) => Some(name),
            SortOrder::None => None,
        }
    }

    /// Whether two orders sort on the same variable, so streams carrying them
    /// can be merged without an intermediate sort. Two [`None`] orders do not
    /// match: neither carries a join key.
    pub fn merges_with(&self, other: &SortOrder) -> bool {
        match (self, other) {
            (SortOrder::On(a), SortOrder::On(b)) => a == b,
            _ => false,
        }
    }
}

/// The variable name a term will bind, if it is a named unbound variable.
///
/// A constant contributes no sort variable (it fixes its component). An
/// anonymous variable (`name: None`) carries no name to join on, so it is
/// treated the same as a constant here: it names no sort dimension. A variable
/// already bound upstream will have been resolved to a constant before
/// evaluation, so only a still-free named variable names a sort dimension.
fn free_variable<T: Typed>(term: &Term<T>) -> Option<String> {
    match term {
        Term::Variable { name, .. } => name.as_deref().map(String::from),
        Term::Constant(_) => None,
    }
}

impl AttributeQueryAll {
    /// The variable this scan's output stream is sorted on.
    ///
    /// Mirrors the index-priority choice the storage layer makes from the same
    /// bound/unbound pattern (entity, then value, then attribute), and reports
    /// the leading free component of the chosen ordering.
    ///
    /// - **EAV** (entity constrained, or nothing is): sorted on entity, then
    ///   attribute, then value. The leading free dimension is entity if entity
    ///   is a variable, else attribute, else value.
    /// - **VAE** (value constrained, entity not): sorted on value, then
    ///   attribute, then entity.
    /// - **AEV** (only attribute constrained): sorted on attribute, then
    ///   entity, then value.
    ///
    /// Returns [`SortOrder::None`] when the leading dimensions are all bound to
    /// constants (a point lookup carries no join-useful order).
    pub fn sort_order(&self) -> SortOrder {
        sort_order_of(
            self.the(),
            self.of(),
            self.is(),
            selects_value_range(self.is()),
        )
    }
}

/// The sort order of an attribute scan with the given `(the, of, is)` terms,
/// independent of cardinality: cardinality-one winner selection reads the same
/// index in the same order as the cardinality-many scan, so both sort on the
/// same variable. Shared by [`AttributeQueryAll::sort_order`] and
/// [`DynamicAttributeQuery::sort_order`]. `ranged` says whether the scan reads
/// its value as a range of the value index.
pub(crate) fn sort_order_of(
    the: &Term<Relation>,
    of: &Term<Entity>,
    is: &Term<Any>,
    ranged: bool,
) -> SortOrder {
    let entity_bound = matches!(of, Term::Constant(_));
    // A range on the value reads the value index as a constant does.
    let value_bound = matches!(is, Term::Constant(_)) || ranged;
    let attribute_bound = matches!(the, Term::Constant(_));

    // The component sequence of the ordering the storage layer will pick, most
    // significant first. This is the exact priority `selector_range` applies:
    // entity index unless entity is free and something else is bound, then
    // value, then attribute.
    let sequence: [Option<String>; 3] = if entity_bound || (!value_bound && !attribute_bound) {
        // EAV: entity, attribute, value.
        [free_variable(of), free_variable(the), free_variable(is)]
    } else if value_bound {
        // A range read through a term of no name, a value pinned under a
        // sized float, holds several stored values, each with its
        // entities: it is sorted on the value, which names no variable,
        // and not on the entity that follows it. (A constant is one value.)
        if !matches!(is, Term::Constant(_)) && free_variable(is).is_none() {
            return SortOrder::None;
        }
        // VAE: value, attribute, entity.
        [free_variable(is), free_variable(the), free_variable(of)]
    } else {
        // AEV: attribute, entity, value.
        [free_variable(the), free_variable(of), free_variable(is)]
    };

    // The leading free dimension is the first sequence entry that is a
    // variable. Bound leading components are fixed across the scan, so the
    // order is decided by the first free one.
    match sequence.into_iter().flatten().next() {
        Some(name) => SortOrder::On(name),
        None => SortOrder::None,
    }
}

impl DynamicAttributeQuery {
    /// The variable this scan's output is sorted on, for either cardinality.
    ///
    /// This is what the terms say, all that a plan knows of a scan. What the
    /// read answers for a row may still be out of this order (a relation some
    /// rule derives, for one), which
    /// [`answers_unsorted`](Self::answers_unsorted) says when it runs.
    ///
    /// A cardinality-one (`Only`) scan reads the same index in the same order
    /// as a cardinality-many (`All`) scan and selects a winner per cell, so on
    /// the entity its output is sorted alike. This lets a merge
    /// join over a concept's attribute premises apply regardless of their
    /// cardinality. The two differ for an interval on the value: a scan under
    /// `all` always reads the range, and one under `last` reads it only when a
    /// planner marked it as ranged.
    pub fn sort_order(&self) -> SortOrder {
        let ranged = match self {
            DynamicAttributeQuery::All(query) => selects_value_range(query.is()),
            DynamicAttributeQuery::Only(query) => query.is_ranged(),
        };
        sort_order_of(self.the(), self.of(), self.is(), ranged)
    }
}

#[cfg(test)]
mod tests {
    use super::SortOrder;
    use crate::attribute::Relation;
    use crate::attribute::query::all::AttributeQueryAll;
    use crate::corpus::Type as ValueType;
    use crate::type_system::Type as Kind;
    use crate::types::{Any, Typed};
    use crate::{Entity, Term, Value};

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A constant term for a given position. The concrete value is irrelevant
    /// to `sort_order`, which only distinguishes constant from variable.
    fn constant<T: Typed>() -> Term<T> {
        Term::Constant(Value::String("k".to_string()))
    }

    /// Build a scan; `cause` and `source` are always anonymous, which they
    /// carry no join order for.
    fn scan(the: Term<Relation>, of: Term<Entity>, is: Term<Any>) -> AttributeQueryAll {
        AttributeQueryAll::new(the, of, is, Term::var("cause"))
    }

    #[dialog_common::test]
    fn it_sorts_on_entity_when_entity_leads_the_eav_scan() {
        // Nothing bound: EAV scan, leading free dimension is entity.
        let query = scan(Term::var("the"), Term::var("of"), Term::var("is"));
        assert_eq!(query.sort_order(), SortOrder::On("of".to_string()));
    }

    #[dialog_common::test]
    fn it_sorts_on_attribute_when_entity_is_bound_in_eav() {
        // Entity bound: EAV scan, entity is fixed, so the order is attribute.
        let query = scan(Term::var("the"), constant(), Term::var("is"));
        assert_eq!(query.sort_order(), SortOrder::On("the".to_string()));
    }

    #[dialog_common::test]
    fn it_sorts_on_attribute_when_value_is_bound_choosing_vae() {
        // Value bound, entity free: VAE scan, value fixed, order is attribute.
        let query = scan(Term::var("the"), Term::var("of"), constant());
        assert_eq!(query.sort_order(), SortOrder::On("the".to_string()));
    }

    #[dialog_common::test]
    fn it_sorts_on_entity_when_only_attribute_is_bound_choosing_aev() {
        // Only attribute bound: AEV scan, attribute fixed, order is entity.
        let query = scan(constant(), Term::var("of"), Term::var("is"));
        assert_eq!(query.sort_order(), SortOrder::On("of".to_string()));
    }

    #[dialog_common::test]
    fn it_falls_through_bound_leading_components_to_the_first_free_one() {
        // Entity and attribute both bound: EAV scan led by two constants, so
        // the only free dimension is value.
        let query = scan(constant(), constant(), Term::var("is"));
        assert_eq!(query.sort_order(), SortOrder::On("is".to_string()));
    }

    #[dialog_common::test]
    fn it_reports_no_order_for_a_full_point_lookup() {
        // All three bound: a full point lookup, no free dimension.
        let query = scan(constant(), constant(), constant());
        assert_eq!(query.sort_order(), SortOrder::None);
    }

    #[dialog_common::test]
    fn it_treats_an_anonymous_variable_as_carrying_no_order() {
        // An anonymous `is` variable names nothing to join on, so with entity
        // and attribute bound the scan carries no useful order.
        let query = scan(constant(), constant(), Term::blank());
        assert_eq!(query.sort_order(), SortOrder::None);
    }

    #[dialog_common::test]
    fn it_merges_only_matching_variables() {
        assert!(SortOrder::On("x".to_string()).merges_with(&SortOrder::On("x".to_string())));
        assert!(!SortOrder::On("x".to_string()).merges_with(&SortOrder::On("y".to_string())));
        assert!(!SortOrder::None.merges_with(&SortOrder::None));
        assert!(!SortOrder::On("x".to_string()).merges_with(&SortOrder::None));
    }

    /// A range on the value reads the value index, so the scan comes in value
    /// order, whichever kind of scan it is. It cannot merge on the entity.
    #[dialog_common::test]
    fn it_sorts_a_ranged_scan_on_its_value() {
        let kind = Kind::from(ValueType::UnsignedInt)
            .with_interval(&Value::UnsignedInt(5), true, true)
            .expect("a natural takes a bound");
        let query = AttributeQueryAll::new(
            constant::<Relation>(),
            Term::<Entity>::var("this"),
            Term::<Any>::typed_var("number", kind),
            Term::blank(),
        );
        assert_eq!(query.sort_order(), SortOrder::On("number".into()));
    }

    /// A value pinned under a sized float is a range of no name: the
    /// stored numbers that read as the pin, several of them, each with its
    /// entities. The scan comes in value order, so it carries no order a
    /// merge on the entity can use, under `all` and under `last` (#1071).
    #[dialog_common::test]
    fn it_reports_no_order_for_a_value_pinned_under_a_sized_float() {
        use crate::{AttributeQuery, Cardinality};
        let pin = Kind::from(ValueType::F32)
            .pin(&Value::Float(f64::from(0.1f32)))
            .expect("float:32 pins its own number");
        for cardinality in [Cardinality::Many, Cardinality::One] {
            let query = AttributeQuery::new(
                constant::<Relation>(),
                Term::<Entity>::var("this"),
                Term::<Any>::blank().with_kind(pin.clone()),
                Term::blank(),
                Some(cardinality),
            );
            assert_eq!(query.sort_order(), SortOrder::None, "{cardinality:?}");
        }
    }
}
