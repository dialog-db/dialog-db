//! Formulas for ordered relations via fractional positions.
//!
//! Dialog encodes an ordered collection as facts whose attribute
//! carries the position as its predicate — `todo.item/<position>` of
//! the collection entity, valued by the member — so one EAV range scan
//! yields the members already sorted (see
//! `notes/ordered-relations.md` and `dialog_corpus::position`).
//! These formulas are the query-side surface:
//!
//! - [`Position`] (`dialog/position`) derives the position for a
//!   member inserted after/before/between neighbors — usable in
//!   queries, rules, and transaction-building code alike, and
//!   deterministic: every replica derives the same position for the
//!   same `(member, after, before)`, which is what makes concurrent
//!   identical inserts converge instead of duplicating.
//! - [`PositionParts`] (`dialog/position-parts`) decomposes a
//!   position-bearing attribute into its namespace and position, and
//!   doubles as the filter selecting a scan's ordered members:
//!   positions start with an uppercase major while named predicates
//!   (symbols) start lowercase, so the two are syntactically disjoint
//!   and ordinary word predicates project nothing.
//!
//! Both are pure per-row computation — ordinary [`Formula`]s, sound
//! under differential subscriptions with no extra machinery.

use dialog_corpus::position as fractional;
use dialog_corpus::position::Bias;

use dialog_corpus::Relation as CorpusRelation;

use crate::Formula;
use crate::corpus::Entity;
use crate::formula::Input;

/// Resolve an optional bound: empty means open, and so does a text that
/// does not parse as a position. A peer can write any text where a
/// position is kept; a bound read from it that does not parse is left
/// out, and the member is placed as if that neighbour were not there,
/// so one malformed position never stops every later insert.
fn bound(text: &str) -> Option<fractional::Position> {
    if text.is_empty() {
        return None;
    }
    fractional::Position::try_from(text).ok()
}

/// Derive the fractional position for `member` inserted between the
/// `after` and `before` positions (empty string = open bound; both
/// open = the first position). Registered as `dialog/position`.
///
/// Between a position and itself it is that position, whoever the member
/// is, and between a text that is none and itself another text, since
/// what it derives is always a position. So `({:member ?t :after ?at
/// :before ?at} dialog/position ?at)` holds exactly where `?at` is a
/// position, which is how a rule leaves out the others.
#[derive(Debug, Clone, Formula)]
pub struct Position {
    /// The member being placed; its entity reference biases the
    /// derived position so identical concurrent inserts converge and
    /// distinct ones disperse.
    pub member: Entity,
    /// Position of the neighbor to insert after, or `""` for the head.
    pub after: String,
    /// Position of the neighbor to insert before, or `""` for the
    /// tail.
    pub before: String,
    /// The derived position: use it as the attribute predicate of the
    /// membership fact.
    #[output]
    pub is: String,
}

impl Position {
    /// One row carrying the derived position, a bound that does not
    /// parse read as open; an exhausted range projects nothing.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let (after, before) = (bound(&input.after), bound(&input.before));
        let bias = Bias::derive(input.member.to_string().as_bytes());
        use std::ops::Bound;
        let bound = |position: &Option<fractional::Position>| match position {
            Some(position) => Bound::Excluded(position.clone()),
            None => Bound::Unbounded,
        };
        match fractional::insert(&bias, (bound(&after), bound(&before))) {
            Ok(position) => vec![Position {
                member: input.member.clone(),
                after: input.after.clone(),
                before: input.before.clone(),
                is: position.as_str().to_string(),
            }],
            Err(_) => Vec::new(),
        }
    }
}

/// Decompose a position-bearing attribute (`namespace/<position>`)
/// into its parts. Positions start with an uppercase major and named
/// predicates start lowercase, so a predicate that is not a position
/// — any ordinary word — projects nothing, making this the filter
/// that selects a scan's ordered members. Registered as
/// `dialog/position-parts`.
#[derive(Debug, Clone, Formula)]
pub struct PositionParts {
    /// The attribute, as bound by a scan's `the` slot.
    pub of: CorpusRelation,
    /// The attribute's namespace (the ordered relation's name).
    #[output]
    pub namespace: String,
    /// The predicate, when it is a valid fractional position — the
    /// member's sort key.
    #[output]
    pub position: String,
}

impl PositionParts {
    /// One row for a position-bearing attribute; anything else
    /// projects nothing.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        match input.of.split() {
            Ok((domain, dialog_corpus::Name::Position(position))) => vec![PositionParts {
                of: input.of.clone(),
                namespace: domain.to_string(),
                position: position.as_str().to_string(),
            }],
            _ => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    fn member(seed: &str) -> Entity {
        format!("test:{seed}").parse().expect("entity parses")
    }

    fn derive(member_entity: &Entity, after: &str, before: &str) -> Option<String> {
        Position::compute(PositionInput {
            member: member_entity.clone(),
            after: after.into(),
            before: before.into(),
        })
        .pop()
        .map(|row| row.is)
    }

    /// Chained inserts produce byte-ordered positions: append after
    /// the last, prepend before the first, wedge in between.
    #[dialog_common::test]
    fn it_derives_ordered_positions() {
        let first = derive(&member("a"), "", "").expect("first");
        let second = derive(&member("b"), &first, "").expect("append");
        assert!(second > first, "{second} > {first}");
        let zeroth = derive(&member("c"), "", &first).expect("prepend");
        assert!(zeroth < first, "{zeroth} < {first}");
        let wedge = derive(&member("d"), &first, &second).expect("between");
        assert!(
            first < wedge && wedge < second,
            "{first} < {wedge} < {second}"
        );
    }

    /// Determinism across replicas: same member and bounds, same
    /// position; different members disperse.
    #[dialog_common::test]
    fn it_converges_per_member() {
        let first = derive(&member("list-head"), "", "").expect("first");
        let here = derive(&member("milk"), &first, "").expect("derives");
        let there = derive(&member("milk"), &first, "").expect("derives");
        assert_eq!(here, there);
        let other = derive(&member("bread"), &first, "").expect("derives");
        assert_ne!(here, other);
    }

    /// A bound that does not parse is read as open: the member is placed
    /// as if that neighbour were not there, so a peer's malformed
    /// position never stops an insert.
    #[dialog_common::test]
    fn it_reads_a_malformed_bound_as_open() {
        let open = derive(&member("x"), "", "").expect("derives");
        assert_eq!(
            derive(&member("x"), "not a position!", ""),
            Some(open.clone())
        );
        assert_eq!(derive(&member("x"), "", "0leadingdigit"), Some(open));
        let first = derive(&member("a"), "", "").expect("derives");
        let after = derive(&member("x"), &first, "zzz").expect("derives");
        assert!(after.as_str() > first.as_str(), "{after} after {first}");
    }

    /// Between a text and itself stands that text where it is a position,
    /// for every member, and never where it is none: what a rule tells
    /// the two apart by.
    #[dialog_common::test]
    fn it_places_between_a_position_and_itself_at_it_alone() {
        let mut positions: Vec<String> = ["A", "A1", "M", "MV", "N", "N0V", "N1", "Z", "Zz", "Zzz"]
            .map(String::from)
            .to_vec();
        let mut last = String::new();
        let mut first = String::new();
        for index in 0..100 {
            let each = member(&index.to_string());
            last = derive(&each, &last, "").expect("append");
            first = derive(&each, "", &first).expect("prepend");
            let between = derive(&each, &first, &last).expect("between");
            positions.extend([last.clone(), first.clone(), between]);
        }
        let texts = [
            "0",
            "a",
            "c",
            "zzz",
            "N0",
            "N10",
            "A0",
            "N!",
            "N 1",
            "n1",
            " N1",
            "é",
            "日",
            "N日",
            "not a position!",
        ];
        for index in 0..20 {
            let each = member(&format!("m{index}"));
            for at in &positions {
                assert_eq!(derive(&each, at, at).as_ref(), Some(at), "{each} at {at}");
            }
            for text in texts {
                let placed = derive(&each, text, text).expect("a position");
                assert_ne!(placed, text, "{each} at {text}");
                assert!(fractional::Position::try_from(placed.as_str()).is_ok());
            }
        }
    }

    /// Attribute decomposition filters to valid positions.
    #[dialog_common::test]
    fn it_decomposes_position_attributes() {
        let position = derive(&member("m"), "", "").expect("derives");
        let attribute: CorpusRelation = format!("todo.item/{position}")
            .try_into()
            .expect("attribute parses");
        let rows = PositionParts::compute(PositionPartsInput {
            of: attribute.clone(),
        });
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].namespace, "todo.item");
        assert_eq!(rows[0].position, position);

        let plain: CorpusRelation = "person/display_name".parse().expect("attribute parses");
        assert!(
            PositionParts::compute(PositionPartsInput { of: plain }).is_empty(),
            "predicates with non-position characters project nothing"
        );
        let wordlike: CorpusRelation = "person/name".parse().expect("attribute parses");
        assert!(
            PositionParts::compute(PositionPartsInput { of: wordlike }).is_empty(),
            "word predicates start lowercase and are never positions"
        );
    }
}
