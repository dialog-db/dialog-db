//! Sets as the notation writes them, `#{…}`, and the words of a gathered
//! field.
//!
//! A set is a map whose every key is the empty name; `#{}` is the set
//! whose one member is blank. A field of a concept gathers the set of
//! the values its premises bind, `(distinct ?x)`, or their number,
//! `(count ?x)` (`design/notation-integration.md`, "What `query` could
//! say").

use std::cmp::Ordering;

use crate::syntax::Syntax;

/// The relation the retired query's conditions were reported in: a name
/// of the notation's own, which no document may declare.
pub const ROW: &str = crate::syntax::namespaced!("query.row");

/// The field a query's row of a part read through several definitions
/// names the part by, so that each definition derives one relation.
pub const PART: &str = "part";

/// What collects the whole of a field.
pub const COLLECT: &str = "collect";

/// What a read gathers is marked with: `(distinct ?x)`, the set of the
/// distinct values the field takes, Datomic's word. `collect`, the word
/// before it, names the gathering in the analyzed tree, and a document
/// that writes it is refused ([`COLLECT`]).
pub const DISTINCT: &str = "distinct";

/// Whether a tree is a set: a map whose every key is the empty name.
pub fn is_set(tree: &Syntax) -> bool {
    match tree {
        Syntax::Map(entries) => {
            !entries.is_empty()
                && entries
                    .iter()
                    .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()))
        }
        _ => false,
    }
}

/// The empty set, `#{}`: a set whose one member is blank. No set of
/// values has a blank member, so the tree says no member.
pub fn empty_set() -> Syntax {
    Syntax::Map(vec![(Syntax::Reference(String::new()), Syntax::Blank)])
}

/// Whether a tree is the empty set, `#{}`.
pub fn is_empty_set(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Map(entries) if matches!(
        entries.as_slice(),
        [(Syntax::Reference(name), Syntax::Blank)] if name.is_empty()
    ))
}

/// The order of two values: by value where both are constants that
/// compare, and by how they are written otherwise.
pub fn order(a: &Syntax, b: &Syntax) -> Ordering {
    if let (Syntax::Constant(a), Syntax::Constant(b)) = (a, b)
        && let Some(ordering) = a.partial_cmp(b)
    {
        return ordering;
    }
    a.to_string().cmp(&b.to_string())
}
