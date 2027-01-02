//! How the arguments of a formula are written, in a text and in what a
//! [`Definition`](crate::definition::Definition) is stored as.
//!
//! The engine keeps each argument in a cell, `of` and `with`, which is what
//! the JSON form of a premise and the rules 0.5 stored name it by. This is the
//! one table between those cells and what is written: a formula of two
//! arguments whose order says which is which takes them as a list, and the
//! others name them.
//!
//! | formula | written | the engine's |
//! |---|---|---|
//! | `math-sum` | `[?a ?b]` | `of`, `with` |
//! | `math-difference` | `[?a ?b]`, `?a` minus `?b` | `of`, `subtract` |
//! | `math-product` | `[?a ?b]` | `of`, `times` |
//! | `math-quotient` | `[?a ?b]`, `?a` by `?b` | `of`, `by` |
//! | `math-modulo` | `[?a ?b]`, `?a` by `?b` | `of`, `by` |
//! | `boolean-and`, `boolean-or` | `[?a ?b]` | `left`, `right` |
//! | `text-concatenate`, `collection-concatenate` | `[?a ?b]` | `first`, `second` |
//! | `text-common-suffix-length` | `{:compare ?a :with ?b}` | `of`, `with` |
//! | `text-suffix` | `{:text ?a :length ?b}` | `of`, `length` |
//! | `collection-whole` | `{:record ?a :keys ?b}` | `of`, `with` |
//! | `coalesce` | `{:value ?a :default ?b}` | `source`, `fallback` |
//!
//! Every other formula is written with the names of its cells, and one of a
//! single argument takes it as it is.

use super::name::{engine, short};

/// How the two arguments of a formula are written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arguments {
    /// `[?a ?b]`: the cells of the first and the second.
    Listed([&'static str; 2]),
    /// `{:value ?a :default ?b}`: each name that is written, beside its cell.
    Named([(&'static str, &'static str); 2]),
}

/// How the arguments of `formula` are written: its name as an author writes
/// it, `math-sum` or `dialog/math-sum`, or the engine's own, `math/sum`. `None`
/// where they have the names of their cells.
pub fn arguments(formula: &str) -> Option<Arguments> {
    use Arguments::{Listed, Named};
    Some(match engine(formula).unwrap_or(short(formula)) {
        "math/sum" => Listed(["of", "with"]),
        "math/difference" => Listed(["of", "subtract"]),
        "math/product" => Listed(["of", "times"]),
        "math/quotient" | "math-divide" | "math/modulo" => Listed(["of", "by"]),
        "boolean/and" | "boolean/or" => Listed(["left", "right"]),
        "text/concatenate" | "collection/concatenate" => Listed(["first", "second"]),
        "text/common-suffix-length" => Named([("compare", "of"), ("with", "with")]),
        "text/suffix" => Named([("text", "of"), ("length", "length")]),
        "collection/whole" => Named([("record", "of"), ("keys", "with")]),
        "coalesce" => Named([("value", "source"), ("default", "fallback")]),
        _ => return None,
    })
}

impl Arguments {
    /// The cells, in the order the arguments are written.
    pub fn cells(&self) -> [&'static str; 2] {
        match self {
            Arguments::Listed(cells) => *cells,
            Arguments::Named(names) => names.map(|(_, cell)| cell),
        }
    }

    /// The cell of the argument written `name`.
    pub fn cell(&self, name: &str) -> Option<&'static str> {
        match self {
            Arguments::Listed(_) => None,
            Arguments::Named(names) => {
                let mut names = names.iter();
                names.find_map(|(written, cell)| (*written == name).then_some(*cell))
            }
        }
    }

    /// The name the argument in `cell` is written by.
    pub fn name(&self, cell: &str) -> Option<&'static str> {
        match self {
            Arguments::Listed(_) => None,
            Arguments::Named(names) => {
                let mut names = names.iter();
                names.find_map(|(written, held)| (*held == cell).then_some(*written))
            }
        }
    }

    /// The arguments `first` and `second` as they are written.
    pub fn spelled(&self, first: &str, second: &str) -> String {
        match self {
            Arguments::Listed(_) => format!("[{first} {second}]"),
            Arguments::Named([(one, _), (other, _)]) => {
                format!("{{:{one} {first} :{other} {second}}}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formula::query::FormulaQuery;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// The table names cells that are there, and every one that has to be
    /// given.
    #[dialog_common::test]
    fn it_has_every_cell_a_formula_needs() {
        let mut found = 0;
        for (name, schema) in FormulaQuery::registered() {
            let Some(arguments) = arguments(name) else {
                continue;
            };
            found += 1;
            let mut cells = arguments.cells().to_vec();
            cells.sort_unstable();
            let mut needed: Vec<&str> = (schema.iter())
                .filter(|(cell, field)| *cell != "is" && field.requirement().is_required())
                .map(|(cell, _)| cell.as_str())
                .collect();
            needed.sort_unstable();
            assert_eq!(cells, needed, "{name}");
        }
        assert_eq!(found, 12);
    }
}
