//! How a value says it holds rows: a spread
//! (`design/views/differential-subscriptions.md`, §3.11).
//!
//! A tuple spreads the rows of a collection where `...` stands, as a
//! map spreads its entries, `{... ?entries}`, and a read spreads the rest
//! of a sequence, `?first ... ?more`:
//!
//! - `[:ul ... {?at [:li ?title]}]` holds a row for each entry of the
//!   keyed collection or positional relation whose entry introduces it,
//!   in the order of that entry's key `?at`; several rows at one
//!   position all stand, none overrides another;
//! - `[:ul ... #{[:li ?title]}]` holds a row for each match, a set with
//!   no order its author gives: the rows stand in the order of their
//!   identity.
//!
//! A row's identity is natural either way: the variables of its part
//! that nothing above it determines. A field whose value is a spread
//! alone, `{:items [... {?k {:text ?t}}]}`, holds its rows as a vector.
//!
//! The check reads each spread into one node, an application of
//! [`ROWS`] to the row, and to the key where it is keyed, which the shape
//! reads as a repeat. That node is the shape's own: no text reads as it,
//! since its operator's name holds a space, and it prints as the spread
//! it was. The reader gives `... form` as one node, the application of
//! `...` to the form ([`crate::pattern::rest_of`]); [`collapsed`] reads
//! the one whose form is a map of one entry as a spread of rows.

use crate::syntax::{Parameters, Syntax};

use super::ShapeError;

/// The operator of a repeat node: a name no text reads as.
pub(crate) const ROWS: &str = "spread ...";

/// What a field gathers of the rows of its own level, written `(distinct
/// ?x)` or `(count ?x)` where a value stands
/// (`design/views/differential-subscriptions.md`, §3.6): the set of the
/// values `?x` takes across the rows, or how many there are. Its rows
/// are a level, as a spread's are, and none is placed: the value of the
/// field is one value of the row above, replaced whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gather {
    /// `(distinct ?x)`: the set of the values, `#{}` for none.
    Distinct,
    /// `(count ?x)`: how many distinct values, 0 for none.
    Count,
}

impl Gather {
    /// The word an author writes it with.
    pub fn word(self) -> &'static str {
        match self {
            Gather::Distinct => "distinct",
            Gather::Count => "count",
        }
    }

    /// The operator of its node: a name no text reads as.
    fn operator(self) -> &'static str {
        match self {
            Gather::Distinct => "gather distinct",
            Gather::Count => "gather count",
        }
    }

    /// The gathering `tree` is the node of, where it is one.
    pub(crate) fn of(tree: &Syntax) -> Option<Self> {
        let Syntax::Application(operator, _) = tree else {
            return None;
        };
        let Syntax::Reference(name) = &**operator else {
            return None;
        };
        [Gather::Distinct, Gather::Count]
            .into_iter()
            .find(|gather| gather.operator() == name)
    }

    /// The node of `(word ?x)` written where a value stands, where `tree`
    /// is one.
    fn written(tree: &Syntax) -> Option<Syntax> {
        let Syntax::Application(operator, operand) = tree else {
            return None;
        };
        let gather = match &**operator {
            Syntax::Reference(word) if word == "distinct" => Gather::Distinct,
            Syntax::Reference(word) if word == "count" => Gather::Count,
            _ => return None,
        };
        match (operand.items.as_slice(), operand.terms.is_empty()) {
            ([Syntax::Variable(_)], true) => Some(Syntax::Application(
                Box::new(Syntax::Reference(gather.operator().into())),
                operand.clone(),
            )),
            _ => None,
        }
    }

    /// The name of the hole of the row above that holds what it gathers
    /// of `of`: the gathering as written, which no variable is named.
    pub fn hole(self, of: &str) -> String {
        format!("({} ?{of})", self.word())
    }
}

/// Whether `tree` is the operator of a repeat node, a spread's or a
/// gathering's.
fn rows(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Reference(name) if name == ROWS
        || name == Gather::Distinct.operator()
        || name == Gather::Count.operator())
}

/// Whether `tree` is a repeat node.
pub(crate) fn is_rows(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Application(operator, _) if rows(operator))
}

/// The first repeat in `tree`, as its author says it: a count, a set or a
/// list.
pub(crate) fn first(tree: &Syntax) -> Option<Repeated> {
    match tree {
        Syntax::Application(operator, operand) => match &**operator {
            Syntax::Reference(name) if name == Gather::Count.operator() => Some(Repeated::Count),
            Syntax::Reference(name) if name == Gather::Distinct.operator() => Some(Repeated::Set),
            Syntax::Reference(name) if name == ROWS => Some(Repeated::List),
            _ => first(operator)
                .or_else(|| operand.items.iter().find_map(first))
                .or_else(|| operand.terms.values().find_map(first)),
        },
        Syntax::Tuple(items) => items.iter().find_map(first),
        Syntax::Map(entries) => entries
            .iter()
            .find_map(|(key, value)| first(key).or_else(|| first(value))),
        _ => None,
    }
}

/// What a repeat gathers its rows into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Repeated {
    /// How many, `(count ?todo)`.
    Count,
    /// Each distinct value, `(distinct ?tag)`.
    Set,
    /// An item for each, `[... #{?todo}]`.
    List,
}

/// The row a repeat node holds, and the key it is ordered by where it
/// is keyed.
pub(crate) fn parts(tree: &Syntax) -> Option<(&Syntax, Option<&str>)> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    if !rows(operator) || !operand.terms.is_empty() {
        return None;
    }
    match operand.items.as_slice() {
        [row] => Some((row, None)),
        [row, Syntax::Variable(key)] => Some((row, Some(key.as_str()))),
        _ => None,
    }
}

/// The spread `next` says after `...`: a keyed one, `{?at ROW}`, or a set,
/// `#{ROW}`, as the node the shape reads.
fn node(next: &Syntax) -> Option<Syntax> {
    let Syntax::Map(entries) = next else {
        return None;
    };
    let [(key, row)] = entries.as_slice() else {
        return None;
    };
    // A row that is itself `... form` is no one row: `... #{... #{ROW}}`
    // spreads a spread.
    if crate::pattern::rest_of(row).is_some() {
        return None;
    }
    let items = match key {
        Syntax::Variable(_) => vec![row.clone(), key.clone()],
        // A set's member is under the empty name.
        Syntax::Reference(name) if name.is_empty() && *row != Syntax::Blank => vec![row.clone()],
        _ => return None,
    };
    Some(Syntax::Application(
        Box::new(Syntax::Reference(ROWS.into())),
        Parameters {
            items,
            terms: Default::default(),
        },
    ))
}

/// Whether `next`, a map written after `...` in a tuple, is a record
/// each item of a list is matched by, `[... {:sku ?skus}]`, and no
/// spread of rows: every key of it is written out, the empty record's
/// among them.
/// A map a variable keys and a set stay the view's, a spread of rows.
fn each(next: &Syntax) -> bool {
    let Syntax::Map(entries) = next else {
        return false;
    };
    entries.iter().all(|(key, _)| match key {
        Syntax::Variable(_) | Syntax::Blank => false,
        Syntax::Reference(name) => !name.is_empty(),
        other => crate::pattern::rest_of(other).is_none(),
    })
}

/// The spread a repeat node is, as an author writes it: `... {?at ROW}`
/// or `... #{ROW}`, or the gathering, `(distinct ?x)`.
pub(crate) fn said(tree: &Syntax) -> String {
    if let (Some(gather), Some((row, _))) = (Gather::of(tree), parts(tree)) {
        return format!("({} {row})", gather.word());
    }
    match parts(tree) {
        Some((row, Some(key))) => format!("... {{?{key} {row}}}"),
        Some((row, None)) => format!("... #{{{row}}}"),
        None => tree.to_string(),
    }
}

/// `tree` with each spread of rows in it, `... {?at ROW}` or `...
/// #{ROW}`, read as the node the shape reads; a node already read stays
/// as it is, so reading twice is reading once. A tuple keeps a spread in
/// its place, as one of its parts; a field's tuple that is a spread
/// alone is that spread's vector. `...` followed by a record, a map
/// every key of which is written out, is no spread: it is the pattern
/// each item of a list matches ([`each`]), and stays where it is. `...`
/// followed by any other map that is no spread of rows, one of several
/// entries a variable keys, is refused here, `ShapeError::Malformed`. A
/// gathering, `(distinct ?x)` or `(count ?x)`, where a value stands, a
/// field's value or a tuple's part, is read as its node ([`Gather`]); a
/// fact's whole value, `:is (count ?t)`, is not a field and stays as it
/// is.
pub(crate) fn collapsed(tree: &Syntax) -> Result<Syntax, ShapeError> {
    Ok(match tree {
        _ if is_rows(tree) => collapsed_rows(tree)?,
        Syntax::Tuple(items) => {
            let mut kept = Vec::with_capacity(items.len());
            let mut at = 0;
            while at < items.len() {
                let item = &items[at];
                if let Some(next) = crate::pattern::rest_of(item)
                    && matches!(next, Syntax::Map(_))
                {
                    if let Some(rows) = node(next) {
                        kept.push(collapsed_rows(&rows)?);
                    } else if each(next) {
                        kept.push(crate::pattern::rest(collapsed(next)?));
                    } else {
                        return Err(ShapeError::Malformed(item.to_string()));
                    }
                    at += 1;
                    continue;
                }
                kept.push(match Gather::written(item) {
                    Some(gathered) => gathered,
                    None => collapsed(item)?,
                });
                at += 1;
            }
            Syntax::Tuple(kept)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    // A fact's whole value, `:is (count ?t)`, is the
                    // fold of a rule's head (`select.rs`), not a field.
                    let whole = matches!(key, Syntax::Reference(name) if name == "is");
                    Ok((
                        key.clone(),
                        match Gather::written(value).filter(|_| !whole) {
                            Some(gathered) => gathered,
                            None => collapsed(value)?,
                        },
                    ))
                })
                .collect::<Result<_, ShapeError>>()?,
        ),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(collapsed(operator)?),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(collapsed)
                    .collect::<Result<_, _>>()?,
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| Ok((name.clone(), collapsed(term)?)))
                    .collect::<Result<_, ShapeError>>()?,
            },
        ),
        other => other.clone(),
    })
}

/// A repeat node with the spreads in its row read too.
fn collapsed_rows(rows: &Syntax) -> Result<Syntax, ShapeError> {
    let Syntax::Application(operator, operand) = rows else {
        return Ok(rows.clone());
    };
    let mut items = operand.items.clone();
    if let Some(row) = items.first_mut() {
        *row = collapsed(row)?;
    }
    Ok(Syntax::Application(
        operator.clone(),
        Parameters {
            items,
            terms: operand.terms.clone(),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(text: &str) -> Syntax {
        crate::parse(text)
            .expect("reads")
            .into_iter()
            .next()
            .expect("one form")
    }

    #[test]
    fn it_reads_a_keyed_spread_and_a_set_as_repeats() {
        let keyed = collapsed(&one("[:ul ... {?at [:li ?title]}]")).unwrap();
        let Syntax::Tuple(items) = &keyed else {
            panic!("{keyed}")
        };
        assert_eq!(items.len(), 2);
        assert_eq!(
            parts(&items[1]).map(|(row, key)| (row.to_string(), key.map(str::to_string))),
            Some(("[:li ?title]".into(), Some("at".into())))
        );
        assert_eq!(said(&items[1]), "... {?at [:li ?title]}");
        let set = collapsed(&one("[:ul ... #{[:li ?title]}]")).unwrap();
        let Syntax::Tuple(items) = &set else {
            panic!("{set}")
        };
        assert_eq!(
            parts(&items[1]).map(|(row, key)| (row.to_string(), key.is_none())),
            Some(("[:li ?title]".into(), true))
        );
        assert_eq!(said(&items[1]), "... #{[:li ?title]}");
    }

    #[test]
    fn it_leaves_a_record_each_item_matches_where_it_is() {
        for text in [
            "[... {:sku ?skus}]",
            "[?first ... {:sku ?skus :n 2}]",
            "[... {}]",
        ] {
            assert_eq!(collapsed(&one(text)).unwrap(), one(text), "{text}");
        }
    }

    #[test]
    fn it_refuses_a_malformed_spread() {
        assert!(matches!(
            collapsed(&one("[:ul ... {?a [:li ?a] ?b [:li ?b]}]")),
            Err(ShapeError::Malformed(_))
        ));
    }

    #[test]
    fn it_leaves_a_spread_of_a_variable_alone() {
        let tree = one("[?first ... ?more]");
        assert_eq!(collapsed(&tree).unwrap(), tree);
    }
}
