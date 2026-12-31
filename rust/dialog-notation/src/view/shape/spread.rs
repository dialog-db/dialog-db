//! How a value says it holds rows: a spread
//! (`design/views/differential-subscriptions.md`, §3.11).
//!
//! A tuple spreads the rows of a collection where `...` stands, as a
//! map spreads its entries, `{... ?entries}`, and a read spreads the rest
//! of a sequence, `?first ... ?more`:
//!
//! - `[:ul ... {?at [:li ?title]}]` holds the rows in the order of `?at`,
//!   the key of the entry that introduces each or a value the row reads;
//!   several rows at one position all stand, none overrides another;
//! - `[:ul ... (distinct [:li ?title])]` holds a row for each match, a set
//!   with no order its author gives: the rows stand in the order of their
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

use std::collections::BTreeMap;

use crate::syntax::{Parameters, Syntax};

use super::ShapeError;

/// The operator of a repeat node: a name no text reads as.
pub(crate) const ROWS: &str = "spread ...";

/// The operator of the node of an element drawn once where a value it shows is
/// there ([`super::elided`]): a repeat no author wrote. What it shows tells
/// apart the rows it stands in, as if it stood there plainly
/// ([`super::assign`]).
pub(super) const ELEMENT: &str = "spread element";

/// The term of the node of a set, `... (distinct ?card)`, whose row another
/// rule's value is put in with a list in it: the subjects that rule is read of
/// ([`super::called`]). The row is that value whole, which what it shows
/// outside the list does not tell from another.
const PLACED: &str = "placed";

/// The term of the node of a list a rule names, `(list {:of ?x :order [?at
/// ?name]})`: what orders it, each a variable. The node is keyed by one variable
/// for all of them.
const LISTED: &str = "listed";

/// The node of the list of `of` at each `key`, ordered by `order`.
pub(crate) fn listing(of: Syntax, key: String, order: &[String]) -> Syntax {
    let order = order.iter().cloned().map(Syntax::Variable).collect();
    Syntax::Application(
        Box::new(Syntax::Reference(ROWS.into())),
        Parameters {
            items: vec![of, Syntax::Variable(key)],
            terms: [(LISTED.to_string(), Syntax::Tuple(order))].into(),
        },
    )
}

/// What orders the list a rule names, where `tree` is the node of one.
pub(crate) fn listed(tree: &Syntax) -> Option<Vec<String>> {
    let Syntax::Application(_, operand) = tree else {
        return None;
    };
    let Some(Syntax::Tuple(order)) = operand.terms.get(LISTED).filter(|_| is_rows(tree)) else {
        return None;
    };
    let names = order.iter().filter_map(|held| match held {
        Syntax::Variable(name) => Some(name.clone()),
        _ => None,
    });
    Some(names.collect())
}

/// The term of the node of an element that says what the row it stands in is
/// told by of what the element shows, each variable beside that
/// ([`super::seen`]).
const SEEN: &str = "seen";

/// `element`, the node of an element, that shows each of `shown` as the
/// variable beside it.
pub(super) fn seeing(element: Syntax, shown: Vec<(Syntax, Syntax)>) -> Syntax {
    match element {
        Syntax::Application(operator, mut operand) if !shown.is_empty() => {
            operand.terms.insert(SEEN.into(), Syntax::Map(shown));
            Syntax::Application(operator, operand)
        }
        other => other,
    }
}

/// The variable a row is told by for `name`, which the element `tree` in it
/// shows, where that is not `name` itself.
pub(super) fn seen<'t>(tree: &'t Syntax, name: &str) -> Option<&'t str> {
    let Syntax::Application(_, operand) = tree else {
        return None;
    };
    let Some(Syntax::Map(shown)) = operand.terms.get(SEEN).filter(|_| is_rows(tree)) else {
        return None;
    };
    shown.iter().find_map(|entry| match entry {
        (Syntax::Variable(of), Syntax::Variable(seen)) if of == name => Some(seen.as_str()),
        _ => None,
    })
}

/// `tree`, a call's value to stand for `name` in it, which has a list or a
/// gathering in it: each set whose row shows `name` keeps `subject`, whose
/// value the row is ([`PLACED`]).
pub(super) fn placing(tree: &Syntax, name: &str, subject: &Syntax) -> Syntax {
    let within = |tree: &Syntax| placing(tree, name, subject);
    match tree {
        Syntax::Application(operator, operand) => {
            let mut terms: BTreeMap<String, Syntax> = operand
                .terms
                .iter()
                .map(|(term, value)| (term.clone(), within(value)))
                .collect();
            let set = parts(tree).filter(|(_, key)| key.is_none());
            if let Some((row, _)) = set
                && !is_element(tree)
                && Gather::of(tree).is_none()
                && stands(row, name)
            {
                let mut of = placed(tree).to_vec();
                of.push(subject.clone());
                terms.insert(PLACED.into(), Syntax::Tuple(of));
            }
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand.items.iter().map(within).collect(),
                    terms,
                },
            )
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(within).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), within(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Whether `row` shows `name` outside the lists an author wrote in it.
fn stands(row: &Syntax, name: &str) -> bool {
    match row {
        Syntax::Variable(variable) => variable == name,
        _ if is_rows(row) && !is_element(row) => false,
        Syntax::Application(_, operand) => {
            let mut within = operand.items.iter().chain(operand.terms.values());
            within.any(|item| stands(item, name))
        }
        Syntax::Tuple(items) => items.iter().any(|item| stands(item, name)),
        Syntax::Map(entries) => entries.iter().any(|(_, value)| stands(value, name)),
        _ => false,
    }
}

/// The subjects whose values, each with a list in it, the row of the set
/// `tree` holds ([`PLACED`]).
pub(super) fn placed(tree: &Syntax) -> &[Syntax] {
    match tree {
        Syntax::Application(_, operand) if is_rows(tree) => match operand.terms.get(PLACED) {
            Some(Syntax::Tuple(of)) => of,
            _ => &[],
        },
        _ => &[],
    }
}

/// Whether an author wrote a list or a gathering in `tree`.
pub(super) fn lists(tree: &Syntax) -> bool {
    holds(tree, &|tree| is_rows(tree) && !is_element(tree))
}

/// Whether some set in `tree` holds another rule's value with a list in it.
pub(super) fn places(tree: &Syntax) -> bool {
    holds(tree, &|tree| !placed(tree).is_empty())
}

/// Whether `is` holds of `tree` or of anything in it.
fn holds(tree: &Syntax, is: &dyn Fn(&Syntax) -> bool) -> bool {
    is(tree)
        || match tree {
            Syntax::Application(_, operand) => {
                let mut within = operand.items.iter().chain(operand.terms.values());
                within.any(|item| holds(item, is))
            }
            Syntax::Tuple(items) => items.iter().any(|item| holds(item, is)),
            Syntax::Map(entries) => entries.iter().any(|(_, value)| holds(value, is)),
            _ => false,
        }
}

/// The operator of the node of a part that is no element, `(option ?note)` in
/// text or `(option ["by " ?who])` in an attribute, there once where what it
/// needs is, in the shape a view is stored as. The page itself draws it as a
/// part of the row it stands in, so what it shows tells that row apart.
pub(super) const PART: &str = "spread part";

/// The operators of an element and of a part [`super::elided`] has taken for
/// one variable, until every variable is: told from a spread the page itself
/// writes, whose row is the top of a layer of its own.
pub(super) const LIFTED: [&str; 2] = ["lifted element", "lifted part"];

/// Whether `tree` applies one of `words`, each a name no text reads as.
fn applies(tree: &Syntax, words: &[&str]) -> bool {
    matches!(tree, Syntax::Application(operator, _)
        if matches!(&**operator, Syntax::Reference(name) if words.contains(&name.as_str())))
}

/// Whether `tree` is the repeat of an element or a part no author wrote as
/// one.
pub(super) fn is_element(tree: &Syntax) -> bool {
    applies(tree, &[ELEMENT, PART])
}

/// Whether `tree` is the repeat of a part that is no element.
pub(super) fn is_part(tree: &Syntax) -> bool {
    applies(tree, &[PART])
}

/// Whether `tree` is an element or a part taken for one variable at least.
pub(crate) fn is_lifted(tree: &Syntax) -> bool {
    applies(tree, &LIFTED)
}

/// `tree`, taken, as the repeat it is laid out as.
pub(super) fn as_repeat(operator: &Syntax) -> Syntax {
    let element = matches!(operator, Syntax::Reference(name) if name == LIFTED[0]);
    Syntax::Reference(if element { ELEMENT } else { PART }.into())
}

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
        || name == ELEMENT
        || name == PART
        || name == Gather::Distinct.operator()
        || name == Gather::Count.operator())
}

/// Whether `tree` is a repeat node.
pub(crate) fn is_rows(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Application(operator, _) if rows(operator))
}

/// The row a repeat node holds, and the key it is ordered by where it
/// is keyed.
pub(crate) fn parts(tree: &Syntax) -> Option<(&Syntax, Option<&str>)> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    if !rows(operator)
        || operand
            .terms
            .keys()
            .any(|term| ![PLACED, SEEN, LISTED].contains(&term.as_str()))
    {
        return None;
    }
    match operand.items.as_slice() {
        [row] => Some((row, None)),
        [row, Syntax::Variable(key)] => Some((row, Some(key.as_str()))),
        _ => None,
    }
}

/// Whether `tree` applies `distinct`, the set of rows a spread says.
fn distinct(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Application(operator, _)
        if matches!(&**operator, Syntax::Reference(word) if word == Gather::Distinct.word()))
}

/// The spread `next` says after `...`: a keyed one, `{?at ROW}`, or a set,
/// `(distinct ROW)`, as the node the shape reads.
fn node(next: &Syntax) -> Option<Syntax> {
    // A row that is itself `... form` is no one row: `... (distinct
    // ... (distinct ROW))`
    // spreads a spread.
    let one = |row: &Syntax| *row != Syntax::Blank && crate::pattern::rest_of(row).is_none();
    let items = match next {
        Syntax::Application(_, operand) if distinct(next) && operand.terms.is_empty() => {
            match operand.items.as_slice() {
                [row] if one(row) => vec![row.clone()],
                _ => return None,
            }
        }
        Syntax::Map(entries) => match entries.as_slice() {
            [(key @ Syntax::Variable(_), row)] if crate::pattern::rest_of(row).is_none() => {
                vec![row.clone(), key.clone()]
            }
            _ => return None,
        },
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
/// A map a variable keys stays the view's, a spread of rows, and a set is
/// neither.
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
/// or `... (distinct ROW)`, or the gathering, `(distinct ?x)`.
pub(crate) fn said(tree: &Syntax) -> String {
    if let (Some(gather), Some((row, _))) = (Gather::of(tree), parts(tree)) {
        return format!("({} {row})", gather.word());
    }
    if let (Some(order), Some((row, _))) = (listed(tree), parts(tree)) {
        let order: Vec<String> = order.iter().map(|name| format!("?{name}")).collect();
        return match order.as_slice() {
            [one] => format!("(list {{:of {row} :order {one}}})"),
            several => format!("(list {{:of {row} :order [{}]}})", several.join(" ")),
        };
    }
    match parts(tree) {
        Some((row, Some(key))) => format!("... {{?{key} {row}}}"),
        Some((row, None)) => format!("... (distinct {row})"),
        None => tree.to_string(),
    }
}

/// `tree` with each spread of rows in it, `... {?at ROW}` or `...
/// (distinct ROW)`, read as the node the shape reads; a node already read stays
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
        // A quoted form is data, as it is written.
        _ if tree.applies() == Some(crate::primitive::QUOTE) => tree.clone(),
        Syntax::Tuple(items) => {
            let mut kept = Vec::with_capacity(items.len());
            let mut at = 0;
            while at < items.len() {
                let item = &items[at];
                if let Some(next) = crate::pattern::rest_of(item)
                    && (matches!(next, Syntax::Map(_)) || distinct(next))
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
    fn it_reads_a_keyed_spread_and_distinct_as_repeats() {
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
        let set = collapsed(&one("[:ul ... (distinct [:li ?title])]")).unwrap();
        let Syntax::Tuple(items) = &set else {
            panic!("{set}")
        };
        assert_eq!(
            parts(&items[1]).map(|(row, key)| (row.to_string(), key.is_none())),
            Some(("[:li ?title]".into(), true))
        );
        assert_eq!(said(&items[1]), "... (distinct [:li ?title])");
    }

    #[test]
    fn it_gathers_distinct_without_the_dots() {
        let gathered = collapsed(&one("[:p (distinct ?t)]")).unwrap();
        let Syntax::Tuple(items) = &gathered else {
            panic!("{gathered}")
        };
        assert_eq!(Gather::of(&items[1]), Some(Gather::Distinct));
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
        for spread in [
            "... {?a [:li ?a] ?b [:li ?b]}",
            "... (distinct [:li ?a] [:li ?b])",
            "... (distinct [:li ?a] by: ?a)",
            "... (distinct)",
            "... #{[:li ?a]}",
            "... #{[:li ?a] [:li ?b]}",
        ] {
            assert!(
                matches!(
                    collapsed(&one(&format!("[:ul {spread}]"))),
                    Err(ShapeError::Malformed(_))
                ),
                "{spread}"
            );
        }
    }

    #[test]
    fn it_leaves_a_quoted_form_as_it_is_written() {
        for text in ["'[1 ... #{2}]", "'[... (distinct ?t)]", "'{:n (count ?t)}"] {
            assert_eq!(collapsed(&one(text)).unwrap(), one(text), "{text}");
        }
    }

    #[test]
    fn it_leaves_a_spread_of_a_variable_alone() {
        let tree = one("[?first ... ?more]");
        assert_eq!(collapsed(&tree).unwrap(), tree);
    }
}
