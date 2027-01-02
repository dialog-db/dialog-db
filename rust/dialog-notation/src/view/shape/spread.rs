//! How a value says it holds rows: a spread
//! (`design/views/differential-subscriptions.md`, §3.11).
//!
//! A tuple spreads one collection where `...` stands, as a
//! map spreads its entries, `{... ?entries}`, and a read spreads the rest
//! of a sequence, `?first ... ?more`. Nothing after `...` gathers by itself: a
//! word makes one collection of the rows.
//!
//! - `[:ul ... (list [:li ?title] :by ?at)]` holds the rows in the order of
//!   `?at`, the key of the entry that introduces each or a value the row
//!   reads; several rows at one position all stand, none overrides another;
//! - `[:ul ... (distinct [:li ?title])]` holds a row for each match, a set
//!   with no order its author gives: the rows stand in the order of their
//!   identity.
//!
//! A row's identity is natural either way: the variables of its part
//! that nothing above it determines. A list stands where any value does,
//! `{:items (list {:text ?t} :by ?k)}`, and holds its rows as a tuple.
//!
//! The check reads each spread into one node, an application of
//! [`ROWS`] to the row, and to the key where it is keyed, which the shape
//! reads as a repeat. That node is the shape's own: no text reads as it,
//! since its operator's name holds a space, and it prints as the spread
//! it was. The reader gives `... form` as one node, the application of
//! `...` to the form ([`crate::pattern::rest_of`]); [`collapsed`] reads
//! the one whose form is a list or a set of rows as a spread of rows.
//! [`written`] reads a list first, as the phases before that one take it
//! ([`ORDERED`]).

use std::collections::BTreeMap;

use crate::syntax::{Parameters, Syntax};

use super::ShapeError;

/// The operator of a repeat node: a name no text reads as.
pub(crate) const ROWS: &str = "spread ...";

/// The operator a list an author wrote, `(list ROW :by ?at)`, is read under
/// until [`collapsed`] makes its node: a `...` ([`crate::pattern::rest_of`])
/// whose form is the row under its key. A name no text reads as.
const ORDERED: &str = "... by";

/// Whether `tree` is a list an author wrote, read by [`written`].
pub(crate) fn is_ordered(tree: &Syntax) -> bool {
    applies(tree, &[ORDERED])
}

/// The row and the key of the spread `tree` is, a node or a list [`written`]
/// has read.
pub(crate) fn rows_of(tree: &Syntax) -> Option<(&Syntax, Option<&str>)> {
    match tree {
        Syntax::Application(_, operand) if is_ordered(tree) => match operand.items.as_slice() {
            [Syntax::Map(entries)] => match entries.as_slice() {
                [(Syntax::Variable(key), row)] => Some((row, Some(key))),
                _ => None,
            },
            _ => None,
        },
        _ => parts(tree),
    }
}

/// `tree` with each list in it, `(list ROW :by ?at)`, as the phases read one:
/// after `...` the rows themselves, and anywhere else a tuple of them. A
/// record of one entry after `...` is no collection of rows, and is refused
/// with the list to write, [`ShapeError::Keyed`]. `None` where `tree` has
/// neither. What is quoted is as it is written.
pub(crate) fn written(tree: &Syntax) -> Result<Option<Syntax>, ShapeError> {
    Ok(match tree {
        _ if tree.applies() == Some(crate::primitive::QUOTE) => None,
        // A `(list text)` a concept says is a type, and no list of rows.
        _ if tree.applies() == Some("concept") => None,
        Syntax::Application(operator, operand) => {
            if let Some((row, key)) = list(tree)? {
                return Ok(Some(Syntax::Tuple(vec![ordered(row, key)?])));
            }
            if let Some(next) = crate::pattern::rest_of(tree).filter(|_| !is_ordered(tree))
                && let Some((row, key)) = list(next)?
            {
                return Ok(Some(ordered(row, key)?));
            }
            let head = written(operator)?;
            let items = each_written(&operand.items)?;
            let mut terms = operand.terms.clone();
            let mut read = head.is_some() || items.is_some();
            for term in terms.values_mut() {
                if let Some(said) = written(term)? {
                    *term = said;
                    read = true;
                }
            }
            read.then(|| {
                let items = items.unwrap_or_else(|| operand.items.clone());
                let head = head.unwrap_or_else(|| (**operator).clone());
                Syntax::Application(Box::new(head), Parameters { items, terms })
            })
        }
        Syntax::Tuple(items) => {
            for item in items {
                if let Some(Syntax::Map(entries)) = crate::pattern::rest_of(item)
                    && !is_ordered(item)
                    && let [(key @ Syntax::Variable(_), row)] = entries.as_slice()
                {
                    return Err(ShapeError::Keyed {
                        said: item.to_string(),
                        row: row.to_string(),
                        key: key.to_string(),
                    });
                }
            }
            each_written(items)?.map(Syntax::Tuple)
        }
        Syntax::Map(entries) if crate::select::is_set(tree) => {
            for (_, member) in entries {
                let Some(next) = crate::pattern::rest_of(member).filter(|_| !is_ordered(member))
                else {
                    continue;
                };
                if let Some((row, _)) = list(next)? {
                    return Err(ShapeError::ListInSet {
                        said: member.to_string(),
                        list: next.to_string(),
                        row: row.to_string(),
                    });
                }
                if distinct(next) {
                    // The set of one set is that set.
                    return match entries.len() {
                        1 => Ok(Some(written(next)?.unwrap_or_else(|| next.clone()))),
                        _ => Err(ShapeError::SetAmong(member.to_string(), next.to_string())),
                    };
                }
            }
            let members: Vec<Syntax> = entries.iter().map(|(_, member)| member.clone()).collect();
            each_written(&members)?.map(crate::phase::set)
        }
        Syntax::Map(entries) => {
            let gathers = |(key, next): &&(Syntax, Syntax)| {
                crate::pattern::dots(key)
                    && (distinct(next) || next.applies() == Some(crate::primitive::LIST))
            };
            if let Some((_, next)) = entries.iter().find(gathers) {
                return Err(ShapeError::ListInRecord(next.to_string()));
            }
            let mut read = false;
            let mut kept = entries.clone();
            for (key, value) in &mut kept {
                for part in [key, value] {
                    if let Some(said) = written(part)? {
                        *part = said;
                        read = true;
                    }
                }
            }
            read.then_some(Syntax::Map(kept))
        }
        _ => None,
    })
}

/// The variables `tree` takes one collection of each by, `?t` of `[... ?t]`
/// and of `#{... ?t}`.
pub(crate) fn taken(tree: &Syntax) -> Vec<&str> {
    let within = |part| match crate::pattern::rest_of(part) {
        Some(Syntax::Variable(name)) => vec![name.as_str()],
        _ => taken(part),
    };
    match tree {
        Syntax::Tuple(items) => items.iter().flat_map(within).collect(),
        Syntax::Map(entries) => entries.iter().flat_map(|(_, part)| within(part)).collect(),
        _ => Vec::new(),
    }
}

/// `items`, each as [`written`] reads it. `None` where none holds a list.
fn each_written(items: &[Syntax]) -> Result<Option<Vec<Syntax>>, ShapeError> {
    let mut kept: Option<Vec<Syntax>> = None;
    for (at, item) in items.iter().enumerate() {
        if let Some(said) = written(item)? {
            kept.get_or_insert_with(|| items.to_vec())[at] = said;
        }
    }
    Ok(kept)
}

/// The row and the key of `tree`, `(list ROW :by ?at)`. One that says no
/// variable to go by is refused.
fn list(tree: &Syntax) -> Result<Option<(&Syntax, &Syntax)>, ShapeError> {
    if tree.applies() != Some(crate::primitive::LIST) {
        return Ok(None);
    }
    match crate::primitive::by(tree) {
        Some((row, key @ Syntax::Variable(_)))
            if *row != Syntax::Blank && crate::pattern::rest_of(row).is_none() =>
        {
            Ok(Some((row, key)))
        }
        _ => Err(ShapeError::Unlisted(tree.to_string())),
    }
}

/// The rows `row` in the order of `key`, as the phases read them.
fn ordered(row: &Syntax, key: &Syntax) -> Result<Syntax, ShapeError> {
    let row = written(row)?.unwrap_or_else(|| row.clone());
    Ok(Syntax::Application(
        Box::new(Syntax::Reference(ORDERED.into())),
        Parameters {
            items: vec![Syntax::Map(vec![(key.clone(), row)])],
            terms: Default::default(),
        },
    ))
}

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
/// values `?x` takes across the rows, or how many there are. A field of the
/// record a rule concludes gathers by `(max ?x)` and `(min ?x)` too, one
/// that is drawn does not. Its rows
/// are a level, as a spread's are, and none is placed: the value of the
/// field is one value of the row above, replaced whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gather {
    /// `(distinct ?x)`: the set of the values, `#{}` for none.
    Distinct,
    /// `(count ?x)`: how many distinct values, 0 for none.
    Count,
    /// `(max ?x)`: the greatest value, and no row above for none.
    Max,
    /// `(min ?x)`: the least value, and no row above for none.
    Min,
}

impl Gather {
    const ALL: [Gather; 4] = [Gather::Distinct, Gather::Count, Gather::Max, Gather::Min];

    /// The word an author writes it with.
    pub fn word(self) -> &'static str {
        match self {
            Gather::Distinct => "distinct",
            Gather::Count => "count",
            Gather::Max => "max",
            Gather::Min => "min",
        }
    }

    /// The operator of its node: a name no text reads as.
    fn operator(self) -> &'static str {
        match self {
            Gather::Distinct => "gather distinct",
            Gather::Count => "gather count",
            Gather::Max => "gather max",
            Gather::Min => "gather min",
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
        (Gather::ALL.into_iter()).find(|gather| gather.operator() == name)
    }

    /// Whether it is one of what it gathers, and none of nothing.
    pub(crate) fn elects(self) -> bool {
        matches!(self, Gather::Max | Gather::Min)
    }

    /// The node of `(word ?x)` written where a value stands, where `tree`
    /// is one: of a word a view gathers by too.
    pub(crate) fn written(tree: &Syntax) -> Option<Syntax> {
        Self::node_of(tree, |gather| !gather.elects())
    }

    /// The node of `(max ?x)` or `(min ?x)` in a field of the record a rule
    /// concludes, where `tree` is one.
    pub(crate) fn elected(tree: &Syntax) -> Option<Syntax> {
        Self::node_of(tree, Self::elects)
    }

    fn node_of(tree: &Syntax, takes: impl Fn(Gather) -> bool) -> Option<Syntax> {
        let Syntax::Application(operator, operand) = tree else {
            return None;
        };
        let Syntax::Reference(word) = &**operator else {
            return None;
        };
        let gather = (Gather::ALL.into_iter())
            .find(|gather| gather.word() == word)
            .filter(|gather| takes(*gather))?;
        match (operand.items.as_slice(), operand.terms.is_empty()) {
            ([Syntax::Variable(_)], true) => Some(Syntax::Application(
                Box::new(Syntax::Reference(gather.operator().into())),
                operand.clone(),
            )),
            _ => None,
        }
    }

    /// The node of the gathering `tree` says, in an author's word or as a node.
    pub(crate) fn node(tree: &Syntax) -> Option<Syntax> {
        Self::written(tree).or_else(|| Self::of(tree).map(|_| tree.clone()))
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
        || Gather::ALL.iter().any(|gather| name == gather.operator()))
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
            .any(|term| term != PLACED && term != SEEN)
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

/// The spread `next` says after `...`: a list, which [`written`] reads as
/// `{?at ROW}`, or a set, `(distinct ROW)`, as the node the shape reads.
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

/// The spread a repeat node is, as an author writes it: `... (list ROW :by ?at)`
/// or `... (distinct ROW)`, or the gathering, `(distinct ?x)`.
pub(crate) fn said(tree: &Syntax) -> String {
    if let (Some(gather), Some((row, _))) = (Gather::of(tree), parts(tree)) {
        return format!("({} {row})", gather.word());
    }
    match parts(tree) {
        Some((row, Some(key))) => format!("... (list {row} :by ?{key})"),
        Some((row, None)) => format!("... (distinct {row})"),
        None => tree.to_string(),
    }
}

/// `tree` with each spread of rows in it, a list [`written`] has read or `...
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
    match written(tree)? {
        Some(read) => nodes(&read),
        None => nodes(tree),
    }
}

/// [`collapsed`], of a tree whose lists [`written`] has read.
fn nodes(tree: &Syntax) -> Result<Syntax, ShapeError> {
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
                        kept.push(crate::pattern::rest(nodes(next)?));
                    } else {
                        return Err(ShapeError::Malformed(item.to_string()));
                    }
                    at += 1;
                    continue;
                }
                kept.push(match Gather::written(item) {
                    Some(gathered) => gathered,
                    None => nodes(item)?,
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
                            None => nodes(value)?,
                        },
                    ))
                })
                .collect::<Result<_, ShapeError>>()?,
        ),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(nodes(operator)?),
            Parameters {
                items: operand.items.iter().map(nodes).collect::<Result<_, _>>()?,
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| Ok((name.clone(), nodes(term)?)))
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
        *row = nodes(row)?;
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
        let keyed = collapsed(&one("[:ul ... (list [:li ?title] :by ?at)]")).unwrap();
        let Syntax::Tuple(items) = &keyed else {
            panic!("{keyed}")
        };
        assert_eq!(items.len(), 2);
        assert_eq!(
            parts(&items[1]).map(|(row, key)| (row.to_string(), key.map(str::to_string))),
            Some(("[:li ?title]".into(), Some("at".into())))
        );
        assert_eq!(said(&items[1]), "... (list [:li ?title] :by ?at)");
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
