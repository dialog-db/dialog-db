//! The least and the greatest of a listing's cases, which have no order.
//!
//! A listing means the same in whatever order its cases are written, so
//! `(max ?p)` where `?p` is one of `[:low :mid :high]` asks for what is not
//! said. Dialog-DB would answer by the names, `:mid`, which no reader of the
//! listing expects, so the check refuses it. A rule a peer stored so is run as
//! it stands.

use std::collections::BTreeMap;

use super::claim::{Relations, Type};
use super::fold::HEAD_FOLDS;
use super::view::{Bound, types_written};
use super::{Refusal, is_data, wrapped};
use crate::Error;
use crate::primitive::listed;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

/// Whether `tree` takes the least or the greatest of a variable anywhere it is
/// said of something, a cheap question before the types are asked.
pub(crate) fn elects(tree: &Syntax) -> bool {
    !elections(tree).is_empty()
}

/// The refusal of the first election in `tree`, in the order written, of a
/// variable that is a listing's case where it is elected.
///
/// The types are what the claims say ([`types_written`]). What a concept no
/// claim is written for concludes is not asked, since its definitions come in
/// any order and more may follow.
pub(crate) fn unranked(
    tree: &Syntax,
    premises: &[Syntax],
    relations: &Relations,
) -> Option<Refusal> {
    let mut read: Option<BTreeMap<String, Bound>> = None;
    let selects = tree.word() == Some("select");
    elections(tree).into_iter().find_map(|election| {
        let name = &election.name;
        let all = read.get_or_insert_with(|| types_written(premises, relations));
        // An `unless` reads what it elects itself, and says nothing of the
        // variable outside it. A select's head reads too, and where another
        // premise says what it folds, only that says what is ranked.
        let own = match (election.absent, premises) {
            (Some(absent), _) => {
                let within = [premises, &absent.items].concat();
                Some(types_written(&within, relations))
            }
            (None, [_, body @ ..]) if selects && election.in_head() => {
                Some(types_written(body, relations)).filter(|types| types.contains_key(name))
            }
            _ => None,
        };
        let listing = listing(own.as_ref().unwrap_or(all).get(name)?)?;
        let refusal = Error::Unranked(
            election.word.into(),
            format!("?{name}"),
            listing.form().to_string(),
        );
        Some((election.at, refusal))
    })
}

/// The listing of several cases `bound` says a value is one of.
fn listing(bound: &Bound) -> Option<&Type> {
    let kinds = match bound {
        Bound::Typed(kind) => std::slice::from_ref(kind),
        Bound::All(kinds) => kinds.as_slice(),
        _ => return None,
    };
    kinds
        .iter()
        .find(|kind| matches!(kind, Type::Enum(cases) if cases.len() > 1))
}

/// A `(max ?x)` or a `(min ?x)`.
struct Election<'a> {
    /// Where it stands.
    at: Path,
    word: &'static str,
    /// The variable it ranks by.
    name: String,
    /// What the innermost `unless` around it holds.
    absent: Option<&'a Parameters>,
}

impl Election<'_> {
    /// Whether it stands in the first form of the tree.
    fn in_head(&self) -> bool {
        matches!(self.at.first(), Some(Segment::Item(0)))
    }
}

/// Each `(max ?x)` and `(min ?x)` in `tree`, and `(max ?y :by ?x)`, which
/// ranks by `?x`. What is quoted is data, and elects nothing.
fn elections(tree: &Syntax) -> Vec<Election<'_>> {
    let mut found = Vec::new();
    let mut left = vec![(Path::new(), tree, None)];
    while let Some((at, tree, absent)) = left.pop() {
        if is_data(tree) {
            continue;
        }
        let election = HEAD_FOLDS
            .iter()
            .filter(|word| tree.applies() == Some(**word))
            .find_map(|word| {
                let ranked = wrapped(tree, word).or_else(|| listed(tree).map(|(_, by)| by));
                match ranked {
                    Some(Syntax::Variable(name)) => Some((*word, name.clone())),
                    _ => None,
                }
            });
        if let Some((word, name)) = election {
            found.push(Election {
                at,
                word,
                name,
                absent,
            });
            continue;
        }
        let under = |segment: Segment| {
            let mut path = at.clone();
            path.push(segment);
            path
        };
        // Pushed last to first, so that they are read as written.
        match tree {
            Syntax::Application(operator, operand) => {
                let absent = match tree.applies() {
                    Some("unless") => Some(operand),
                    _ => absent,
                };
                for (name, term) in operand.terms.iter().rev() {
                    left.push((under(Segment::Term(name.clone())), term, absent));
                }
                for (item, part) in operand.items.iter().enumerate().rev() {
                    left.push((under(Segment::Item(item)), part, absent));
                }
                left.push((under(Segment::Operator), operator, absent));
            }
            Syntax::Tuple(items) => {
                for (item, part) in items.iter().enumerate().rev() {
                    left.push((under(Segment::Item(item)), part, absent));
                }
            }
            Syntax::Map(entries) => {
                for (entry, (key, value)) in entries.iter().enumerate().rev() {
                    left.push((under(Segment::Value(entry)), value, absent));
                    left.push((under(Segment::Key(entry)), key, absent));
                }
            }
            _ => {}
        }
    }
    found
}
