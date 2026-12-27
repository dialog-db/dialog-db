//! The least and the greatest of a listing's cases, which have no order.
//!
//! A listing means the same in whatever order its cases are written, so
//! `(max ?p)` where `?p` is one of `[:low :mid :high]` asks for what is not
//! said. Dialog-DB would answer by the names, `:mid`, which no reader of the
//! listing expects, so the check refuses it. A rule a peer stored so is run as
//! it stands.

use std::collections::BTreeSet;

use super::claim::{Relations, Type};
use super::fold::HEAD_FOLDS;
use super::view::{Bound, types_written};
use super::{Refusal, is_data, wrapped};
use crate::Error;
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

/// Whether `tree` takes the least or the greatest of a variable anywhere it is
/// said of something, a cheap question before the types are asked.
pub(crate) fn elects(tree: &Syntax) -> bool {
    !elections(tree).is_empty()
}

/// The refusal of the first election in `tree`, in the order written, of a
/// variable that one of `premises` reads as a listing's case.
///
/// The types are what the claims say ([`types_written`]). What a concept no
/// claim is written for concludes is not asked, since its definitions come in
/// any order and more may follow.
pub(crate) fn unranked(
    tree: &Syntax,
    premises: &[Syntax],
    relations: &Relations,
) -> Option<Refusal> {
    let elections = elections(tree);
    if elections.is_empty() {
        return None;
    }
    let types = types_written(premises, relations);
    elections.into_iter().find_map(|(at, word, name)| {
        let listing = match types.get(&name)? {
            Bound::Typed(kind) => std::slice::from_ref(kind),
            Bound::All(kinds) => kinds.as_slice(),
            _ => return None,
        }
        .iter()
        .find(|kind| matches!(kind, Type::Enum(cases) if cases.len() > 1))?;
        Some((
            at,
            Error::Unranked(word.into(), format!("?{name}"), listing.form().to_string()),
        ))
    })
}

/// Each `(max ?x)` and `(min ?x)` in `tree`, where it stands and the variable.
/// What is quoted is data, and elects nothing.
fn elections(tree: &Syntax) -> Vec<(Path, &'static str, String)> {
    let mut found = Vec::new();
    let mut left = vec![(Path::new(), tree)];
    let mut seen = BTreeSet::new();
    while let Some((at, tree)) = left.pop() {
        if is_data(tree) {
            continue;
        }
        let election = HEAD_FOLDS
            .iter()
            .find_map(|word| match wrapped(tree, word) {
                Some(Syntax::Variable(name)) => Some((*word, name.clone())),
                _ => None,
            });
        if let Some((word, name)) = election {
            if seen.insert((word, name.clone())) {
                found.push((at, word, name));
            }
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
                for (name, term) in operand.terms.iter().rev() {
                    left.push((under(Segment::Term(name.clone())), term));
                }
                for (item, part) in operand.items.iter().enumerate().rev() {
                    left.push((under(Segment::Item(item)), part));
                }
                left.push((under(Segment::Operator), operator));
            }
            Syntax::Tuple(items) => {
                for (item, part) in items.iter().enumerate().rev() {
                    left.push((under(Segment::Item(item)), part));
                }
            }
            Syntax::Map(entries) => {
                for (entry, (key, value)) in entries.iter().enumerate().rev() {
                    left.push((under(Segment::Value(entry)), value));
                    left.push((under(Segment::Key(entry)), key));
                }
            }
            _ => {}
        }
    }
    found
}
