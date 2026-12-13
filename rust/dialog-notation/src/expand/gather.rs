//! The refusals of the old spelling's `(distinct …)` and of the retired
//! `(view …)` form, where the walker meets them.
//!
//! A concept in the agreed spelling gathers a field, `(concept (?t
//! :todo/card {:tags (distinct ?g)}) …)`, and the phases compile it
//! before the walker sees it. What reaches the walker still writing
//! `(distinct …)` writes it where nothing gathers: in what a `select`
//! asks, in a rule, or in a write.

use crate::Error;
use crate::select::DISTINCT;
use crate::syntax::Syntax;

use super::{Expander, items};

/// The word a read's term gathers with, `(distinct ?x)`.
pub(super) const DISTINCT_WORD: &str = DISTINCT;

/// Every `(distinct …)` in a tree, wherever it stands.
fn collects_in(tree: &Syntax) -> Vec<&Syntax> {
    let mut found = Vec::new();
    fn walk<'a>(tree: &'a Syntax, found: &mut Vec<&'a Syntax>) {
        if tree.applies() == Some(DISTINCT) {
            found.push(tree);
            return;
        }
        match tree {
            Syntax::Application(operator, operand) => {
                walk(operator, found);
                operand.items.iter().for_each(|item| walk(item, found));
                operand.terms.values().for_each(|term| walk(term, found));
            }
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                walk(key, found);
                walk(value, found);
            }),
            Syntax::Tuple(items) => items.iter().for_each(|item| walk(item, found)),
            _ => {}
        }
    }
    walk(tree, &mut found);
    found
}

/// What the retired `(view ?x template)` is refused with: a view is a
/// rule whose value is markup, `view` with a head and the markup bound
/// by an equality (`design/views/differential-subscriptions.md`, §1).
pub(crate) fn retired_view(tree: &Syntax) -> Error {
    Error::Retired(
        tree.to_string(),
        "a view is written `(view (?t :todo/row {:html ?row}) (?t :todo/title ?title) (?row = \
         [:li ?title]))`, its relation declared `(claim (:todo/row {:html any}) \
         :app.todo/row)`, and selected `(select (?t :todo/row {:html ?row}))`"
            .into(),
    )
}

impl Expander {
    /// The refusals of a `(distinct …)` where nothing gathers it and of
    /// the retired `(view …)`. `None` for any other tree.
    pub(super) fn gather_refusals(&mut self, tree: &Syntax) -> Result<Option<Vec<Syntax>>, Error> {
        match tree.applies() {
            Some("select") => {
                if let Some(found) = collects_in(tree).first() {
                    let found = (*found).clone();
                    return self.about(&found, |_| {
                        Err(Error::Refused(format!(
                            "{found} stands in what is asked: the whole of a field is gathered \
                             in a concept's head, `(concept (?t :todo/card {{:tags (distinct \
                             ?g)}}) (?t :todo/tag ?g))`, and the select reads that field"
                        )))
                    });
                }
                Ok(None)
            }
            Some("view") => Err(retired_view(tree)),
            Some(word @ ("rule" | "concept" | "assert" | "retract")) => {
                let word = word.to_string();
                // A write's head that collects is a write of the whole.
                let head = items(tree).first();
                let written = match word.as_str() {
                    "assert" | "retract" => head,
                    _ => head.filter(|head| matches!(head.applies(), Some("assert" | "retract"))),
                };
                if let Some(found) = written.and_then(|head| collects_in(head).first().copied()) {
                    let found = found.clone();
                    return self.about(&found, |_| {
                        Err(Error::Refused(format!(
                            "{found} writes the whole of a field: a write goes through one \
                             entry, `(assert (notebook/blocks ?n block: {{\"N3\" block:x}}))`, \
                             and the whole is not written"
                        )))
                    });
                }
                if let Some(found) = collects_in(tree).first() {
                    let found = (*found).clone();
                    let why = if word == "concept" {
                        "the field of a concept's head gathers it, `(concept (?t :todo/card \
                         {:tags (distinct ?g)}) (?t :todo/tag ?g))`"
                    } else {
                        "a rule's conclusion is read by rules, so a fold in one could feed itself"
                    };
                    return self.about(&found, |_| {
                        Err(Error::Refused(format!(
                            "{found} stands in a {word}, where nothing gathers it: {why}"
                        )))
                    });
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }
}
