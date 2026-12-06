//! Reading: text to forms, the notation's own data. The comment above a
//! form is sugar for its `:description`, so reading puts it in the form,
//! as a pair right after the head (`guide/src/definitions.md`,
//! "Reading"): F2 of the chapter reads as
//!
//! ```clj
//! (assert (?item :grocery/done ?flipped)
//!   :description "Toggling an item flips whether it is done."
//!   :name :grocery/flip
//!   (:invoke! :grocery/toggle {:item ?item})
//!   (?item :grocery/item {:done ?done})
//!   (?done boolean/not ?flipped))
//! ```
//!
//! A core form, `(induce {…})` or `(deduce {…})`, takes it as a key of
//! its map. A form that already says `:description` keeps what it says.

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::Syntax;
use crate::written::Segment;

use super::{is_fact, keyword};

/// The forms `text` holds, each with the comment above it as its
/// `:description`. A text that does not read is refused whole, as
/// [`crate::parse`] refuses it.
pub fn read(text: &str) -> Result<Vec<Syntax>, Error> {
    let (trees, written) = crate::parse_written(text)?;
    Ok(trees
        .into_iter()
        .enumerate()
        .map(|(at, tree)| {
            match crate::written::description(written.comments(&[Segment::Item(at)])) {
                Some(said) => described(tree, said),
                None => tree,
            }
        })
        .collect())
}

/// `tree` with `said` as its `:description`, where it has none.
pub(crate) fn described(mut tree: Syntax, said: String) -> Syntax {
    let text = Syntax::Constant(Value::String(said));
    let core = matches!(tree.applies(), Some("induce" | "deduce"));
    let fact = is_fact(&tree);
    let Some(operand) = tree.operand_mut() else {
        return tree;
    };
    if core {
        if let Some(Syntax::Map(entries)) = operand.items.first_mut()
            && !entries
                .iter()
                .any(|(key, _)| super::member(key) == Some("description"))
        {
            entries.push((Syntax::Reference("description".into()), text));
        }
        return tree;
    }
    let says = operand
        .items
        .iter()
        .any(|item| item.as_label() == Some("description"));
    // A fact on its own has no head to put it after: it is data, and a
    // description of data is not kept.
    if says || operand.items.is_empty() || fact {
        return tree;
    }
    operand.items.insert(1, keyword("description"));
    operand.items.insert(2, text);
    tree
}
