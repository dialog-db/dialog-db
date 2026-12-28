//! Reads a definition, or a pattern, that [`kept`] made ready to be matched.
//!
//! [`kept`]: crate::supplied::asked::kept

use crate::pattern::{REST, rest};
use crate::phase::apply;
use crate::supplied::asked::{KEPT_OPTION, KEPT_REST, KEPT_SET, within};
use crate::syntax::Syntax;

/// The members of a set a definition is to hold member by member.
pub(super) fn each_member(tree: &Syntax) -> Option<&[Syntax]> {
    match tree {
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(name) if name == KEPT_SET) => {
            Some(&operand.items)
        }
        _ => None,
    }
}

/// `word` applied to `held` alone, `None` for any other tree.
fn applied<'t>(tree: &'t Syntax, word: &str) -> Option<&'t Syntax> {
    match tree {
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(name) if name == word) => {
            match operand.items.as_slice() {
                [held] => Some(held),
                _ => None,
            }
        }
        _ => None,
    }
}

/// `tree` as it is written, of one `kept`.
pub(super) fn said(tree: &Syntax) -> Syntax {
    if let Some(held) = applied(tree, KEPT_REST) {
        return rest(said(held));
    }
    if let Some(held) = applied(tree, KEPT_OPTION) {
        return apply("option", vec![said(held)]);
    }
    match tree {
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| {
                    let key = match key {
                        Syntax::Reference(name) if name == KEPT_REST => {
                            Syntax::Reference(REST.into())
                        }
                        key => key.clone(),
                    };
                    (key, said(value))
                })
                .collect(),
        ),
        tree => within(tree, &said),
    }
}

/// Whether `tree` is a `... x`, `kept`.
pub(super) fn is_kept_rest(tree: &Syntax) -> bool {
    applied(tree, KEPT_REST).is_some()
}

/// Whether `tree` is a `... x` or an `(option x)`, `kept`.
pub(super) fn is_kept(tree: &Syntax) -> bool {
    applied(tree, KEPT_REST).is_some() || applied(tree, KEPT_OPTION).is_some()
}

/// Whether an entry of a definition's record, `kept`, is `... _`.
pub(super) fn is_kept_open(key: &Syntax, value: &Syntax) -> bool {
    matches!((key, value), (Syntax::Reference(key), Syntax::Blank) if key == KEPT_REST)
}

/// What the entry of a definition `kept` as `tree` holds, where it says
/// `(option x)`.
pub(super) fn kept_option(tree: &Syntax) -> Option<&Syntax> {
    applied(tree, KEPT_OPTION)
}
