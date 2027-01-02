//! What the words make of the forms of one document, each form walked once.
//!
//! The phases ask it of a form several times over: what it claims, whether it
//! derives, which macros it took, and what it expands to, once for each pass
//! that types the concepts. To walk a form takes most of the time a document
//! is read in, and what it comes to follows from the form and the words alone.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use crate::phase::Refusal;
use crate::phase::expand::{Expanded, Walk, Words};
use crate::syntax::Syntax;

/// What [`Words::expanded_all`] gives of a form.
pub(super) type Expands = Result<Option<Expanded>, Refusal>;

/// A form, and what was asked of it so far.
struct Kept {
    tree: Syntax,
    walk: Option<Rc<Walk>>,
    expands: Option<Rc<Expands>>,
}

/// The walks of the forms of a document through its words.
pub(super) struct Walks<'w> {
    pub words: &'w Words,
    /// By the form's place in the document: a phase may write a form anew in
    /// its place, and each of the forms that stood there is one of its own.
    kept: RefCell<BTreeMap<usize, Vec<Kept>>>,
}

impl<'w> Walks<'w> {
    pub fn of(words: &'w Words) -> Self {
        Self {
            words,
            kept: RefCell::default(),
        }
    }

    /// [`Words::walked`], of `tree`, the form at `at`.
    pub fn walked(&self, at: usize, tree: &Syntax) -> Rc<Walk> {
        self.asked(at, tree, |kept| {
            let walk = || Rc::new(self.words.walked(tree));
            Rc::clone(kept.walk.get_or_insert_with(walk))
        })
    }

    /// [`Words::expanded_all`], of `tree`, the form at `at`.
    pub fn expanded(&self, at: usize, tree: &Syntax) -> Rc<Expands> {
        self.asked(at, tree, |kept| {
            let expands = || Rc::new(self.words.expanded_all(tree));
            Rc::clone(kept.expands.get_or_insert_with(expands))
        })
    }

    fn asked<T>(&self, at: usize, tree: &Syntax, ask: impl FnOnce(&mut Kept) -> T) -> T {
        let mut kept = self.kept.borrow_mut();
        let stood = kept.entry(at).or_default();
        let found = stood.iter().position(|kept| kept.tree == *tree);
        let found = found.unwrap_or_else(|| {
            stood.push(Kept {
                tree: tree.clone(),
                walk: None,
                expands: None,
            });
            stood.len() - 1
        });
        ask(&mut stood[found])
    }
}
