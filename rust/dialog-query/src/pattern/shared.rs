//! What a map or a list pattern holds, shared by its clones.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::{Arc, OnceLock};

use crate::term::Term;
use crate::types::Any;

/// What a pattern holds, and the variable standing for the value it is a
/// pattern of ([`Shape::whole_of`](super::Shape::whole_of)) once that was
/// asked for.
///
/// The markup of a page is one pattern of hundreds, and compiling a rule asks
/// its premise for its parameters some hundred times, each time with a clone
/// of the pattern and the variable, which is named by all the pattern says. So
/// a clone is a reference count, and the variable is made once.
///
/// That is sound because what is held never changes: a pattern that is made
/// into another is taken out ([`into_held`](Self::into_held)) and held anew.
/// The variable is no part of what the pattern is, so two of one content are
/// equal whether it was made or not.
pub(super) struct Shared<T>(Arc<Node<T>>);

struct Node<T> {
    held: T,
    whole: OnceLock<Term<Any>>,
}

impl<T> Shared<T> {
    pub(super) fn new(held: T) -> Self {
        Self(Arc::new(Node {
            held,
            whole: OnceLock::new(),
        }))
    }

    /// The variable standing for the whole, made by `name` on first ask.
    pub(super) fn whole(&self, name: impl FnOnce() -> Term<Any>) -> &Term<Any> {
        self.0.whole.get_or_init(name)
    }
}

impl<T: Clone> Shared<T> {
    /// What is held, to make another pattern of.
    pub(super) fn into_held(self) -> T {
        match Arc::try_unwrap(self.0) {
            Ok(node) => node.held,
            Err(shared) => shared.held.clone(),
        }
    }
}

impl<T> Deref for Shared<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0.held
    }
}

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T: fmt::Debug> fmt::Debug for Shared<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.held.fmt(f)
    }
}

impl<T: Eq> PartialEq for Shared<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.held == other.0.held
    }
}

impl<T: Eq> Eq for Shared<T> {}

impl<T: Hash> Hash for Shared<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.held.hash(state);
    }
}
