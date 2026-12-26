//! A composite put together from its parts and written once.
//!
//! [`Composite::map`], [`Composite::tuple`], [`Composite::list`] and [`Composite::set`] each
//! answer a finished composite: its canonical bytes, table and all. A
//! composite made of those is written from them, so a value built from
//! its leaves up, a level at a call, reads every composite back and
//! writes it again at each level above it. What that costs grows with
//! the size of the value times its depth.
//!
//! A [`CompositeDraft`] is the same content, not yet written. Its parts
//! are values and drafts, and [`CompositeDraft::build`] writes the whole
//! of it once. The composite it builds is the one the nested calls
//! build, byte for byte: the encoder sorts and writes a draft's maps
//! and sets as it does a finished composite's content. A draft is refused
//! where the composite of the same parts is, with the same error: a key
//! that is a composite or a value that is NaN where the part is given,
//! and nesting past [`MAX_DEPTH`] at the draft that passes it.

use std::borrow::Borrow;

use super::encode::{Atom, Node, node, scalar};
use super::{Composite, CompositeError, MAX_DEPTH};
use crate::Value;

/// A map, a tuple, a list or a set that is not written yet: what
/// [`CompositeDraft::build`] makes a [`Composite`] of.
#[derive(Clone, Debug)]
pub struct CompositeDraft {
    content: Node,
    /// How deep the content nests, itself counted: never past
    /// [`MAX_DEPTH`].
    depth: usize,
}

/// One value in a [`CompositeDraft`]: a finished value, or a draft of a
/// composite nested in it.
#[derive(Clone, Debug)]
pub enum CompositePart {
    /// A value as it is. A composite stays in the buffer it is in.
    Value(Value),
    /// A composite not written yet.
    Draft(CompositeDraft),
}

impl From<Value> for CompositePart {
    fn from(value: Value) -> Self {
        CompositePart::Value(value)
    }
}

impl From<CompositeDraft> for CompositePart {
    fn from(draft: CompositeDraft) -> Self {
        CompositePart::Draft(draft)
    }
}

impl From<&Composite> for CompositeDraft {
    fn from(composite: &Composite) -> Self {
        let content = Node::Held(composite.clone());
        let depth = content.depth();
        CompositeDraft { content, depth }
    }
}

impl CompositePart {
    /// The part's content, and how deep it nests.
    fn node(self) -> Result<(Node, usize), CompositeError> {
        match self {
            CompositePart::Value(value) => {
                let node = node(&value)?;
                let depth = node.depth();
                Ok((node, depth))
            }
            CompositePart::Draft(draft) => Ok((draft.content, draft.depth)),
        }
    }
}

/// The nodes of `parts`, and the depth of a composite that holds them.
/// Refuses one deeper than [`MAX_DEPTH`], as the composite of the same
/// parts is refused.
fn held<P: Into<CompositePart>>(
    parts: impl IntoIterator<Item = P>,
) -> Result<(Vec<Node>, usize), CompositeError> {
    let parts = parts.into_iter();
    let mut nodes = Vec::with_capacity(parts.size_hint().0);
    let mut deepest = 0;
    for part in parts {
        let (node, depth) = part.into().node()?;
        deepest = deepest.max(depth);
        nodes.push(node);
    }
    within(nodes, deepest + 1)
}

fn within<T>(content: T, depth: usize) -> Result<(T, usize), CompositeError> {
    if depth > MAX_DEPTH {
        return Err(CompositeError::TooDeep);
    }
    Ok((content, depth))
}

impl CompositeDraft {
    /// The draft of the map [`Composite::map`] makes of `entries`, each
    /// a key and a part. A key is a value or a borrow of one, so the
    /// keys a caller writes again and again are made once.
    pub fn map<I, K, P>(entries: I) -> Result<Self, CompositeError>
    where
        I: IntoIterator<Item = (K, P)>,
        K: Borrow<Value>,
        P: Into<CompositePart>,
    {
        let entries = entries.into_iter();
        let mut held = Vec::with_capacity(entries.size_hint().0);
        let mut deepest = 0;
        for (key, part) in entries {
            let (node, depth) = part.into().node()?;
            deepest = deepest.max(depth);
            held.push((Atom::from(scalar(key.borrow())?), node));
        }
        let (held, depth) = within(held, deepest + 1)?;
        Ok(Self {
            content: Node::Map(held),
            depth,
        })
    }

    /// The draft of the tuple [`Composite::tuple`] makes of `items`.
    pub fn tuple<I, P>(items: I) -> Result<Self, CompositeError>
    where
        I: IntoIterator<Item = P>,
        P: Into<CompositePart>,
    {
        let (items, depth) = held(items)?;
        Ok(Self {
            content: Node::Tuple(items),
            depth,
        })
    }

    /// The draft of the list [`Composite::list`] makes of `items`.
    pub fn list<I, P>(items: I) -> Result<Self, CompositeError>
    where
        I: IntoIterator<Item = P>,
        P: Into<CompositePart>,
    {
        let (items, depth) = held(items)?;
        Ok(Self {
            content: Node::List(items),
            depth,
        })
    }

    /// The draft of the set [`Composite::set`] makes of `members`.
    pub fn set<I, P>(members: I) -> Result<Self, CompositeError>
    where
        I: IntoIterator<Item = P>,
        P: Into<CompositePart>,
    {
        let (members, depth) = held(members)?;
        Ok(Self {
            content: Node::Set(members),
            depth,
        })
    }

    /// This draft with what `after` holds after its own: the entries of a
    /// map, the members of a set, or the items of a tuple or a list.
    /// Refused, as [`CompositeError::Malformed`], for two that are not one
    /// kind. Given a [`Composite`], none of what it holds is decoded.
    pub fn followed_by(self, after: impl Into<CompositeDraft>) -> Result<Self, CompositeError> {
        let CompositeDraft { content, depth } = self;
        let mut content = content.opened();
        let after = after.into();
        match (&mut content, after.content.opened()) {
            (Node::Map(own), Node::Map(more)) => own.extend(more),
            (Node::Tuple(own), Node::Tuple(more))
            | (Node::List(own), Node::List(more))
            | (Node::Set(own), Node::Set(more)) => own.extend(more),
            _ => return Err(CompositeError::Malformed),
        }
        Ok(Self {
            content,
            depth: depth.max(after.depth),
        })
    }

    /// The composite this is a draft of, written once: the one made by
    /// building each nested draft and holding it as a value. Refused
    /// only for bytes that would not fit a composite.
    pub fn build(&self) -> Result<Composite, CompositeError> {
        Composite::of(&self.content)
    }
}
