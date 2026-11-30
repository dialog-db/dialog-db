//! The receiving end of tree edits: the edits a renderer applies, a
//! retained tree they are applied to, and the codec that carries them.
//!
//! These live beside the notation's renderers, their only users. The
//! mount layer that produces them from a view's changes is the plan's
//! next step (`design/views/plan.md`); a node's ID is opaque here.

use std::collections::HashMap;
use std::sync::Arc;

pub mod wire;

/// A node's identity in the tree a receiver holds.
pub type TreeId = Arc<str>;

/// A child position. `None` for the parent denotes the forest's roots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreePosition {
    /// The parent of the child.
    pub parent: Option<TreeId>,
    /// The existing sibling to insert before; `None` appends.
    pub before: Option<TreeId>,
}

/// An operation on the tree the receiver already holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TreeEdit<V> {
    /// Insert one node with no children.
    Insert {
        /// The new node's ID.
        id: TreeId,
        /// Where to insert it.
        at: TreePosition,
        /// The node's own value.
        value: V,
    },
    /// Change one node's value, keeping its children.
    Set {
        /// The node to edit.
        id: TreeId,
        /// Its new value.
        value: V,
    },
    /// Relocate an existing node and its subtree, under its parent or
    /// another.
    Move {
        /// The node to relocate.
        id: TreeId,
        /// Its destination, relative to an existing sibling.
        to: TreePosition,
    },
    /// Remove a node and its subtree.
    Remove {
        /// The root of the subtree to remove.
        id: TreeId,
    },
}

/// What made an edit inapplicable to the tree a receiver holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// A node of that path is already held.
    Duplicate,
    /// No node of that path is held.
    Missing,
    /// The parent named is not held.
    MissingParent,
    /// The sibling named is not a child of the parent named.
    Anchor,
    /// The node would stand under itself.
    Cycle,
}

/// An edit the receiver's tree cannot apply.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("{reason:?}: {id}")]
pub struct EditError {
    /// The node involved.
    pub id: TreeId,
    /// What made the edit inapplicable.
    pub reason: Refusal,
}

fn refused(id: &TreeId, reason: Refusal) -> EditError {
    EditError {
        id: id.clone(),
        reason,
    }
}

#[derive(Default)]
struct Ends {
    first: Option<TreeId>,
    last: Option<TreeId>,
}

struct Node<V> {
    value: V,
    parent: Option<TreeId>,
    prev: Option<TreeId>,
    next: Option<TreeId>,
    children: Ends,
}

/// A DOM-independent receiver of tree edits. Sibling links allow an
/// insertion by anchor without walking or shifting siblings.
pub struct EditedTree<V> {
    nodes: HashMap<TreeId, Node<V>>,
    roots: Ends,
}

impl<V> Default for EditedTree<V> {
    fn default() -> Self {
        Self {
            nodes: HashMap::new(),
            roots: Ends::default(),
        }
    }
}

impl<V> EditedTree<V> {
    /// The node's local value.
    pub fn value(&self, id: &str) -> Option<&V> {
        self.nodes.get(id).map(|node| &node.value)
    }

    /// The node's parent, `None` for a root or a node not held.
    pub fn parent(&self, id: &str) -> Option<&str> {
        self.nodes.get(id)?.parent.as_deref()
    }

    /// Children in order, or roots when `parent` is `None`.
    pub fn children<'a>(&'a self, parent: Option<&str>) -> impl Iterator<Item = &'a str> + 'a {
        let first = match parent {
            Some(id) => self
                .nodes
                .get(id)
                .and_then(|node| node.children.first.as_ref()),
            None => self.roots.first.as_ref(),
        };
        std::iter::successors(first, |id| {
            self.nodes.get(*id).and_then(|node| node.next.as_ref())
        })
        .map(AsRef::as_ref)
    }

    /// Apply one edit. A rejected edit leaves the tree unchanged.
    /// A producer's batch is applied in its given order.
    pub fn apply(&mut self, edit: TreeEdit<V>) -> Result<(), EditError> {
        match edit {
            TreeEdit::Insert { id, at, value } => {
                if self.nodes.contains_key(&id) {
                    return Err(refused(&id, Refusal::Duplicate));
                }
                self.check_position(&id, None, &at)?;
                self.nodes.insert(
                    id.clone(),
                    Node {
                        value,
                        parent: None,
                        prev: None,
                        next: None,
                        children: Ends::default(),
                    },
                );
                self.attach(&id, at)?;
            }
            TreeEdit::Set { id, value } => {
                self.nodes
                    .get_mut(&id)
                    .ok_or_else(|| refused(&id, Refusal::Missing))?
                    .value = value;
            }
            TreeEdit::Move { id, to } => {
                if !self.nodes.contains_key(&id) {
                    return Err(refused(&id, Refusal::Missing));
                }
                self.check_position(&id, Some(&id), &to)?;
                self.detach(&id)?;
                self.attach(&id, to)?;
            }
            TreeEdit::Remove { id } => {
                if !self.nodes.contains_key(&id) {
                    return Err(refused(&id, Refusal::Missing));
                }
                self.detach(&id)?;
                for id in self.subtree(&id) {
                    self.nodes.remove(&id);
                }
            }
        }
        Ok(())
    }

    /// The node at `id` and every node under it.
    fn subtree(&self, id: &TreeId) -> Vec<TreeId> {
        let mut found = Vec::new();
        let mut pending = vec![id.clone()];
        while let Some(id) = pending.pop() {
            pending.extend(self.children(Some(&id)).map(TreeId::from));
            found.push(id);
        }
        found
    }

    /// Whether `at` is a place for `id`; `held` is the node's path now,
    /// for a node already in the tree.
    fn check_position(
        &self,
        id: &TreeId,
        held: Option<&TreeId>,
        at: &TreePosition,
    ) -> Result<(), EditError> {
        if let Some(before) = &at.before
            && (Some(before) == held
                || before == id
                || !self
                    .nodes
                    .get(before)
                    .is_some_and(|node| node.parent == at.parent))
        {
            return Err(refused(id, Refusal::Anchor));
        }
        let mut cursor = at.parent.as_ref();
        while let Some(parent) = cursor {
            if Some(parent) == held {
                return Err(refused(id, Refusal::Cycle));
            }
            cursor = self
                .nodes
                .get(parent)
                .ok_or_else(|| refused(id, Refusal::MissingParent))?
                .parent
                .as_ref();
        }
        Ok(())
    }

    fn ends_mut(&mut self, parent: Option<&TreeId>) -> Result<&mut Ends, EditError> {
        match parent {
            Some(id) => self
                .nodes
                .get_mut(id)
                .map(|node| &mut node.children)
                .ok_or_else(|| refused(id, Refusal::MissingParent)),
            None => Ok(&mut self.roots),
        }
    }

    fn node_mut(&mut self, id: &TreeId) -> Result<&mut Node<V>, EditError> {
        self.nodes
            .get_mut(id)
            .ok_or_else(|| refused(id, Refusal::Missing))
    }

    fn link(
        &mut self,
        parent: Option<&TreeId>,
        prev: Option<&TreeId>,
        next: Option<&TreeId>,
        first: Option<TreeId>,
        last: Option<TreeId>,
    ) -> Result<(), EditError> {
        match prev {
            Some(prev) => self.node_mut(prev)?.next = first,
            None => self.ends_mut(parent)?.first = first,
        }
        match next {
            Some(next) => self.node_mut(next)?.prev = last,
            None => self.ends_mut(parent)?.last = last,
        }
        Ok(())
    }

    fn detach(&mut self, id: &TreeId) -> Result<(), EditError> {
        let node = self.node_mut(id)?;
        let (parent, prev, next) = (node.parent.take(), node.prev.take(), node.next.take());
        self.link(
            parent.as_ref(),
            prev.as_ref(),
            next.as_ref(),
            next.clone(),
            prev.clone(),
        )
    }

    fn attach(&mut self, id: &TreeId, at: TreePosition) -> Result<(), EditError> {
        let prev = match &at.before {
            Some(before) => self.node_mut(before)?.prev.clone(),
            None => self.ends_mut(at.parent.as_ref())?.last.clone(),
        };
        self.link(
            at.parent.as_ref(),
            prev.as_ref(),
            at.before.as_ref(),
            Some(id.clone()),
            Some(id.clone()),
        )?;
        let node = self.node_mut(id)?;
        (node.parent, node.prev, node.next) = (at.parent, prev, at.before);
        Ok(())
    }
}
