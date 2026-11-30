//! Ordered edits to a keyed result tree. A node is named by its path
//! from the root; it carries its own value, and its descendants are
//! edited independently.
//!
//! Each step of a path is a [`Segment`]: the field or template slot a
//! node stands in, and the entity or value under it. The same entity
//! reached through two parents, or through two fields of one parent, is
//! two nodes with two paths. Identity is therefore a function of the
//! data: two projections over the same facts name every node alike.
//!
//! A batch that removes an entity at its one path and inserts it at one
//! other names the old path on the insert ([`TreeEdit::Insert`]'s
//! `from`), so a receiver can keep the node and its subtree.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::mem;
use std::sync::Arc;

use base58::ToBase58 as _;
use thiserror::Error;

use crate::Delta;

/// A node's path from the root, as one string: each segment appended to
/// its parent's path, so a descendant's ID starts with its ancestor's.
pub type TreeId = Arc<str>;

/// One step of a path: the field or slot a node stands in, and the
/// entity or value under it, by its bytes. A slot that holds one node
/// whatever the data, such as a record's set of tags, has no key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Segment {
    /// The field or slot.
    pub label: String,
    /// The entity or value under it.
    pub key: Option<Vec<u8>>,
}

impl Segment {
    /// The path of this segment under `parent`, or of a root.
    pub fn under(&self, parent: Option<&str>) -> TreeId {
        // The label is length-prefixed and base58 has no `/`, so the
        // string names one sequence of segments.
        let mut path = format!(
            "{}/{}:{}",
            parent.unwrap_or(""),
            self.label.len(),
            self.label
        );
        if let Some(key) = &self.key {
            path.push('@');
            path.push_str(&key.to_base58());
        }
        path.into()
    }
}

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
    /// Insert one node. With `from`, the node held at that path is the
    /// one inserted: it leaves its old place with its subtree, and each
    /// descendant's ID has the `from` prefix replaced by `id`. Without
    /// it, the node has no children until later edits insert them.
    Insert {
        /// The new node's path.
        id: TreeId,
        /// Where to insert it.
        at: TreePosition,
        /// The node's own value.
        value: V,
        /// The path the same entity stood at before this batch.
        from: Option<TreeId>,
    },
    /// Change one node's value, keeping its children.
    Set {
        /// The node to edit.
        id: TreeId,
        /// Its new value.
        value: V,
    },
    /// Reorder a node among its siblings. Its parent and path stay.
    Move {
        /// The node to reorder.
        id: TreeId,
        /// Its new place, relative to an existing sibling.
        to: TreePosition,
    },
    /// Remove a node and its subtree.
    Remove {
        /// The root of the subtree to remove.
        id: TreeId,
    },
    /// Discard the whole tree. The edits after it reseed it.
    Reset,
}

/// One result row's contribution to the projection: one edge from a
/// parent to a child. Repeated identical contributions count as one
/// until the last is retracted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedNode<V> {
    /// The key of the node this one stands under, or `None` for a root.
    /// It is published under every path its parent is published at.
    pub parent: Option<TreeId>,
    /// Where it stands under its parent.
    pub segment: Segment,
    /// The key children name it by, for a node that is an entity. A
    /// value, which nothing stands under, has none.
    pub key: Option<TreeId>,
    /// Its bytewise sort key among siblings. Ties sort by path.
    pub order: Vec<u8>,
    /// Its local value. Children are separate contributions.
    pub value: V,
}

/// What made a batch of contributions invalid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TreeEditReason {
    /// A contribution was retracted more times than it was asserted.
    MissingContribution,
    /// Two different contributions stand at one segment of one parent.
    Conflict,
    /// A node would stand under itself.
    Cycle,
}

/// A contribution would make the tree invalid.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("{reason:?} at {at}")]
pub struct TreeEditError {
    /// The segment, or the path, involved.
    pub at: String,
    /// What made the batch invalid.
    pub reason: TreeEditReason,
}

type Edge = (Option<TreeId>, Segment);
type Siblings = BTreeSet<(Vec<u8>, TreeId)>;

struct Placed<V> {
    key: Option<TreeId>,
    parent: Option<TreeId>,
    order: Vec<u8>,
    value: V,
    children: Siblings,
}

/// What one batch changed in the published tree, before it is written
/// out as edits.
struct Change<V> {
    /// Paths published by this batch, with every descendant.
    fresh: BTreeSet<TreeId>,
    /// Paths no longer published, with what they held.
    gone: HashMap<TreeId, Placed<V>>,
    /// Paths still published whose order changed.
    reordered: BTreeSet<TreeId>,
    /// Paths still published whose value changed.
    revalued: BTreeSet<TreeId>,
}

/// The producer's index from result contributions to edits. A
/// contribution whose parent is not published is kept dormant until it
/// is. It keeps no serialized or assembled subtree.
pub struct TreeProjection<V> {
    edges: HashMap<Edge, (ProjectedNode<V>, i64)>,
    children: HashMap<Option<TreeId>, BTreeSet<Segment>>,
    published: HashMap<TreeId, Placed<V>>,
    roots: Siblings,
    instances: HashMap<TreeId, BTreeSet<TreeId>>,
}

impl<V> Default for TreeProjection<V> {
    fn default() -> Self {
        Self {
            edges: HashMap::new(),
            children: HashMap::new(),
            published: HashMap::new(),
            roots: Siblings::new(),
            instances: HashMap::new(),
        }
    }
}

fn invalid(at: impl Debug, reason: TreeEditReason) -> TreeEditError {
    TreeEditError {
        at: format!("{at:?}"),
        reason,
    }
}

impl<V: Clone + Eq> TreeProjection<V> {
    /// Apply a batch of changed contributions and return the edits from
    /// the previously published tree. After an error the projection is
    /// no longer consistent: discard it and seed a new one.
    pub fn apply(
        &mut self,
        delta: Delta<ProjectedNode<V>>,
    ) -> Result<Vec<TreeEdit<V>>, TreeEditError> {
        self.apply_changes(
            delta
                .retracted
                .into_iter()
                .map(|row| (row, -1))
                .chain(delta.asserted.into_iter().map(|row| (row, 1))),
        )
    }

    pub(crate) fn apply_changes(
        &mut self,
        changes: impl IntoIterator<Item = (ProjectedNode<V>, i64)>,
    ) -> Result<Vec<TreeEdit<V>>, TreeEditError> {
        // Consolidate across feeds before inspecting final edges: one
        // feed may still hold the old node while another has the new.
        let mut versions = BTreeMap::<Edge, Vec<(ProjectedNode<V>, i64)>>::new();
        for (row, diff) in changes {
            let held = versions
                .entry((row.parent.clone(), row.segment.clone()))
                .or_insert_with_key(|edge| self.edges.get(edge).cloned().into_iter().collect());
            if let Some((_, count)) = held.iter_mut().find(|(value, _)| *value == row) {
                *count += diff;
            } else {
                held.push((row, diff));
            }
        }
        let mut next = Vec::new();
        for (edge, versions) in versions {
            let mut held = None;
            for (row, count) in versions {
                if count < 0 {
                    return Err(invalid(&edge, TreeEditReason::MissingContribution));
                }
                if count > 0 && held.replace((row, count)).is_some() {
                    return Err(invalid(&edge, TreeEditReason::Conflict));
                }
            }
            next.push((edge, held));
        }

        // Each parent an edge changed under is reconciled at every path
        // it is published at, shallower paths first.
        let mut dirty = BTreeSet::new();
        for ((parent, segment), held) in next {
            let changed = self
                .edges
                .get(&(parent.clone(), segment.clone()))
                .map(|(row, _)| row)
                != held.as_ref().map(|(row, _)| row);
            if !changed {
                if let Some(held) = held {
                    self.edges.insert((parent, segment), held);
                }
                continue;
            }
            match held {
                Some(held) => {
                    self.children
                        .entry(parent.clone())
                        .or_default()
                        .insert(segment.clone());
                    self.edges.insert((parent.clone(), segment), held);
                }
                None => {
                    self.edges.remove(&(parent.clone(), segment.clone()));
                    if let Some(segments) = self.children.get_mut(&parent) {
                        segments.remove(&segment);
                        if segments.is_empty() {
                            self.children.remove(&parent);
                        }
                    }
                }
            }
            match &parent {
                None => {
                    dirty.insert((0, None));
                }
                Some(key) => dirty.extend(
                    self.instances
                        .get(key)
                        .into_iter()
                        .flatten()
                        .map(|path| (path.len(), Some(path.clone()))),
                ),
            }
        }
        let mut change = Change {
            fresh: BTreeSet::new(),
            gone: HashMap::new(),
            reordered: BTreeSet::new(),
            revalued: BTreeSet::new(),
        };
        for (_, path) in dirty {
            let key = match &path {
                None => None,
                Some(path) => match self.published.get(path) {
                    Some(placed) => placed.key.clone(),
                    None => continue,
                },
            };
            self.reconcile(path.as_ref(), key.as_ref(), &mut change)?;
        }
        Ok(self.edits(change))
    }

    fn siblings(&mut self, parent: Option<&TreeId>) -> Option<&mut Siblings> {
        match parent {
            None => Some(&mut self.roots),
            Some(path) => self
                .published
                .get_mut(path)
                .map(|placed| &mut placed.children),
        }
    }

    /// Bring the children published under `path` in line with the
    /// edges under `key`, the key the node at `path` stands for.
    fn reconcile(
        &mut self,
        path: Option<&TreeId>,
        key: Option<&TreeId>,
        change: &mut Change<V>,
    ) -> Result<(), TreeEditError> {
        // A value has no key, and nothing stands under it.
        let wanted: BTreeMap<TreeId, Segment> = if path.is_some() && key.is_none() {
            BTreeMap::new()
        } else {
            self.children
                .get(&key.cloned())
                .into_iter()
                .flatten()
                .map(|segment| (segment.under(path.map(AsRef::as_ref)), segment.clone()))
                .collect()
        };
        let held: Vec<TreeId> = self
            .siblings(path)
            .map(|siblings| siblings.iter().map(|(_, child)| child.clone()).collect())
            .unwrap_or_default();
        for child in held {
            if !wanted.contains_key(&child) {
                self.drop_subtree(&child, change);
            }
        }
        for (child, segment) in wanted {
            let Some((row, _)) = self.edges.get(&(key.cloned(), segment)) else {
                continue;
            };
            let row = row.clone();
            match self.published.get_mut(&child) {
                Some(placed) => {
                    if placed.value != row.value {
                        placed.value = row.value.clone();
                        change.revalued.insert(child.clone());
                    }
                    let rekeyed = placed.key != row.key;
                    let old_key = mem::replace(&mut placed.key, row.key.clone());
                    if placed.order != row.order {
                        let old = mem::replace(&mut placed.order, row.order.clone());
                        if let Some(siblings) = self.siblings(path) {
                            siblings.remove(&(old, child.clone()));
                            siblings.insert((row.order.clone(), child.clone()));
                        }
                        change.reordered.insert(child.clone());
                    }
                    if rekeyed {
                        self.unlist(old_key.as_ref(), &child);
                        self.list(row.key.as_ref(), &child);
                        self.reconcile(Some(&child), row.key.as_ref(), change)?;
                    }
                }
                None => self.publish(path, child, row, change)?,
            }
        }
        Ok(())
    }

    fn list(&mut self, key: Option<&TreeId>, path: &TreeId) {
        if let Some(key) = key {
            self.instances
                .entry(key.clone())
                .or_default()
                .insert(path.clone());
        }
    }

    fn unlist(&mut self, key: Option<&TreeId>, path: &TreeId) {
        if let Some(key) = key
            && let Some(paths) = self.instances.get_mut(key)
        {
            paths.remove(path);
            if paths.is_empty() {
                self.instances.remove(key);
            }
        }
    }

    /// Publish `row` at `path` under `parent`, and everything its key's
    /// edges hold under it.
    fn publish(
        &mut self,
        parent: Option<&TreeId>,
        path: TreeId,
        row: ProjectedNode<V>,
        change: &mut Change<V>,
    ) -> Result<(), TreeEditError> {
        if let Some(key) = &row.key {
            let mut cursor = parent;
            while let Some(above) = cursor {
                let placed = self
                    .published
                    .get(above)
                    .ok_or_else(|| invalid(above, TreeEditReason::Cycle))?;
                if placed.key.as_ref() == Some(key) {
                    return Err(invalid(&path, TreeEditReason::Cycle));
                }
                cursor = placed.parent.as_ref();
            }
        }
        if let Some(siblings) = self.siblings(parent) {
            siblings.insert((row.order.clone(), path.clone()));
        }
        self.list(row.key.as_ref(), &path);
        change.fresh.insert(path.clone());
        let key = row.key.clone();
        self.published.insert(
            path.clone(),
            Placed {
                key: row.key,
                parent: parent.cloned(),
                order: row.order,
                value: row.value,
                children: Siblings::new(),
            },
        );
        if key.is_some() {
            self.reconcile(Some(&path), key.as_ref(), change)?;
        }
        Ok(())
    }

    fn drop_subtree(&mut self, path: &TreeId, change: &mut Change<V>) {
        let Some(placed) = self.published.remove(path) else {
            return;
        };
        if let Some(siblings) = self.siblings(placed.parent.as_ref()) {
            siblings.remove(&(placed.order.clone(), path.clone()));
        }
        let mut pending = vec![(path.clone(), placed)];
        while let Some((path, placed)) = pending.pop() {
            self.unlist(placed.key.as_ref(), &path);
            for (_, child) in &placed.children {
                if let Some(child_placed) = self.published.remove(child) {
                    pending.push((child.clone(), child_placed));
                }
            }
            change.reordered.remove(&path);
            change.revalued.remove(&path);
            // A node published earlier in this batch never reached the
            // receiver.
            if !change.fresh.remove(&path) {
                change.gone.insert(path, placed);
            }
        }
    }

    /// The path each fresh path takes its node from: the entity was at
    /// exactly that one path before and is at exactly this one now, and
    /// the old path's parent is still published.
    fn hints(&self, change: &Change<V>) -> HashMap<TreeId, TreeId> {
        let mut arrived = HashMap::<&TreeId, Vec<&TreeId>>::new();
        for path in &change.fresh {
            if let Some(key) = self
                .published
                .get(path)
                .and_then(|placed| placed.key.as_ref())
            {
                arrived.entry(key).or_default().push(path);
            }
        }
        let mut left = HashMap::<&TreeId, Vec<&TreeId>>::new();
        for (path, placed) in &change.gone {
            if let Some(key) = &placed.key {
                left.entry(key).or_default().push(path);
            }
        }
        let mut hints = HashMap::new();
        for (key, arrived) in arrived {
            let now = self.instances.get(key).map_or(0, BTreeSet::len);
            let (Some(left), [new]) = (left.get(key), arrived.as_slice()) else {
                continue;
            };
            let [old] = left.as_slice() else {
                continue;
            };
            let before = now - arrived.len() + left.len();
            let parent_stays = change
                .gone
                .get(*old)
                .and_then(|placed| placed.parent.as_ref())
                .is_none_or(|parent| !change.gone.contains_key(parent));
            if now == 1 && before == 1 && new != old && parent_stays {
                hints.insert((*new).clone(), (*old).clone());
            }
        }
        hints
    }

    fn edits(&self, change: Change<V>) -> Vec<TreeEdit<V>> {
        let hints = self.hints(&change);
        let carried: BTreeSet<&TreeId> = hints.values().collect();
        // Removals first: a path removed and published again in one
        // batch is free before its insert. Only the roots of removed
        // subtrees need an operation, and none for a node a hint carries.
        let mut gone: Vec<&TreeId> = change
            .gone
            .iter()
            .filter(|(path, placed)| {
                !carried.contains(path)
                    && placed
                        .parent
                        .as_ref()
                        .is_none_or(|parent| !change.gone.contains_key(parent))
            })
            .map(|(path, _)| path)
            .collect();
        gone.sort();
        let mut writer = Writer {
            projection: self,
            change: &change,
            hints: &hints,
            edits: gone
                .into_iter()
                .map(|id| TreeEdit::Remove { id: id.clone() })
                .collect(),
        };
        // Places under a parent that stayed: the top of each fresh
        // subtree and each reordered node. Siblings right to left, so
        // each anchor is already in its final place.
        let mut parents = BTreeSet::new();
        for path in change.fresh.iter().chain(&change.reordered) {
            if let Some(placed) = self.published.get(path)
                && placed
                    .parent
                    .as_ref()
                    .is_none_or(|parent| !change.fresh.contains(parent))
            {
                parents.insert((
                    placed.parent.as_ref().map_or(0, |path| path.len()),
                    placed.parent.clone(),
                ));
            }
        }
        for (_, parent) in parents {
            let siblings = match &parent {
                None => &self.roots,
                Some(path) => match self.published.get(path) {
                    Some(placed) => &placed.children,
                    None => continue,
                },
            };
            let order: Vec<&TreeId> = siblings.iter().map(|(_, path)| path).collect();
            for (at, path) in order.iter().enumerate().rev() {
                let to = TreePosition {
                    parent: parent.clone(),
                    before: order.get(at + 1).map(|path| (*path).clone()),
                };
                if change.fresh.contains(*path) {
                    writer.insert(path, to);
                } else if change.reordered.contains(*path) {
                    writer.edits.push(TreeEdit::Move {
                        id: (*path).clone(),
                        to,
                    });
                }
            }
        }
        for path in &change.revalued {
            if let Some(placed) = self.published.get(path) {
                writer.edits.push(TreeEdit::Set {
                    id: path.clone(),
                    value: placed.value.clone(),
                });
            }
        }
        writer.edits
    }
}

struct Writer<'a, V> {
    projection: &'a TreeProjection<V>,
    change: &'a Change<V>,
    hints: &'a HashMap<TreeId, TreeId>,
    edits: Vec<TreeEdit<V>>,
}

impl<V: Clone + Eq> Writer<'_, V> {
    /// Insert the fresh node at `path`, then what it holds: carried from
    /// the path a hint names, or inserted child by child.
    fn insert(&mut self, path: &TreeId, at: TreePosition) {
        let Some(placed) = self.projection.published.get(path) else {
            return;
        };
        let from = self.hints.get(path).cloned();
        self.edits.push(TreeEdit::Insert {
            id: path.clone(),
            at,
            value: placed.value.clone(),
            from: from.clone(),
        });
        match from {
            Some(from) => self.carry(&from, path),
            None => {
                for (_, child) in &placed.children {
                    self.insert(
                        child,
                        TreePosition {
                            parent: Some(path.clone()),
                            before: None,
                        },
                    );
                }
            }
        }
    }

    /// The node at `path` holds what `from` held, renamed: bring that in
    /// line with what `path` holds now.
    fn carry(&mut self, from: &TreeId, path: &TreeId) {
        let (Some(old), Some(new)) = (
            self.change.gone.get(from),
            self.projection.published.get(path),
        ) else {
            return;
        };
        let renamed = |child: &TreeId| -> TreeId {
            format!("{path}{}", child.get(from.len()..).unwrap_or_default()).into()
        };
        let kept: HashMap<TreeId, &TreeId> = old
            .children
            .iter()
            .map(|(_, child)| (renamed(child), child))
            .collect();
        for child in kept.keys() {
            if !new.children.iter().any(|(_, now)| now == child) {
                self.edits.push(TreeEdit::Remove { id: child.clone() });
            }
        }
        let order: Vec<&TreeId> = new.children.iter().map(|(_, path)| path).collect();
        for (at, child) in order.iter().enumerate().rev() {
            let to = TreePosition {
                parent: Some(path.clone()),
                before: order.get(at + 1).map(|path| (*path).clone()),
            };
            let (Some(was), Some(now)) = (
                kept.get(*child)
                    .and_then(|was| self.change.gone.get(*was).map(|old| (*was, old))),
                self.projection.published.get(*child),
            ) else {
                self.insert(child, to);
                continue;
            };
            let (was, old) = was;
            if old.order != now.order {
                self.edits.push(TreeEdit::Move {
                    id: (*child).clone(),
                    to,
                });
            }
            if old.value != now.value {
                self.edits.push(TreeEdit::Set {
                    id: (*child).clone(),
                    value: now.value.clone(),
                });
            }
            self.carry(was, child);
        }
    }
}
