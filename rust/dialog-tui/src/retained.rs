//! The retained row tree behind a terminal frame.
//!
//! The mount layer owns query generations and turns them into renderer-neutral
//! edits. This module owns the renderer half: it applies one edit batch
//! atomically, keeps stable row identities across moves, and exposes the held
//! rows to the notation-to-terminal lowering.

use std::collections::BTreeMap;

use dialog_notation::view::mount::{Edit, Holes, Path, RowKey, Step};
use thiserror::Error;

/// Stable identity assigned when a row is first inserted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u64);

impl NodeId {
    /// The numeric identity, useful to key renderer-local state.
    pub fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq)]
struct HeldRow {
    id: NodeId,
    holes: Holes,
}

/// A borrowed row presented to a terminal view lowering.
#[derive(Clone, Copy, Debug)]
pub struct Row<'a> {
    /// Its stable renderer-local identity.
    pub id: NodeId,
    /// Its key path from the root.
    pub path: &'a Path,
    /// Values interpolated into the row's static template.
    pub holes: &'a Holes,
}

/// Why a renderer edit could not be applied to the held tree.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum ApplyError {
    /// Every row edit must name a row.
    #[error("an edit named the empty path")]
    EmptyPath,
    /// An edit named a row or parent the renderer does not hold.
    #[error("no terminal row is held at {0:?}")]
    Missing(Path),
    /// An insertion or move would put two rows at one path.
    #[error("a terminal row is already held at {0:?}")]
    Duplicate(Path),
    /// A move tried to put a row under its own subtree.
    #[error("a terminal row cannot move under itself: {from:?} to {to:?}")]
    MoveIntoSelf {
        /// The row before the move.
        from: Path,
        /// The requested destination.
        to: Path,
    },
    /// The renderer-local identity counter was exhausted.
    #[error("terminal row identity space is exhausted")]
    IdentityExhausted,
}

/// Rows retained by a terminal applier.
#[derive(Clone, Debug, Default)]
pub struct Retained {
    rows: BTreeMap<Path, HeldRow>,
    next_id: u64,
}

impl Retained {
    /// Apply one mount result atomically.
    ///
    /// If any edit is invalid, none of the edits become visible. This matches
    /// the mount layer's frame boundary: sibling chains from one poll are
    /// rendered together or not at all.
    pub fn apply(&mut self, edits: &[Edit]) -> Result<(), ApplyError> {
        if edits.is_empty() {
            return Ok(());
        }
        let mut next = self.clone();
        for edit in edits {
            next.apply_one(edit)?;
        }
        *self = next;
        Ok(())
    }

    /// The row at `path`, if held.
    pub fn row(&self, path: &[Step]) -> Option<Row<'_>> {
        let (path, held) = self.rows.get_key_value(path)?;
        Some(Row {
            id: held.id,
            path,
            holes: &held.holes,
        })
    }

    /// All held rows in key-path order (parents before descendants).
    pub fn rows(&self) -> impl Iterator<Item = Row<'_>> {
        self.rows.iter().map(|(path, held)| Row {
            id: held.id,
            path,
            holes: &held.holes,
        })
    }

    /// Whether no rows are held.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Number of held rows, including descendants.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// The direct children of a parent path, in chain and key order.
    /// An empty path selects the roots.
    pub fn children<'a>(&'a self, parent: &'a [Step]) -> impl Iterator<Item = Row<'a>> {
        self.rows
            .range::<[Step], _>((
                std::ops::Bound::Excluded(parent),
                std::ops::Bound::Unbounded,
            ))
            .take_while(|(path, _)| path.starts_with(parent))
            .filter(|(path, _)| path.len() == parent.len() + 1)
            .map(|(path, held)| Row {
                id: held.id,
                path,
                holes: &held.holes,
            })
    }

    fn apply_one(&mut self, edit: &Edit) -> Result<(), ApplyError> {
        match edit {
            Edit::Insert { path, after, holes } => self.insert(path, after.as_ref(), holes),
            Edit::Set { path, holes } => {
                if path.is_empty() {
                    return Err(ApplyError::EmptyPath);
                }
                self.rows
                    .get_mut(path)
                    .ok_or_else(|| ApplyError::Missing(path.clone()))?
                    .holes
                    .extend(holes.clone());
                Ok(())
            }
            Edit::Move { from, to, after } => self.move_row(from, to, after.as_ref()),
            Edit::Remove { path } => self.remove(path),
        }
    }

    fn insert(
        &mut self,
        path: &Path,
        after: Option<&RowKey>,
        holes: &Holes,
    ) -> Result<(), ApplyError> {
        self.validate_destination(path, after)?;
        if self.rows.contains_key(path) {
            return Err(ApplyError::Duplicate(path.clone()));
        }
        let id = NodeId(self.next_id);
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or(ApplyError::IdentityExhausted)?;
        self.rows.insert(
            path.clone(),
            HeldRow {
                id,
                holes: holes.clone(),
            },
        );
        Ok(())
    }

    fn move_row(
        &mut self,
        from: &Path,
        to: &Path,
        after: Option<&RowKey>,
    ) -> Result<(), ApplyError> {
        if from.is_empty() || to.is_empty() {
            return Err(ApplyError::EmptyPath);
        }
        if from == to {
            if !self.rows.contains_key(from) {
                return Err(ApplyError::Missing(from.clone()));
            }
            return self.validate_destination(to, after);
        }
        if to.starts_with(from) {
            return Err(ApplyError::MoveIntoSelf {
                from: from.clone(),
                to: to.clone(),
            });
        }
        let moved: Vec<(Path, HeldRow)> = self
            .rows
            .range(from.clone()..)
            .take_while(|(path, _)| path.starts_with(from))
            .map(|(path, row)| (path.clone(), row.clone()))
            .collect();
        if moved.is_empty() {
            return Err(ApplyError::Missing(from.clone()));
        }
        for (path, _) in &moved {
            self.rows.remove(path);
        }
        self.validate_destination(to, after)?;

        let rehomed: Vec<(Path, HeldRow)> = moved
            .into_iter()
            .map(|(path, row)| {
                let mut next = to.clone();
                next.extend_from_slice(&path[from.len()..]);
                (next, row)
            })
            .collect();
        if let Some((path, _)) = rehomed
            .iter()
            .find(|(path, _)| self.rows.contains_key(path))
        {
            return Err(ApplyError::Duplicate(path.clone()));
        }
        self.rows.extend(rehomed);
        Ok(())
    }

    fn remove(&mut self, path: &Path) -> Result<(), ApplyError> {
        if path.is_empty() {
            return Err(ApplyError::EmptyPath);
        }
        let under: Vec<Path> = self
            .rows
            .range(path.clone()..)
            .take_while(|(held, _)| held.starts_with(path))
            .map(|(held, _)| held.clone())
            .collect();
        if under.is_empty() {
            return Err(ApplyError::Missing(path.clone()));
        }
        for held in under {
            self.rows.remove(&held);
        }
        Ok(())
    }

    fn validate_destination(&self, path: &Path, after: Option<&RowKey>) -> Result<(), ApplyError> {
        let (last, parent) = path.split_last().ok_or(ApplyError::EmptyPath)?;
        if !parent.is_empty() && !self.rows.contains_key(parent) {
            return Err(ApplyError::Missing(parent.to_vec()));
        }
        if let Some(after) = after {
            let mut sibling = parent.to_vec();
            sibling.push(Step {
                chain: last.chain,
                key: after.clone(),
            });
            if !self.rows.contains_key(&sibling) {
                return Err(ApplyError::Missing(sibling));
            }
        }
        Ok(())
    }
}
