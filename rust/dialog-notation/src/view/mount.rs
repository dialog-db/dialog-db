//! The renderer-neutral mount layer: per-level changes of a view in,
//! edits addressed by key path out.
//!
//! A producer reports each change at the level it happened: a row of one
//! repeat of the template asserted, retracted, or with some of its holes
//! changed, addressed by the keys of the rows above it. The engine's
//! nested fold is to produce these (`design/views/plan.md`, step 1); until
//! then an adapter over the view's layers does. Nothing here knows which.
//!
//! The mount holds the rows a receiver holds and their holes, and the
//! generation of the last batch. It turns a batch into edits a renderer
//! applies: insert a row after a sibling, set holes, move a row, remove a
//! row. A row retracted under one parent and asserted under another in
//! one batch, the key at no other place, is a move: the renderer keeps
//! its node and what is under it. A move over two batches is a remove,
//! then an insert. Rows stand in the order of their keys.
//!
//! [`TextLog`] is an applier that keeps the rows as text, for tests.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};

use dialog_corpus::Value;
use thiserror::Error;

/// A row's holes, each by its field, absent where the row binds none.
pub type Holes = BTreeMap<String, Option<Value>>;

/// A row's key among the rows of its parent: its key fields and their
/// values. Keys compare, order and hash by their encoding.
#[derive(Clone, Debug)]
pub struct RowKey {
    bytes: Vec<u8>,
    values: Vec<(String, Option<Value>)>,
}

impl RowKey {
    /// The key of these fields and values, in the order given.
    pub fn new<'a>(values: impl IntoIterator<Item = (&'a str, Option<Value>)>) -> Self {
        let mut bytes = Vec::new();
        let mut held = Vec::new();
        for (field, value) in values {
            match &value {
                None => bytes.push(0),
                Some(value) => {
                    // Each byte of the value escaped and the value
                    // terminated, so keys order as their values do.
                    bytes.push(1);
                    for byte in value.identity_key() {
                        bytes.push(byte);
                        if byte == 0 {
                            bytes.push(0xFF);
                        }
                    }
                    bytes.extend_from_slice(&[0, 0]);
                }
            }
            held.push((field.to_string(), value));
        }
        Self {
            bytes,
            values: held,
        }
    }

    /// Each key field and its value, in order.
    pub fn values(&self) -> &[(String, Option<Value>)] {
        &self.values
    }

    /// The key's encoding.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl PartialEq for RowKey {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for RowKey {}

impl PartialOrd for RowKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RowKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.bytes.cmp(&other.bytes)
    }
}

impl Hash for RowKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.bytes.hash(state);
    }
}

/// One step of a key path: which repeat of the parent's template the row
/// stands in, and its key there. A template can repeat two places under
/// one parent, `[:li [:b ?n] [:i ?n]]`, so the key alone does not say
/// which.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Step {
    /// The repeat, by its index among the parent's repeats.
    pub repeat: usize,
    /// The row's key in it.
    pub key: RowKey,
}

/// A row's key path: a step for each row from the root down to it.
pub type Path = Vec<Step>;

/// A row, with the rows below it.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelRow {
    /// The repeat of its parent it stands in.
    pub repeat: usize,
    /// Its key there.
    pub key: RowKey,
    /// Its holes.
    pub holes: Holes,
    /// The rows below it.
    pub children: Vec<LevelRow>,
}

/// One change of a batch, addressed by the path of the row above it.
#[derive(Clone, Debug, PartialEq)]
pub enum LevelChange {
    /// A row started to hold, with the rows below it.
    Asserted {
        /// The path of its parent; empty for a root.
        parents: Path,
        /// The row.
        row: LevelRow,
    },
    /// A row stopped holding, and every row below it.
    Retracted {
        /// The path of its parent.
        parents: Path,
        /// The repeat it stood in.
        repeat: usize,
        /// Its key.
        key: RowKey,
    },
    /// A row holds before and after, and these holes changed.
    Changed {
        /// The path of its parent.
        parents: Path,
        /// The repeat it stands in.
        repeat: usize,
        /// Its key.
        key: RowKey,
        /// Each changed hole, with its value now.
        holes: Holes,
    },
}

/// The changes of one broadcast: what takes a receiver holding
/// generation `from` to generation `to`. `chain` is the producer's
/// lineage value, carried through untouched.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelBatch {
    /// The generation the changes apply to.
    pub from: u64,
    /// The generation they make.
    pub to: u64,
    /// The producer's lineage value.
    pub chain: Option<Vec<u8>>,
    /// The changes.
    pub changes: Vec<LevelChange>,
}

/// Every row a producer holds, at a generation: what replaces whatever a
/// receiver holds, whenever it arrives.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelSnapshot {
    /// The generation.
    pub generation: u64,
    /// The producer's lineage value.
    pub chain: Option<Vec<u8>>,
    /// The roots, each with the rows below it.
    pub rows: Vec<LevelRow>,
}

/// An edit a renderer applies, addressed by key path.
#[derive(Clone, Debug, PartialEq)]
pub enum Edit {
    /// Drop every row: the edits after it are a snapshot.
    Clear,
    /// Insert a row under its parent, after the sibling of its repeat
    /// with that key, or first.
    Insert {
        /// The new row's path.
        path: Path,
        /// The sibling it follows.
        after: Option<RowKey>,
        /// Its holes.
        holes: Holes,
    },
    /// Set holes of a row, keeping everything under it.
    Set {
        /// The row.
        path: Path,
        /// Each changed hole and its value now.
        holes: Holes,
    },
    /// Move a row, with everything under it, to another parent. The rows
    /// under it take the new path as their prefix.
    Move {
        /// Its path now.
        from: Path,
        /// Its path after.
        to: Path,
        /// The sibling it follows there.
        after: Option<RowKey>,
    },
    /// Remove a row and everything under it.
    Remove {
        /// The row.
        path: Path,
    },
}

/// A batch or an edit that does not apply to what is held.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum MountError {
    /// The batch applies to another generation than the one held.
    #[error("a batch from generation {from} does not apply to generation {held:?}")]
    Generation {
        /// The generation held, if any.
        held: Option<u64>,
        /// The generation the batch applies to.
        from: u64,
    },
    /// No row is held at the path.
    #[error("no row is held at {0:?}")]
    Missing(Path),
    /// A row is already held at the path.
    #[error("a row is already held at {0:?}")]
    Duplicate(Path),
}

/// The rows a receiver holds, and the generation it holds them at.
#[derive(Debug, Default)]
pub struct Mount {
    generation: Option<u64>,
    chain: Option<Vec<u8>>,
    rows: BTreeMap<Path, Holes>,
}

fn child(parent: &[Step], repeat: usize, key: &RowKey) -> Path {
    let mut path = parent.to_vec();
    path.push(Step {
        repeat,
        key: key.clone(),
    });
    path
}

/// The paths at or under `path`, in order.
fn subtree<'a>(
    rows: &'a BTreeMap<Path, Holes>,
    path: &'a [Step],
) -> impl Iterator<Item = (&'a Path, &'a Holes)> + 'a {
    rows.range(path.to_vec()..)
        .take_while(move |(held, _)| held.starts_with(path))
}

/// The sibling of the same repeat before `path`, in key order.
fn before(rows: &BTreeMap<Path, Holes>, path: &[Step]) -> Option<RowKey> {
    let (last, parent) = path.split_last()?;
    rows.range(..path.to_vec())
        .rev()
        .filter(|(held, _)| held.len() == path.len() && held.starts_with(parent))
        .find(|(held, _)| held.last().is_some_and(|step| step.repeat == last.repeat))
        .and_then(|(held, _)| held.last().map(|step| step.key.clone()))
}

fn rehome(path: &[Step], from: &[Step], to: &[Step]) -> Path {
    let mut moved = to.to_vec();
    moved.extend_from_slice(path.get(from.len()..).unwrap_or_default());
    moved
}

fn hold(rows: &mut BTreeMap<Path, Holes>, parent: &[Step], row: &LevelRow) {
    let path = child(parent, row.repeat, &row.key);
    rows.insert(path.clone(), row.holes.clone());
    for below in &row.children {
        hold(rows, &path, below);
    }
}

/// The holes of `now` that differ from `was`; one `was` holds and `now`
/// does not is set absent.
fn changed(was: &Holes, now: &Holes) -> Holes {
    let mut changed: Holes = now
        .iter()
        .filter(|(field, value)| was.get(*field) != Some(*value))
        .map(|(field, value)| (field.clone(), value.clone()))
        .collect();
    for field in was.keys() {
        if !now.contains_key(field) {
            changed.insert(field.clone(), None);
        }
    }
    changed
}

impl Mount {
    /// The generation held, if any.
    pub fn generation(&self) -> Option<u64> {
        self.generation
    }

    /// The producer's lineage value of the last batch or snapshot.
    pub fn chain(&self) -> Option<&[u8]> {
        self.chain.as_deref()
    }

    /// Replace everything held by `snapshot`: one clear, then each row
    /// inserted, parents first and siblings in key order.
    pub fn snapshot(&mut self, snapshot: LevelSnapshot) -> Vec<Edit> {
        let mut rows = BTreeMap::new();
        for row in &snapshot.rows {
            hold(&mut rows, &[], row);
        }
        let mut edits = vec![Edit::Clear];
        for (path, holes) in &rows {
            edits.push(Edit::Insert {
                path: path.clone(),
                after: before(&rows, path),
                holes: holes.clone(),
            });
        }
        self.rows = rows;
        self.generation = Some(snapshot.generation);
        self.chain = snapshot.chain;
        edits
    }

    /// Apply a batch and say what it changed, as edits. A batch for
    /// another generation, or one that names a row not held or holds one
    /// twice, is refused and changes nothing.
    pub fn apply(&mut self, batch: LevelBatch) -> Result<Vec<Edit>, MountError> {
        if self.generation != Some(batch.from) {
            return Err(MountError::Generation {
                held: self.generation,
                from: batch.from,
            });
        }
        let mut rows = self.rows.clone();
        let mut retracted: Vec<Path> = Vec::new();
        let mut asserted: Vec<(Path, LevelRow)> = Vec::new();
        let mut sets: Vec<(Path, Holes)> = Vec::new();
        for change in batch.changes {
            match change {
                LevelChange::Retracted {
                    parents,
                    repeat,
                    key,
                } => {
                    let path = child(&parents, repeat, &key);
                    if !rows.contains_key(&path) {
                        return Err(MountError::Missing(path));
                    }
                    retracted.push(path);
                }
                LevelChange::Asserted { parents, row } => {
                    asserted.push((child(&parents, row.repeat, &row.key), row));
                }
                LevelChange::Changed {
                    parents,
                    repeat,
                    key,
                    holes,
                } => sets.push((child(&parents, repeat, &key), holes)),
            }
        }
        // What was under each retracted row, for a move to compare with.
        let mut gone: BTreeMap<Path, Holes> = BTreeMap::new();
        for path in &retracted {
            let under: Vec<Path> = subtree(&rows, path).map(|(held, _)| held.clone()).collect();
            for held in under {
                if let Some(holes) = rows.remove(&held) {
                    gone.insert(held, holes);
                }
            }
        }
        asserted.sort_by(|(one, _), (other, _)| one.cmp(other));
        for (path, row) in &asserted {
            let (_, parent) = path
                .split_last()
                .ok_or_else(|| MountError::Missing(Vec::new()))?;
            if !parent.is_empty() && !rows.contains_key(parent) {
                return Err(MountError::Missing(parent.to_vec()));
            }
            if rows.contains_key(path) {
                return Err(MountError::Duplicate(path.clone()));
            }
            hold(&mut rows, parent, row);
        }
        for (path, holes) in &sets {
            let held = rows
                .get_mut(path)
                .ok_or_else(|| MountError::Missing(path.clone()))?;
            held.extend(holes.clone());
        }

        // A move: one retract and one assert of a step at one depth, and
        // the step at no other place once the batch holds.
        let mut moves: BTreeMap<Path, Path> = BTreeMap::new();
        for (to, _) in &asserted {
            let Some(last) = to.last() else { continue };
            let left: Vec<&Path> = retracted
                .iter()
                .filter(|from| from.len() == to.len() && from.last() == Some(last))
                .collect();
            let arrived = asserted
                .iter()
                .filter(|(other, _)| other.len() == to.len() && other.last() == Some(last))
                .count();
            let standing = rows
                .keys()
                .filter(|held| held.len() == to.len() && held.last() == Some(last))
                .count();
            if let [from] = left.as_slice()
                && arrived == 1
                && standing == 1
                && *from != to
            {
                moves.insert(to.clone(), (*from).clone());
            }
        }
        let carried: Vec<&Path> = moves.values().collect();

        let mut edits = Vec::new();
        for path in &retracted {
            if !carried.contains(&path) {
                edits.push(Edit::Remove { path: path.clone() });
            }
        }
        let mut inserted: Vec<&Path> = Vec::new();
        for (path, _) in &asserted {
            // A row under one this batch inserted is inserted with it,
            // but for one a move carries there.
            if !moves.contains_key(path) && inserted.iter().any(|above| path.starts_with(above)) {
                continue;
            }
            match moves.get(path) {
                Some(from) => {
                    edits.push(Edit::Move {
                        from: from.clone(),
                        to: path.clone(),
                        after: before(&rows, path),
                    });
                    self.carry(&rows, &gone, from, path, &mut edits);
                }
                None => {
                    inserted.push(path);
                    for (held, holes) in subtree(&rows, path)
                        .filter(|(held, _)| !moves.keys().any(|to| held.starts_with(to)))
                    {
                        edits.push(Edit::Insert {
                            path: held.clone(),
                            after: before(&rows, held),
                            holes: holes.clone(),
                        });
                    }
                }
            }
        }
        for (path, holes) in sets {
            edits.push(Edit::Set { path, holes });
        }
        self.rows = rows;
        self.generation = Some(batch.to);
        self.chain = batch.chain;
        Ok(edits)
    }

    /// Edit what a move carried from `from` into what `to` holds now.
    fn carry(
        &self,
        rows: &BTreeMap<Path, Holes>,
        gone: &BTreeMap<Path, Holes>,
        from: &[Step],
        to: &[Step],
        edits: &mut Vec<Edit>,
    ) {
        let carried: BTreeMap<Path, &Holes> = subtree(gone, from)
            .map(|(held, holes)| (rehome(held, from, to), holes))
            .collect();
        let now: Vec<(&Path, &Holes)> = subtree(rows, to).collect();
        for (path, holes) in &now {
            if let Some(was) = carried.get(*path) {
                let differ = changed(was, holes);
                if !differ.is_empty() {
                    edits.push(Edit::Set {
                        path: (*path).clone(),
                        holes: differ,
                    });
                }
            }
        }
        for path in carried.keys() {
            let under_removed = carried
                .keys()
                .any(|other| other != path && path.starts_with(other) && !rows.contains_key(other));
            if !rows.contains_key(path) && !under_removed {
                edits.push(Edit::Remove { path: path.clone() });
            }
        }
        for (path, holes) in now {
            if !carried.contains_key(path) {
                edits.push(Edit::Insert {
                    path: path.clone(),
                    after: before(rows, path),
                    holes: holes.clone(),
                });
            }
        }
    }
}

/// An applier that keeps the rows as text: a line for each row, indented
/// by its depth, its key's values and its holes. For tests.
#[derive(Debug, Default)]
pub struct TextLog {
    rows: BTreeMap<Path, Holes>,
    lines: Vec<String>,
}

fn value_text(value: &Option<Value>) -> String {
    match value {
        None => "_".into(),
        Some(Value::String(text)) => text.clone(),
        Some(Value::Entity(entity)) => entity.to_string(),
        Some(other) => format!("{other:?}"),
    }
}

fn path_text(path: &[Step]) -> String {
    path.iter()
        .map(|step| {
            step.key
                .values()
                .iter()
                .map(|(_, value)| value_text(value))
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect::<Vec<_>>()
        .join("/")
}

impl TextLog {
    /// Apply edits in order. An edit that names a row not held, or holds
    /// one twice, is refused, and the edits before it stay applied.
    pub fn apply(&mut self, edits: &[Edit]) -> Result<(), MountError> {
        for edit in edits {
            match edit {
                Edit::Clear => {
                    self.rows.clear();
                    self.lines.push("clear".into());
                }
                Edit::Insert { path, after, holes } => {
                    let (_, parent) = path
                        .split_last()
                        .ok_or_else(|| MountError::Missing(Vec::new()))?;
                    if !parent.is_empty() && !self.rows.contains_key(parent) {
                        return Err(MountError::Missing(parent.to_vec()));
                    }
                    if let (Some(after), Some(last)) = (after, path.last()) {
                        let sibling = child(parent, last.repeat, after);
                        if !self.rows.contains_key(&sibling) {
                            return Err(MountError::Missing(sibling));
                        }
                    }
                    if self.rows.insert(path.clone(), holes.clone()).is_some() {
                        return Err(MountError::Duplicate(path.clone()));
                    }
                    self.lines.push(format!("insert {}", path_text(path)));
                }
                Edit::Set { path, holes } => {
                    self.rows
                        .get_mut(path)
                        .ok_or_else(|| MountError::Missing(path.clone()))?
                        .extend(holes.clone());
                    self.lines.push(format!("set {}", path_text(path)));
                }
                Edit::Move { from, to, .. } => {
                    let moved: Vec<(Path, Holes)> = subtree(&self.rows, from)
                        .map(|(held, holes)| (held.clone(), holes.clone()))
                        .collect();
                    if moved.is_empty() {
                        return Err(MountError::Missing(from.clone()));
                    }
                    for (held, _) in &moved {
                        self.rows.remove(held);
                    }
                    for (held, holes) in moved {
                        self.rows.insert(rehome(&held, from, to), holes);
                    }
                    self.lines
                        .push(format!("move {} to {}", path_text(from), path_text(to)));
                }
                Edit::Remove { path } => {
                    let under: Vec<Path> = subtree(&self.rows, path)
                        .map(|(held, _)| held.clone())
                        .collect();
                    if under.is_empty() {
                        return Err(MountError::Missing(path.clone()));
                    }
                    for held in under {
                        self.rows.remove(&held);
                    }
                    self.lines.push(format!("remove {}", path_text(path)));
                }
            }
        }
        Ok(())
    }

    /// Each edit applied, as a line.
    pub fn lines(&self) -> &[String] {
        &self.lines
    }

    /// The rows held, a line each: indented by depth, the key's values,
    /// then the holes.
    pub fn render(&self) -> String {
        let mut out = String::new();
        for (path, holes) in &self.rows {
            let Some(last) = path.last() else { continue };
            let key = last
                .key
                .values()
                .iter()
                .map(|(_, value)| value_text(value))
                .collect::<Vec<_>>()
                .join(",");
            let holes = holes
                .iter()
                .map(|(field, value)| format!("{field}: {}", value_text(value)))
                .collect::<Vec<_>>()
                .join(", ");
            let _ = writeln!(
                out,
                "{}{key} {{{holes}}}",
                "  ".repeat(path.len().saturating_sub(1))
            );
        }
        out
    }
}
