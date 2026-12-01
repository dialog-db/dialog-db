//! The renderer-neutral mount layer: per-level changes of a view in,
//! edits addressed by key path out.
//!
//! A view is a set of chains. A chain is one standing nested fold, one
//! subscription named by its query: one level per repeat down one line
//! of the template, each change addressed by the keys of the rows above
//! it. A template that repeats two places under one parent,
//! `[:li [:b ?n] [:i ?n]]`, is two chains that share their leading
//! levels: a [`Chain`] names the chain it hangs from and how many of its
//! leading levels are that chain's (`design/views/plan.md`).
//!
//! The engine's nested fold is to produce the changes (`plan.md`, step
//! 1); until then an adapter over the view's layers does. Nothing here
//! knows which.
//!
//! The mount holds the rows a receiver holds and their holes, and each
//! chain's generation and lineage value. Its unit of application is a
//! frame: every broadcast of one poll, across chains, applied together.
//! It turns a frame into edits a renderer applies: insert a row after a
//! sibling, set holes, move a row, remove a row. A row retracted at one
//! place and asserted at another in one frame, the key at no other place
//! at that depth, is a move, from one chain to another too: the renderer
//! keeps its node and what is under it. A move over two frames is a
//! remove, then an insert. Rows stand in the order of their keys.
//!
//! [`TextLog`] is an applier that keeps the rows as text, for tests.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};

use dialog_corpus::Value;
use thiserror::Error;

/// A row's holes, each by its field, absent where the row binds none.
pub type Holes = BTreeMap<String, Option<Value>>;

/// A chain's name: the name of its subscription, the hash of its query.
pub type ChainId = String;

/// A row's key among the rows of its parent: its key fields and their
/// values. Keys compare, order and hash by their encoding, which orders
/// as the values do.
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

/// Where a chain hangs. Its rows' first `shared` keys are the key path
/// of a row of `parent`, the chain whose rows it stands under, and its
/// own rows start below them. A chain with no parent is a root of the
/// view, with nothing shared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chain {
    /// The chain's name.
    pub id: ChainId,
    /// The chain it hangs from.
    pub parent: Option<ChainId>,
    /// How many of its leading levels are `parent`'s.
    pub shared: usize,
}

/// One step of a key path: the chain whose level the row is of, by its
/// index among the mount's chains, and the row's key there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Step {
    /// The chain, by its index among the mount's chains.
    pub chain: usize,
    /// The row's key.
    pub key: RowKey,
}

/// A row's key path: a step for each row from the root down to it.
pub type Path = Vec<Step>;

/// A row of a chain, with the rows below it.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelRow {
    /// Its key among the rows of its parent.
    pub key: RowKey,
    /// Its holes.
    pub holes: Holes,
    /// The rows of the level below it.
    pub children: Vec<LevelRow>,
}

/// One change of a chain, addressed by the keys of the rows above it,
/// outermost first: the depth of a row is how many there are.
#[derive(Clone, Debug, PartialEq)]
pub enum LevelChange {
    /// A row started to hold, with the rows below it.
    Asserted {
        /// The keys of the rows above it.
        parents: Vec<RowKey>,
        /// The row.
        row: LevelRow,
    },
    /// A row stopped holding, and every row below it.
    Retracted {
        /// The keys of the rows above it.
        parents: Vec<RowKey>,
        /// Its key.
        key: RowKey,
    },
    /// A row holds before and after, and these holes changed.
    Changed {
        /// The keys of the rows above it.
        parents: Vec<RowKey>,
        /// Its key.
        key: RowKey,
        /// Each changed hole, with its value now.
        holes: Holes,
    },
}

/// The changes one chain broadcasts: what takes a receiver holding
/// generation `from` of it to generation `to`. `lineage` is the
/// producer's value, carried through untouched.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelBatch {
    /// The chain.
    pub chain: ChainId,
    /// The generation the changes apply to.
    pub from: u64,
    /// The generation they make.
    pub to: u64,
    /// The producer's lineage value.
    pub lineage: Option<Vec<u8>>,
    /// The changes.
    pub changes: Vec<LevelChange>,
}

/// Every row a chain holds, at a generation: it replaces what a receiver
/// holds of that chain, whenever it arrives.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelSnapshot {
    /// The chain.
    pub chain: ChainId,
    /// The generation.
    pub generation: u64,
    /// The producer's lineage value.
    pub lineage: Option<Vec<u8>>,
    /// The roots of the chain, each with the rows below it.
    pub rows: Vec<LevelRow>,
}

/// One broadcast of one chain.
#[derive(Clone, Debug, PartialEq)]
pub enum Broadcast {
    /// Changes from the generation held.
    Batch(LevelBatch),
    /// Everything the chain holds.
    Snapshot(LevelSnapshot),
    /// A chain of a view a row names starts, hanging under that row:
    /// declared before any broadcast of it in the frame.
    Open(Opened),
    /// A chain opened stops, with every row it holds.
    Close(ChainId),
    /// A row names a view that could not be opened for it.
    Unresolved {
        /// The chain the row is of.
        chain: ChainId,
        /// The row's keys, from the root down to its own.
        keys: Vec<RowKey>,
        /// Why.
        error: ViewError,
    },
}

/// A chain of a view a row names, opened under that row: the chain as
/// the mount holds it, and which chain of which view it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opened {
    /// The chain: its first `shared` levels are those of the row it
    /// hangs under and of the view's own chains above it.
    pub chain: Chain,
    /// The view the row names.
    pub view: String,
    /// The chain of that view it is.
    pub inner: ChainId,
    /// How many levels stand above the view's root: a row at depth `d`
    /// of the chain is of the view's level `d - offset`.
    pub offset: usize,
}

/// Why a view a row names could not be opened for it.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ViewError {
    /// No view is known by that name.
    #[error("no view is named {0}")]
    Unknown(String),
    /// The view is known, and could not be opened.
    #[error("the view {0} could not be opened: {1}")]
    Unopened(String, String),
}

/// Every broadcast of one poll, across chains: the unit the mount
/// applies.
pub type Frame = Vec<Broadcast>;

/// An edit a renderer applies, addressed by key path.
#[derive(Clone, Debug, PartialEq)]
pub enum Edit {
    /// Insert a row under its parent, after the sibling of its chain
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
    /// Move a row, with everything under it, to another place. The rows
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
    /// A row names a view that could not be opened for it: it stands
    /// with nothing drawn under it by that view.
    Unresolved {
        /// The row.
        path: Path,
        /// Why.
        error: ViewError,
    },
}

/// A frame, a chain or an edit that does not apply to what is held.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum MountError {
    /// The mount knows no chain of that name.
    #[error("no chain is named {0}")]
    UnknownChain(ChainId),
    /// A chain hangs from a chain declared after it, or from none.
    #[error("the chain {0} hangs from a chain not declared before it")]
    Hanging(ChainId),
    /// A batch applies to another generation than the one held of its
    /// chain.
    #[error("a batch of {chain} from generation {from} does not apply to generation {held:?}")]
    Generation {
        /// The chain.
        chain: ChainId,
        /// The generation held of it, if any.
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

/// The rows a receiver holds, and the generation it holds each chain at.
#[derive(Debug)]
pub struct Mount {
    chains: Vec<Chain>,
    parents: Vec<Option<usize>>,
    held: Vec<Option<(u64, Option<Vec<u8>>)>>,
    rows: BTreeMap<Path, Holes>,
    /// For each chain opened under a row, which chain of which view it
    /// is, and whether it is open now; `None` for a chain the mount was
    /// made with.
    opened: Vec<Option<(Opened, bool)>>,
}

/// The paths at or under `path`, in order.
fn subtree<'a>(
    rows: &'a BTreeMap<Path, Holes>,
    path: &'a [Step],
) -> impl Iterator<Item = (&'a Path, &'a Holes)> + 'a {
    rows.range(path.to_vec()..)
        .take_while(move |(held, _)| held.starts_with(path))
}

/// The sibling of the same chain before `path`, in key order.
fn before(rows: &BTreeMap<Path, Holes>, path: &[Step]) -> Option<RowKey> {
    let (last, parent) = path.split_last()?;
    rows.range(..path.to_vec())
        .rev()
        .filter(|(held, _)| held.len() == path.len() && held.starts_with(parent))
        .find(|(held, _)| held.last().is_some_and(|step| step.chain == last.chain))
        .and_then(|(held, _)| held.last().map(|step| step.key.clone()))
}

fn rehome(path: &[Step], from: &[Step], to: &[Step]) -> Path {
    let mut moved = to.to_vec();
    moved.extend_from_slice(path.get(from.len()..).unwrap_or_default());
    moved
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

/// What a frame does, in the mount's own paths.
#[derive(Default)]
struct Plain {
    retracted: Vec<Path>,
    asserted: BTreeMap<Path, Holes>,
    sets: Vec<(Path, Holes)>,
    unresolved: Vec<(Path, ViewError)>,
}

impl Mount {
    /// A mount of these chains, each declared after the chain it hangs
    /// from.
    pub fn new(chains: Vec<Chain>) -> Result<Self, MountError> {
        let mut parents = Vec::new();
        for (index, chain) in chains.iter().enumerate() {
            parents.push(match &chain.parent {
                None => None,
                Some(parent) => Some(
                    chains
                        .iter()
                        .take(index)
                        .position(|earlier| &earlier.id == parent)
                        .ok_or_else(|| MountError::Hanging(chain.id.clone()))?,
                ),
            });
        }
        Ok(Self {
            held: vec![None; chains.len()],
            opened: vec![None; chains.len()],
            chains,
            parents,
            rows: BTreeMap::new(),
        })
    }

    /// The chains, in the order their indices in a [`Step`] name them.
    pub fn chains(&self) -> &[Chain] {
        &self.chains
    }

    fn chain(&self, id: &str) -> Result<usize, MountError> {
        self.chains
            .iter()
            .zip(&self.opened)
            .position(|(chain, opened)| {
                chain.id == id && opened.as_ref().is_none_or(|(_, open)| *open)
            })
            .ok_or_else(|| MountError::UnknownChain(id.to_string()))
    }

    /// Which chain of which view a chain opened under a row is, by its
    /// index among the mount's chains; `None` for a chain the mount was
    /// made with.
    pub fn opened(&self, chain: usize) -> Option<&Opened> {
        self.opened.get(chain)?.as_ref().map(|(opened, _)| opened)
    }

    /// Take a chain opened under a row: a new one, or one closed before
    /// under the same name, opened again.
    fn open(&mut self, opened: Opened) -> Result<usize, MountError> {
        let parent = match &opened.chain.parent {
            Some(parent) => Some(self.chain(parent)?),
            None => return Err(MountError::Hanging(opened.chain.id.clone())),
        };
        let again = self
            .chains
            .iter()
            .zip(&self.opened)
            .position(|(chain, held)| {
                chain.id == opened.chain.id && matches!(held, Some((_, false)))
            });
        if again.is_none() && self.chains.iter().any(|chain| chain.id == opened.chain.id) {
            return Err(MountError::Duplicate(Vec::new()));
        }
        let at = match again {
            Some(at) => at,
            None => {
                self.chains.push(opened.chain.clone());
                self.parents.push(parent);
                self.held.push(None);
                self.opened.push(None);
                self.chains.len() - 1
            }
        };
        self.chains[at] = opened.chain.clone();
        self.parents[at] = parent;
        self.held[at] = None;
        self.opened[at] = Some((opened, true));
        Ok(at)
    }

    /// The generation held of `chain`, if any.
    pub fn generation(&self, chain: &str) -> Option<u64> {
        let index = self.chain(chain).ok()?;
        self.held
            .get(index)?
            .as_ref()
            .map(|(generation, _)| *generation)
    }

    /// The lineage value of the last broadcast of `chain`.
    pub fn lineage(&self, chain: &str) -> Option<&[u8]> {
        let index = self.chain(chain).ok()?;
        self.held.get(index)?.as_ref()?.1.as_deref()
    }

    /// The chain whose level a row at `depth` of `chain` is of.
    fn owner(&self, chain: usize, depth: usize) -> usize {
        let mut at = chain;
        while depth < self.chains.get(at).map_or(0, |chain| chain.shared) {
            match self.parents.get(at).copied().flatten() {
                Some(parent) => at = parent,
                None => break,
            }
        }
        at
    }

    /// The mount's path of `keys`, read as keys of `chain`.
    fn path(&self, chain: usize, keys: &[RowKey]) -> Path {
        keys.iter()
            .enumerate()
            .map(|(depth, key)| Step {
                chain: self.owner(chain, depth),
                key: key.clone(),
            })
            .collect()
    }

    fn shared(&self, chain: usize) -> usize {
        self.chains.get(chain).map_or(0, |chain| chain.shared)
    }

    /// The rows of `row`, at and below `keys`, that `chain` holds, with
    /// their holes. Rows of shared levels are the parent chain's.
    fn own(
        &self,
        chain: usize,
        keys: &mut Vec<RowKey>,
        row: &LevelRow,
        into: &mut BTreeMap<Path, Holes>,
    ) {
        keys.push(row.key.clone());
        if keys.len() > self.shared(chain) {
            into.insert(self.path(chain, keys), row.holes.clone());
        }
        for below in &row.children {
            self.own(chain, keys, below, into);
        }
        keys.pop();
    }

    /// The topmost rows held under `path` whose level is `chain`'s.
    fn owned_under(&self, chain: usize, path: &[Step]) -> Vec<Path> {
        let mut tops: Vec<Path> = Vec::new();
        for (held, _) in subtree(&self.rows, path) {
            let owned = held.len() > self.shared(chain)
                && held.last().is_some_and(|step| step.chain == chain);
            if owned && !tops.iter().any(|top| held.starts_with(top)) {
                tops.push(held.clone());
            }
        }
        tops
    }

    /// Apply a frame and say what it changed, as edits. A frame with a
    /// batch for another generation than the one held of its chain, or
    /// one that names a row not held or holds one twice, is refused and
    /// changes nothing.
    pub fn apply(&mut self, frame: Frame) -> Result<Vec<Edit>, MountError> {
        let chains = (
            self.chains.clone(),
            self.parents.clone(),
            self.held.clone(),
            self.opened.clone(),
        );
        let applied = self.applied(frame);
        if applied.is_err() {
            (self.chains, self.parents, self.held, self.opened) = chains;
        }
        applied
    }

    fn applied(&mut self, frame: Frame) -> Result<Vec<Edit>, MountError> {
        let mut plain = Plain::default();
        for broadcast in &frame {
            if let Broadcast::Open(opened) = broadcast {
                self.open(opened.clone())?;
            }
        }
        let mut held = self.held.clone();
        for broadcast in frame {
            match broadcast {
                Broadcast::Open(_) => {}
                Broadcast::Close(id) => {
                    let chain = self.chain(&id)?;
                    plain.retracted.extend(self.owned_under(chain, &[]));
                    if let Some(slot) = held.get_mut(chain) {
                        *slot = None;
                    }
                    if let Some(Some((_, open))) = self.opened.get_mut(chain) {
                        *open = false;
                    }
                }
                Broadcast::Unresolved { chain, keys, error } => {
                    let chain = self.chain(&chain)?;
                    plain.unresolved.push((self.path(chain, &keys), error));
                }
                Broadcast::Batch(batch) => {
                    let chain = self.chain(&batch.chain)?;
                    let generation = held.get(chain).cloned().flatten().map(|(at, _)| at);
                    if generation != Some(batch.from) {
                        return Err(MountError::Generation {
                            chain: batch.chain,
                            held: generation,
                            from: batch.from,
                        });
                    }
                    for change in batch.changes {
                        self.plain(chain, change, &mut plain)?;
                    }
                    if let Some(slot) = held.get_mut(chain) {
                        *slot = Some((batch.to, batch.lineage));
                    }
                }
                Broadcast::Snapshot(snapshot) => {
                    let chain = self.chain(&snapshot.chain)?;
                    let mut now = BTreeMap::new();
                    for row in &snapshot.rows {
                        self.own(chain, &mut Vec::new(), row, &mut now);
                    }
                    let was: BTreeMap<&Path, &Holes> = self
                        .rows
                        .iter()
                        .filter(|(path, _)| {
                            path.len() > self.shared(chain)
                                && path.last().is_some_and(|step| step.chain == chain)
                        })
                        .collect();
                    for (path, holes) in &was {
                        match now.get(*path) {
                            None => {
                                if !plain.retracted.iter().any(|top| path.starts_with(top)) {
                                    plain.retracted.push((*path).clone());
                                }
                            }
                            Some(holes_now) => {
                                let differ = changed(holes, holes_now);
                                if !differ.is_empty() {
                                    plain.sets.push(((*path).clone(), differ));
                                }
                            }
                        }
                    }
                    for (path, holes) in now {
                        if !was.contains_key(&path) {
                            plain.asserted.insert(path, holes);
                        }
                    }
                    if let Some(slot) = held.get_mut(chain) {
                        *slot = Some((snapshot.generation, snapshot.lineage));
                    }
                }
            }
        }
        let edits = self.edit(plain)?;
        self.held = held;
        Ok(edits)
    }

    /// One change of `chain`, in the mount's own paths.
    fn plain(
        &self,
        chain: usize,
        change: LevelChange,
        plain: &mut Plain,
    ) -> Result<(), MountError> {
        let shared = self.shared(chain);
        match change {
            LevelChange::Asserted { parents, row } => {
                let mut keys = parents;
                self.own(chain, &mut keys, &row, &mut plain.asserted);
            }
            LevelChange::Retracted { parents, key } => {
                let mut keys = parents;
                keys.push(key);
                let path = self.path(chain, &keys);
                if !self.rows.contains_key(&path) {
                    return Err(MountError::Missing(path));
                }
                if keys.len() > shared {
                    plain.retracted.push(path);
                } else {
                    // A row of a shared level: what goes is the chain's
                    // own rows under it.
                    plain.retracted.extend(self.owned_under(chain, &path));
                }
            }
            LevelChange::Changed {
                parents,
                key,
                holes,
            } => {
                let mut keys = parents;
                keys.push(key);
                if keys.len() > shared {
                    plain.sets.push((self.path(chain, &keys), holes));
                }
            }
        }
        Ok(())
    }

    /// Bring the rows held in line with `plain`, and say how, as edits.
    fn edit(&mut self, plain: Plain) -> Result<Vec<Edit>, MountError> {
        let Plain {
            retracted,
            asserted,
            sets,
            unresolved,
        } = plain;
        let mut rows = self.rows.clone();
        let mut gone: BTreeMap<Path, Holes> = BTreeMap::new();
        for path in &retracted {
            // A sibling chain retracts its rows under a row its parent
            // chain retracts in the same frame, as their subscriptions
            // each report it: the first retract took both.
            if gone.contains_key(path) {
                continue;
            }
            if !rows.contains_key(path) {
                return Err(MountError::Missing(path.clone()));
            }
            let under: Vec<Path> = subtree(&rows, path).map(|(held, _)| held.clone()).collect();
            for held in under {
                if let Some(holes) = rows.remove(&held) {
                    gone.insert(held, holes);
                }
            }
        }
        for (path, holes) in &asserted {
            let (_, parent) = path
                .split_last()
                .ok_or_else(|| MountError::Missing(Vec::new()))?;
            if !parent.is_empty() && !rows.contains_key(parent) {
                return Err(MountError::Missing(parent.to_vec()));
            }
            if rows.insert(path.clone(), holes.clone()).is_some() {
                return Err(MountError::Duplicate(path.clone()));
            }
        }
        for (path, holes) in &sets {
            rows.get_mut(path)
                .ok_or_else(|| MountError::Missing(path.clone()))?
                .extend(holes.clone());
        }

        // A move: one retract and one assert of a key at one depth, of
        // any chains, and the key at no other place at that depth once
        // the frame holds. A row asserted inside a new parent moves too.
        let at = |path: &Path| path.last().map(|step| (path.len(), step.key.clone()));
        let mut moves: BTreeMap<Path, Path> = BTreeMap::new();
        for to in asserted.keys() {
            let Some(place) = at(to) else { continue };
            let left: Vec<&Path> = retracted
                .iter()
                .filter(|from| at(from).as_ref() == Some(&place))
                .collect();
            let arrived = asserted
                .keys()
                .filter(|other| at(other).as_ref() == Some(&place))
                .count();
            let standing = rows
                .keys()
                .filter(|held| at(held).as_ref() == Some(&place))
                .count();
            if let [from] = left.as_slice()
                && arrived == 1
                && standing == 1
                && *from != to
            {
                moves.insert(to.clone(), (*from).clone());
            }
        }
        let carried: BTreeSet<&Path> = moves.values().collect();

        let mut edits = Vec::new();
        let mut removed: Vec<&Path> = Vec::new();
        // A row removed that holds a row moved out of it goes after the
        // move, so the moved row is there to move.
        let mut late: Vec<Edit> = Vec::new();
        for path in &retracted {
            // A row under one already removed went with it.
            let under = removed.iter().any(|top| path.starts_with(top));
            if !carried.contains(path) && !under {
                let holds_moved = carried
                    .iter()
                    .any(|from| from.starts_with(path) && *from != path);
                let remove = Edit::Remove { path: path.clone() };
                match holds_moved && !asserted.contains_key(path) {
                    true => late.push(remove),
                    false => edits.push(remove),
                }
                removed.push(path);
            }
        }
        // Parents before children, siblings in key order: each insert's
        // parent and sibling are in place before it.
        let mut moved: Vec<&Path> = Vec::new();
        for (path, holes) in &asserted {
            if moved.iter().any(|dest| path.starts_with(dest)) {
                continue;
            }
            match moves.get(path) {
                Some(from) => {
                    edits.push(Edit::Move {
                        from: from.clone(),
                        to: path.clone(),
                        after: before(&rows, path),
                    });
                    carry(&rows, &gone, from, path, &mut edits);
                    moved.push(path);
                }
                None => edits.push(Edit::Insert {
                    path: path.clone(),
                    after: before(&rows, path),
                    holes: holes.clone(),
                }),
            }
        }
        edits.extend(late);
        for (path, holes) in sets {
            edits.push(Edit::Set { path, holes });
        }
        for (path, error) in unresolved {
            if !rows.contains_key(&path) {
                return Err(MountError::Missing(path));
            }
            edits.push(Edit::Unresolved { path, error });
        }
        self.rows = rows;
        Ok(edits)
    }
}

/// Edit what a move carried from `from` into what `to` holds now.
fn carry(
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
                Edit::Insert { path, after, holes } => {
                    let (_, parent) = path
                        .split_last()
                        .ok_or_else(|| MountError::Missing(Vec::new()))?;
                    if !parent.is_empty() && !self.rows.contains_key(parent) {
                        return Err(MountError::Missing(parent.to_vec()));
                    }
                    if let (Some(after), Some(last)) = (after, path.last()) {
                        let mut sibling = parent.to_vec();
                        sibling.push(Step {
                            chain: last.chain,
                            key: after.clone(),
                        });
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
                Edit::Unresolved { path, error } => {
                    if !self.rows.contains_key(path) {
                        return Err(MountError::Missing(path.clone()));
                    }
                    self.lines
                        .push(format!("unresolved {}: {error}", path_text(path)));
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
