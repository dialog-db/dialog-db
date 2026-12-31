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
//! The engine's level subscriptions produce the changes, one of each
//! chain's nested fold ([`leveled`](super::leveled), with the
//! `repository` feature). Nothing here depends on the engine: a receiver
//! in another process applies the same frames.
//!
//! The mount holds the rows a receiver holds and their holes, and each
//! chain's generation and lineage value. Its unit of application is a
//! frame: every broadcast of one poll, across chains, applied together.
//! It turns a frame into edits a renderer applies: insert a row after a
//! sibling, set holes, move a row, remove a row. A row retracted at one
//! place of a repeat and asserted at another of the same repeat in one
//! frame, the key at no other place of it, is a move: the renderer keeps
//! its node and what is under it. A row that leaves one repeat for
//! another is a remove, then an insert, as each repeat draws its rows
//! with markup of its own; so is a move over two frames. Rows stand in
//! the order of their keys.
//!
//! [`TextLog`] is an applier that keeps the rows as text, for tests.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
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
/// as the values do: the order siblings are shown in.
///
/// The encoding is of each value's identity key, escaped and ended, so
/// two keys are one exactly when their values are one as Dialog-DB keeps
/// them: a number is one whatever numeric type holds it, and an absent
/// component is unlike every present one. The engine keys a fold's rows
/// by the same identity keys, each after its length
/// (`dialog_query::reduce::group_key`), which is why a key it holds is
/// one here exactly when it is one there; that length is also why the
/// engine's bytes do not order as the values do, and are not used here.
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
                Some(value) => place(value, &mut bytes),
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

/// Write where `value` stands among others to `bytes`, which order as the
/// values do: each byte of a value escaped and the value ended, and a tuple by
/// its parts, the first first, as the engine places the items of a list.
fn place(value: &Value, bytes: &mut Vec<u8>) {
    if let Value::Composite(parts) = value
        && parts.is_tuple()
    {
        bytes.push(2);
        for part in parts.items() {
            place(&part, bytes);
        }
        bytes.push(0);
        return;
    }
    bytes.push(1);
    for byte in value.identity_key() {
        bytes.push(byte);
        if byte == 0 {
            bytes.push(0xFF);
        }
    }
    bytes.extend_from_slice(&[0, 0]);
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
    /// For each of its levels from the root, the holes its rows are
    /// ordered by before their key: empty where they stand in the order
    /// of their keys alone. A row whose order changes moves, and stays
    /// the row it was.
    pub order: Vec<Vec<String>>,
    /// What the row above gathers of the rows of its last level, where
    /// it does: those rows are no receiver's, and the row above holds
    /// their set or count as one hole, set whole as they come and go
    /// (`design/views/differential-subscriptions.md`, §3.6).
    pub gathered: Option<Gathered>,
}

/// What a row gathers of the rows of a level below it: the set of the
/// values a hole of theirs takes, or how many there are, held as a hole
/// of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gathered {
    /// The hole of the rows gathered.
    pub of: String,
    /// The hole of the row above that holds what is gathered.
    pub hole: String,
    /// Whether it holds how many there are rather than their set.
    pub count: bool,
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
/// generation `from` of lineage `from_lineage` to generation `to` of
/// lineage `lineage`. The lineages are the producer's values: the mount
/// refuses a batch whose `from_lineage` is not the one it holds of the
/// chain, as `LevelReplica` refuses one of another history, and keeps
/// `lineage`. It does not check that `lineage` is what the changes make
/// of `from_lineage` (`LevelRefused::Unverified`): that takes the
/// engine's hash, and the mount builds without the engine. A receiver in
/// another process than its producer checks it with a `LevelReplica`.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelBatch {
    /// The chain.
    pub chain: ChainId,
    /// The generation the changes apply to.
    pub from: u64,
    /// The generation they make.
    pub to: u64,
    /// The producer's lineage value the changes apply to, where it says
    /// one.
    pub from_lineage: Option<Vec<u8>>,
    /// The producer's lineage value they make.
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
    /// A batch continues another lineage than the one held of its chain:
    /// another history of its rows.
    #[error("a batch of {chain} continues another history of its rows than the one held")]
    Lineage {
        /// The chain.
        chain: ChainId,
    },
    /// No row is held at the path.
    #[error("no row is held at {0:?}")]
    Missing(Path),
    /// A row is already held at the path.
    #[error("a row is already held at {0:?}")]
    Duplicate(Path),
}

/// A row's place: the repeat it is of, a level of a chain, and what it is. That
/// is its key, but for what it only stands in the order of; a row told apart by
/// its order alone, an entry of a keyed collection, is what the entry holds. So
/// a member a spread shows at another key is the row it was.
type Place = (usize, usize, RowKey);

/// The place of the row at `path`, of `chains`, holding `holes`.
fn place_of(chains: &[Chain], path: &[Step], holes: &Holes) -> Option<Place> {
    let step = path.last()?;
    let key = &step.key;
    let order = chains.get(step.chain)?.order.get(path.len() - 1);
    let place = |key| Some((step.chain, path.len(), key));
    let Some(order) = order.filter(|order| key.values().iter().any(|(of, _)| order.contains(of)))
    else {
        return place(key.clone());
    };
    let told = |values: &mut dyn Iterator<Item = (&String, &Option<Value>)>| -> Vec<_> {
        let told = values.filter(|(of, _)| !order.contains(of));
        told.map(|(of, is)| (of.clone(), is.clone())).collect()
    };
    let mut is = told(&mut key.values().iter().map(|(of, is)| (of, is)));
    if is.is_empty() {
        is = told(&mut holes.iter());
        // What it shows of an entity may change as it moves.
        let entity = |is: &Option<Value>| matches!(is, Some(Value::Entity(_)));
        if is.iter().any(|(_, held)| entity(held)) {
            is.retain(|(_, held)| entity(held));
        }
    }
    match is.is_empty() {
        true => place(key.clone()),
        false => place(RowKey::new(
            is.iter().map(|(of, is)| (of.as_str(), is.clone())),
        )),
    }
}

/// The rows a receiver holds, and the generation it holds each chain at.
#[derive(Debug)]
pub struct Mount {
    chains: Vec<Chain>,
    parents: Vec<Option<usize>>,
    held: Vec<Option<(u64, Option<Vec<u8>>)>>,
    rows: BTreeMap<Path, Holes>,
    /// How many rows are held at each place: what a move asks of the rows
    /// held, kept as they come and go.
    standing: HashMap<Place, usize>,
    /// The order of each row held whose level is ordered
    /// ([`Chain::order`]).
    orders: BTreeMap<Path, RowKey>,
    /// What each row held last said it gathers, by the chain gathered
    /// ([`Chain::gathered`]).
    gathers: BTreeMap<(Path, usize), Option<Value>>,
}

/// The paths at or under `path`, in order.
fn subtree<'a, Row>(
    rows: &'a BTreeMap<Path, Row>,
    path: &'a [Step],
) -> impl Iterator<Item = (&'a Path, &'a Row)> + 'a {
    rows.range(path.to_vec()..)
        .take_while(move |(held, _)| held.starts_with(path))
}

/// The sibling of the same chain before `path`: in key order, or where
/// its level is ordered, in the order of `orders` and then of keys.
fn before(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    path: &[Step],
) -> Option<RowKey> {
    before_where(rows, orders, path, |_| true)
}

/// [`before`], among the siblings `keep` keeps.
fn before_where(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    path: &[Step],
    keep: impl Fn(&Path) -> bool,
) -> Option<RowKey> {
    let (last, parent) = path.split_last()?;
    let Some(order) = orders.get(path) else {
        return rows
            .range(..path.to_vec())
            .rev()
            .filter(|(held, _)| held.len() == path.len() && held.starts_with(parent))
            .filter(|(held, _)| keep(held))
            .find(|(held, _)| held.last().is_some_and(|step| step.chain == last.chain))
            .and_then(|(held, _)| held.last().map(|step| step.key.clone()));
    };
    let mine = (order, &last.key);
    subtree(rows, parent)
        .filter(|(held, _)| {
            held.len() == path.len()
                && held.last().is_some_and(|step| step.chain == last.chain)
                && keep(held)
        })
        .filter_map(|(held, _)| {
            let step = held.last()?;
            let at = (orders.get(held)?, &step.key);
            (at < mine).then_some(at)
        })
        .max()
        .map(|(_, key)| key.clone())
}

/// Where `path` stands among what is held, as a key that sorts rows as
/// they are shown: for each step from the root, its chain, its order
/// where its level is ordered, and its key.
fn display(orders: &BTreeMap<Path, RowKey>, path: &[Step]) -> Vec<(usize, Option<RowKey>, RowKey)> {
    (1..=path.len())
        .map(|length| {
            let step = &path[length - 1];
            (
                step.chain,
                orders.get(&path[..length]).cloned(),
                step.key.clone(),
            )
        })
        .collect()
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
}

/// The rows of one chain as its broadcasts leave them, in the mount's own
/// paths: those they touched, over the rows held.
#[derive(Default)]
struct Taken {
    /// Whether a snapshot said them all, and no row held counts beside them.
    whole: bool,
    /// Each row they touched with its holes, or none where it is gone.
    now: BTreeMap<Path, Option<Holes>>,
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
            chains,
            parents,
            rows: BTreeMap::new(),
            standing: HashMap::new(),
            orders: BTreeMap::new(),
            gathers: BTreeMap::new(),
        })
    }

    /// The chains, in the order their indices in a [`Step`] name them.
    pub fn chains(&self) -> &[Chain] {
        &self.chains
    }

    fn chain(&self, id: &str) -> Result<usize, MountError> {
        self.chains
            .iter()
            .position(|chain| chain.id == id)
            .ok_or_else(|| MountError::UnknownChain(id.to_string()))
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

    /// The order of the row at `path`, holding `holes`, where its level is
    /// ordered: the values of the holes [`Chain::order`] names.
    fn order_of(&self, path: &[Step], holes: &Holes) -> Option<RowKey> {
        let step = path.last()?;
        let fields = self.chains.get(step.chain)?.order.get(path.len() - 1)?;
        if fields.is_empty() {
            return None;
        }
        Some(RowKey::new(fields.iter().map(|field| {
            (field.as_str(), holes.get(field).cloned().flatten())
        })))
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

    /// Apply a frame and say what it changed, as edits. The rows it leaves
    /// are those its broadcasts leave taken one after another, and a snapshot
    /// voids what the frame says of its chain before it. A frame with a
    /// batch for another generation than the one held of its chain, or
    /// one that names a row not held or holds one twice, is refused and
    /// changes nothing.
    pub fn apply(&mut self, frame: Frame) -> Result<Vec<Edit>, MountError> {
        let mut said: Vec<Vec<Broadcast>> = Vec::new();
        said.resize_with(self.chains.len(), Vec::new);
        for broadcast in frame {
            let chain = match &broadcast {
                Broadcast::Batch(batch) => self.chain(&batch.chain)?,
                Broadcast::Snapshot(snapshot) => self.chain(&snapshot.chain)?,
            };
            if let Some(said) = said.get_mut(chain) {
                if matches!(broadcast, Broadcast::Snapshot(_)) {
                    said.clear();
                }
                said.push(broadcast);
            }
        }
        let mut held = self.held.clone();
        let mut plain = Plain::default();
        let mut taken: Vec<(usize, Taken)> = Vec::new();
        for (chain, said) in said.into_iter().enumerate() {
            let Some(at) = held.get_mut(chain) else {
                continue;
            };
            // One batch says what differs from the rows held. Of a snapshot,
            // or of several broadcasts, that is worked out.
            let several = said.len() > 1;
            let mut rows = Taken::default();
            for broadcast in said {
                match broadcast {
                    Broadcast::Batch(batch) => {
                        let generation = at.as_ref().map(|(at, _)| *at);
                        if generation != Some(batch.from) {
                            return Err(MountError::Generation {
                                chain: batch.chain,
                                held: generation,
                                from: batch.from,
                            });
                        }
                        if let (Some(from), Some((_, Some(lineage)))) = (&batch.from_lineage, &at)
                            && from != lineage
                        {
                            return Err(MountError::Lineage { chain: batch.chain });
                        }
                        if several {
                            self.take(chain, batch.changes, &mut rows)?;
                        } else {
                            for change in batch.changes {
                                self.plain(chain, change, &mut plain)?;
                            }
                        }
                        *at = Some((batch.to, batch.lineage));
                    }
                    Broadcast::Snapshot(snapshot) => {
                        let mut now = BTreeMap::new();
                        for row in &snapshot.rows {
                            self.own(chain, &mut Vec::new(), row, &mut now);
                        }
                        rows.whole = true;
                        rows.now = now.into_iter().map(|(at, row)| (at, Some(row))).collect();
                        *at = Some((snapshot.generation, snapshot.lineage));
                    }
                }
            }
            if several || rows.whole {
                taken.push((chain, rows));
            }
        }
        for (chain, rows) in taken {
            self.differ(chain, rows, &mut plain);
        }
        let edits = self.edit(plain)?;
        self.held = held;
        Ok(edits)
    }

    /// Whether the row at `path` is `chain`'s own, of no level it shares.
    fn owns(&self, chain: usize, path: &[Step]) -> bool {
        path.len() > self.shared(chain) && path.last().is_some_and(|step| step.chain == chain)
    }

    /// The holes of `chain`'s own row at `path`, as `rows` leave it.
    fn stands<'a>(&'a self, rows: &'a Taken, path: &[Step]) -> Option<&'a Holes> {
        match rows.now.get(path) {
            Some(now) => now.as_ref(),
            None if rows.whole => None,
            None => self.rows.get(path),
        }
    }

    /// Take the changes of one batch of `chain` into `rows`. A batch says
    /// what it retracts of the rows before it, wherever it says it, so that
    /// goes first.
    fn take(
        &self,
        chain: usize,
        changes: Vec<LevelChange>,
        rows: &mut Taken,
    ) -> Result<(), MountError> {
        let shared = self.shared(chain);
        let mut asserted = BTreeMap::new();
        let mut sets = Vec::new();
        let mut retracted = Vec::new();
        for change in changes {
            match change {
                LevelChange::Asserted { mut parents, row } => {
                    self.own(chain, &mut parents, &row, &mut asserted);
                }
                LevelChange::Retracted { mut parents, key } => {
                    parents.push(key);
                    retracted.push(self.path(chain, &parents));
                }
                LevelChange::Changed {
                    mut parents,
                    key,
                    holes,
                } => {
                    parents.push(key);
                    if parents.len() > shared {
                        sets.push((self.path(chain, &parents), holes));
                    }
                }
            }
        }
        // Each is of the rows before the batch, so all are looked for before
        // any goes: a row may be named beside the one it is under.
        for path in &retracted {
            // Of a level the chain shares, the row is its parent chain's, and
            // may have come and gone within the frame.
            if path.len() > shared && self.stands(rows, path).is_none() {
                return Err(MountError::Missing(path.clone()));
            }
        }
        for path in &retracted {
            let mut gone: Vec<Path> = subtree(&rows.now, path).map(|(at, _)| at.clone()).collect();
            if !rows.whole {
                let held = subtree(&self.rows, path).map(|(at, _)| at);
                gone.extend(held.filter(|at| self.owns(chain, at)).cloned());
            }
            rows.now.extend(gone.into_iter().map(|at| (at, None)));
        }
        for (path, holes) in asserted {
            if self.stands(rows, &path).is_some() {
                return Err(MountError::Duplicate(path));
            }
            rows.now.insert(path, Some(holes));
        }
        for (path, holes) in sets {
            let Some(mut now) = self.stands(rows, &path).cloned() else {
                return Err(MountError::Missing(path));
            };
            now.extend(holes);
            rows.now.insert(path, Some(now));
        }
        Ok(())
    }

    /// What `rows` differ in from the rows of `chain` held, put into `plain`,
    /// which holds the same of the chains before it.
    fn differ(&self, chain: usize, rows: Taken, plain: &mut Plain) {
        let above: BTreeSet<Path> = plain.retracted.iter().cloned().collect();
        let mut tops = above.clone();
        let mut go = |path: &Path, retracted: &mut Vec<Path>| {
            if !under(&tops, path) {
                tops.insert(path.clone());
                retracted.push(path.clone());
            }
        };
        if rows.whole {
            for path in self.rows.keys().filter(|path| self.owns(chain, path)) {
                if !rows.now.contains_key(path) {
                    go(path, &mut plain.retracted);
                }
            }
        }
        for (path, now) in rows.now {
            match (self.rows.get(&path), now) {
                (Some(_), None) => go(&path, &mut plain.retracted),
                // A chain before this one takes the row above away, and with it
                // this one, which is put in again where that row is.
                (Some(_), Some(now)) if under(&above, &path) => {
                    let again = |length| plain.asserted.contains_key(&path[..length]);
                    if (1..path.len()).any(again) {
                        plain.asserted.insert(path, now);
                    }
                }
                (Some(was), Some(now)) => {
                    let differ = changed(was, &now);
                    if !differ.is_empty() {
                        plain.sets.push((path, differ));
                    }
                }
                (None, Some(now)) => {
                    plain.asserted.insert(path, now);
                }
                (None, None) => {}
            }
        }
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
    /// The frame is checked against the rows held before any is touched,
    /// so a frame refused changes nothing, and then applied in place: the
    /// cost is the size of the frame, not of what is held.
    fn edit(&mut self, plain: Plain) -> Result<Vec<Edit>, MountError> {
        let Plain {
            retracted,
            asserted,
            sets,
        } = plain;
        // The topmost rows the frame retracts. A sibling chain retracts
        // its rows under a row its parent chain retracts in the same
        // frame, as their subscriptions each report it: the first retract
        // takes both.
        let mut tops: BTreeSet<Path> = BTreeSet::new();
        for path in &retracted {
            if under(&tops, path) {
                continue;
            }
            if !self.rows.contains_key(path) {
                return Err(MountError::Missing(path.clone()));
            }
            tops.insert(path.clone());
        }
        let stands = |path: &[Step]| {
            (self.rows.contains_key(path) && !under(&tops, path)) || asserted.contains_key(path)
        };
        for path in asserted.keys() {
            let (_, parent) = path
                .split_last()
                .ok_or_else(|| MountError::Missing(Vec::new()))?;
            if !parent.is_empty() && !stands(parent) {
                return Err(MountError::Missing(parent.to_vec()));
            }
            if self.rows.contains_key(path) && !under(&tops, path) {
                return Err(MountError::Duplicate(path.clone()));
            }
        }
        for (path, _) in &sets {
            if !stands(path) {
                return Err(MountError::Missing(path.clone()));
            }
        }

        // Checked: apply it.
        let mut gone: BTreeMap<Path, Holes> = BTreeMap::new();
        for top in &tops {
            let under: Vec<Path> = subtree(&self.rows, top)
                .map(|(held, _)| held.clone())
                .collect();
            for held in under {
                if let Some(holes) = self.rows.remove(&held) {
                    self.unplace(&held, &holes);
                    self.orders.remove(&held);
                    gone.insert(held, holes);
                }
            }
        }
        for (path, holes) in &asserted {
            self.rows.insert(path.clone(), holes.clone());
            self.place(path, holes);
        }
        for (path, holes) in &sets {
            let Some(held) = self.rows.get_mut(path) else {
                continue;
            };
            let was = held.clone();
            held.extend(holes.clone());
            let now = held.clone();
            self.unplace(path, &was);
            self.place(path, &now);
        }
        // Each row's order, where its level is ordered. A row held before
        // the frame whose order a set changed moves, and stays the row it
        // was.
        let mut reordered: Vec<Path> = Vec::new();
        for path in asserted.keys().chain(sets.iter().map(|(path, _)| path)) {
            let Some(order) = self
                .rows
                .get(path)
                .and_then(|holes| self.order_of(path, holes))
            else {
                continue;
            };
            let was = self.orders.insert(path.clone(), order.clone());
            if !asserted.contains_key(path)
                && was.is_some_and(|was| was != order)
                && !reordered.contains(path)
            {
                reordered.push(path.clone());
            }
        }
        // The order each row a move carries stood in before the frame.
        let mut carried_orders: BTreeMap<Path, RowKey> = BTreeMap::new();
        for (path, holes) in &gone {
            if let Some(order) = self.order_of(path, holes) {
                carried_orders.insert(path.clone(), order);
            }
        }
        let rows = &self.rows;
        let orders = &self.orders;

        // A move: one retract and one assert of a key in one repeat, and
        // the key nowhere else in that repeat once the frame holds. A row
        // asserted inside a new parent moves too. Between two repeats
        // nothing moves: the node kept would be the first one's, its tag,
        // attributes, listeners and lists. Only a place a retract left is
        // looked at.
        let mut left: HashMap<Place, Vec<&Path>> = HashMap::new();
        for from in &retracted {
            if let Some(place) = gone
                .get(from)
                .and_then(|was| place_of(&self.chains, from, was))
            {
                left.entry(place).or_default().push(from);
            }
        }
        let mut arrived: HashMap<Place, usize> = HashMap::new();
        if !left.is_empty() {
            for (to, holes) in &asserted {
                let place = place_of(&self.chains, to, holes);
                if let Some(place) = place.filter(|place| left.contains_key(place)) {
                    *arrived.entry(place).or_default() += 1;
                }
            }
        }
        let mut moves: BTreeMap<Path, Path> = BTreeMap::new();
        for (to, holes) in &asserted {
            let Some(place) = place_of(&self.chains, to, holes) else {
                continue;
            };
            let Some(from) = left.get(&place) else {
                continue;
            };
            if let [from] = from.as_slice()
                && arrived.get(&place) == Some(&1)
                && self.standing.get(&place) == Some(&1)
                && *from != to
            {
                moves.insert(to.clone(), (*from).clone());
            }
        }
        // A row that leaves or enters another that moves as well is drawn
        // anew: the one around it goes first, and with it the place this one
        // left or the one it goes to.
        let sources: BTreeSet<Path> = moves.values().cloned().collect();
        let targets: BTreeSet<Path> = moves.keys().cloned().collect();
        moves.retain(|to, from| !within(&sources, from) && !within(&targets, to));
        let carried: BTreeSet<Path> = moves.values().cloned().collect();

        let mut edits = Vec::new();
        let mut removed: BTreeSet<Path> = BTreeSet::new();
        // A row removed that holds a row moved out of it goes after the
        // move, so the moved row is there to move.
        let mut late: Vec<Edit> = Vec::new();
        for path in &retracted {
            // A row under one already removed went with it, and one under a
            // row that moves goes with that, which `carry` edits.
            if !under(&carried, path) && !under(&removed, path) {
                let holds_moved = carried
                    .range::<Path, _>(path.clone()..)
                    .take_while(|from| from.starts_with(path))
                    .any(|from| from != path);
                let remove = Edit::Remove { path: path.clone() };
                match holds_moved && !asserted.contains_key(path) {
                    true => late.push(remove),
                    false => edits.push(remove),
                }
                removed.insert(path.clone());
            }
        }
        // A row whose order changed, in the order rows are shown: each
        // after the sibling before it of those held before the frame, so
        // that what the frame adds goes in around it after.
        reordered.sort_by_cached_key(|path| display(orders, path));
        for path in &reordered {
            edits.push(Edit::Move {
                from: path.clone(),
                to: path.clone(),
                after: before_where(rows, orders, path, |held| !asserted.contains_key(held)),
            });
        }
        // Parents before children, siblings in the order they are shown:
        // each insert's parent and sibling are in place before it.
        let mut moved: BTreeSet<Path> = BTreeSet::new();
        let mut inserting: Vec<(&Path, &Holes)> = asserted.iter().collect();
        if !orders.is_empty() {
            inserting.sort_by_cached_key(|(path, _)| display(orders, path));
        }
        for (path, holes) in inserting {
            if under(&moved, path) {
                continue;
            }
            match moves.get(path) {
                Some(from) => {
                    edits.push(Edit::Move {
                        from: from.clone(),
                        to: path.clone(),
                        after: before(rows, orders, path),
                    });
                    carry(rows, orders, &carried_orders, &gone, from, path, &mut edits);
                    moved.insert(path.clone());
                }
                None => edits.push(Edit::Insert {
                    path: path.clone(),
                    after: before(rows, orders, path),
                    holes: holes.clone(),
                }),
            }
        }
        edits.extend(late);
        for (path, holes) in sets {
            edits.push(Edit::Set { path, holes });
        }
        Ok(self.gather(edits))
    }

    /// Whether the row at `path` is of a level its row above gathers.
    fn gathered(&self, path: &[Step]) -> bool {
        path.last()
            .and_then(|step| self.chains.get(step.chain))
            .is_some_and(|chain| chain.gathered.is_some() && chain.order.len() == path.len())
    }

    /// The chains whose last level the row at `path` gathers.
    fn gathering(&self, path: &[Step]) -> Vec<usize> {
        let Some(step) = path.last() else {
            return Vec::new();
        };
        (0..self.chains.len())
            .filter(|chain| {
                self.chains[*chain].gathered.is_some()
                    && self.chains[*chain].order.len() == path.len() + 1
                    && self.owner(*chain, path.len() - 1) == step.chain
            })
            .collect()
    }

    /// What the row at `path` gathers of the rows of `chain`'s last
    /// level: the set of the values of their hole, in the order of the
    /// values, or how many values there are.
    fn gathered_value(&self, path: &[Step], chain: usize) -> Option<Value> {
        let gathered = self.chains.get(chain)?.gathered.as_ref()?;
        let mut values: BTreeMap<RowKey, Value> = BTreeMap::new();
        for (held, holes) in subtree(&self.rows, path) {
            let Some(step) = held.last() else { continue };
            if held.len() != path.len() + 1 || step.chain != chain {
                continue;
            }
            let value = holes.get(&gathered.of).cloned().flatten().or_else(|| {
                step.key
                    .values()
                    .iter()
                    .find(|(field, _)| *field == gathered.of)
                    .and_then(|(_, value)| value.clone())
            });
            if let Some(value) = value {
                values.insert(RowKey::new([("", Some(value.clone()))]), value);
            }
        }
        match gathered.count {
            true => Some(Value::UnsignedInt(values.len() as u128)),
            // A value no set can hold, a NaN a peer wrote, is left out
            // of it, and the set holds every other row's value: one such
            // value never empties what the rest gather.
            false => {
                let values: Vec<Value> = values.into_values().collect();
                dialog_corpus::Composite::set(values.iter().cloned())
                    .or_else(|_| {
                        dialog_corpus::Composite::set(
                            values.into_iter().filter(|value| {
                                dialog_corpus::Composite::set([value.clone()]).is_ok()
                            }),
                        )
                    })
                    .ok()
                    .map(Value::Composite)
            }
        }
    }

    /// `edits` as a receiver takes them: the rows of a gathered level
    /// are no receiver's, and the row above them holds what it gathers
    /// as a hole, put in where it is inserted and set where they change.
    fn gather(&mut self, edits: Vec<Edit>) -> Vec<Edit> {
        if self.chains.iter().all(|chain| chain.gathered.is_none()) {
            return edits;
        }
        let mut touched: BTreeSet<(Path, usize)> = BTreeSet::new();
        let mut kept = Vec::with_capacity(edits.len());
        for edit in edits {
            let paths: Vec<&Path> = match &edit {
                Edit::Insert { path, .. } | Edit::Set { path, .. } | Edit::Remove { path } => {
                    vec![path]
                }
                Edit::Move { from, to, .. } => vec![from, to],
            };
            if paths.iter().any(|path| self.gathered(path)) {
                for path in paths {
                    if let Some((step, parent)) = path.split_last() {
                        touched.insert((parent.to_vec(), step.chain));
                    }
                }
                continue;
            }
            kept.push(edit);
        }
        for edit in &mut kept {
            match edit {
                Edit::Insert { path, holes, .. } => {
                    for chain in self.gathering(path) {
                        let value = self.gathered_value(path, chain);
                        if let Some(gathered) = &self.chains[chain].gathered {
                            holes.insert(gathered.hole.clone(), value.clone());
                        }
                        touched.remove(&(path.clone(), chain));
                        self.gathers.insert((path.clone(), chain), value);
                    }
                }
                Edit::Remove { path } => {
                    let gone: Vec<(Path, usize)> = self
                        .gathers
                        .keys()
                        .filter(|(held, _)| held.starts_with(path))
                        .cloned()
                        .collect();
                    for key in gone {
                        self.gathers.remove(&key);
                    }
                }
                Edit::Move { from, to, .. } => {
                    let carried: Vec<(Path, usize)> = self
                        .gathers
                        .keys()
                        .filter(|(held, _)| held.starts_with(from))
                        .cloned()
                        .collect();
                    for (held, chain) in carried {
                        if let Some(value) = self.gathers.remove(&(held.clone(), chain)) {
                            self.gathers.insert((rehome(&held, from, to), chain), value);
                        }
                    }
                }
                Edit::Set { .. } => {}
            }
        }
        let mut sets: BTreeMap<Path, Holes> = BTreeMap::new();
        for (path, chain) in touched {
            let ours = self.chains[chain]
                .gathered
                .as_ref()
                .map(|gathered| gathered.hole.clone());
            if !self.rows.contains_key(&path) || ours.is_none() {
                continue;
            }
            let value = self.gathered_value(&path, chain);
            let was = self.gathers.insert((path.clone(), chain), value.clone());
            if was.as_ref() != Some(&value)
                && let Some(hole) = ours
            {
                sets.entry(path).or_default().insert(hole, value);
            }
        }
        kept.extend(
            sets.into_iter()
                .map(|(path, holes)| Edit::Set { path, holes }),
        );
        kept
    }

    /// Count a row held at its place.
    fn place(&mut self, path: &[Step], holes: &Holes) {
        if let Some(place) = place_of(&self.chains, path, holes) {
            *self.standing.entry(place).or_default() += 1;
        }
    }

    /// Count a row no longer held at its place.
    fn unplace(&mut self, path: &[Step], holes: &Holes) {
        if let Some(place) = place_of(&self.chains, path, holes)
            && let Some(count) = self.standing.get_mut(&place)
        {
            *count -= 1;
            if *count == 0 {
                self.standing.remove(&place);
            }
        }
    }
}

/// Whether `path` is one of `tops` or under one: each of its prefixes
/// looked up, not each top scanned.
fn under(tops: &BTreeSet<Path>, path: &[Step]) -> bool {
    !tops.is_empty() && (1..=path.len()).any(|length| tops.contains(&path[..length]))
}

/// Whether `path` is under one of `tops` and is not one itself.
fn within(tops: &BTreeSet<Path>, path: &[Step]) -> bool {
    path.split_last()
        .is_some_and(|(_, parent)| under(tops, parent))
}

/// Edit what a move carried from `from` into what `to` holds now: a row
/// it carries whose order changed moves where its order puts it, after
/// the sibling before it of those it carried, so what is inserted goes
/// in around it after; then each row's holes are set, and what it no
/// longer holds removed and what it holds new inserted.
fn carry(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    were: &BTreeMap<Path, RowKey>,
    gone: &BTreeMap<Path, Holes>,
    from: &[Step],
    to: &[Step],
    edits: &mut Vec<Edit>,
) {
    let carried: BTreeMap<Path, &Holes> = subtree(gone, from)
        .map(|(held, holes)| (rehome(held, from, to), holes))
        .collect();
    // The row that moved stands where the move put it.
    let mut reordered: Vec<&Path> = subtree(gone, from)
        .filter(|(held, _)| held.as_slice() != from)
        .filter_map(|(held, _)| {
            let path = rehome(held, from, to);
            let now = orders.get(&path)?;
            let (moved, _) = carried.get_key_value(&path)?;
            (rows.contains_key(&path) && were.get(held) != Some(now)).then_some(moved)
        })
        .collect();
    reordered.sort_by_cached_key(|path| display(orders, path));
    for path in reordered {
        edits.push(Edit::Move {
            from: path.clone(),
            to: path.clone(),
            after: before_where(rows, orders, path, |held| carried.contains_key(held)),
        });
    }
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
    let mut inserting: Vec<(&Path, &Holes)> = now
        .into_iter()
        .filter(|(path, _)| !carried.contains_key(*path))
        .collect();
    if !orders.is_empty() {
        inserting.sort_by_cached_key(|(path, _)| display(orders, path));
    }
    for (path, holes) in inserting {
        edits.push(Edit::Insert {
            path: path.clone(),
            after: before(rows, orders, path),
            holes: holes.clone(),
        });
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
