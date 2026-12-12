//! A view's per-level changes, kept by the engine: one level
//! subscription of each chain's nested fold ([`super::lower`]),
//! said as the mount layer's frames.
//!
//! A frame is everything one state of the branch changed, across the
//! chains: each poll takes every chain's stamp, polls every chain, and
//! polls them all again while any stamp moved.
//!
//! What the engine says is said in the mount's terms:
//!
//! - a key's fields by their own names, and its encoding the mount's,
//!   which orders as the values do. The engine's (`group_key`) writes
//!   each value's identity key after its length, so it puts a short
//!   value before a long one whatever they hold: `z` before `aa`. Both
//!   are of the values' identity keys, so two keys are one in the mount
//!   exactly when they are one in the engine ([`RowKey`]);
//! - a hole that is a key field, which a fold groups by and does not
//!   aggregate, from the key;
//! - a sibling chain says nothing of the rows of the levels it shares
//!   with its parent chain: those are its parent's. A row of a shared
//!   level that comes or goes is said as each of the chain's own rows
//!   under it that comes or goes, read from what the chain holds;
//! - a root that stands once, a query of no entity whose root place has
//!   no condition, is no level of the fold: it is one row with an empty
//!   key above the fold's rows.

use dialog_corpus::Value;
use dialog_query::Fold;
use dialog_query::query::PremiseQuery;
use dialog_repository::{
    LevelBroadcast, LevelChange as Changed, LevelNode, LevelReplica, LevelRow as Folded,
    LevelSnapshot as Folding, LevelSubscription, RowKey as FoldKey,
};

use super::lower::{self, Level, Line, LowerError, Nested, column, keyed_level_query, lines, nest};
use super::mount::{
    Broadcast, Chain, Frame, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, RowKey,
};
use super::plan::{Layered, Plan};
use crate::live::{Live, LiveError, Reader};

/// A level subscription of a chain's nested fold, by its depth.
enum Standing {
    One(Box<LevelSubscription<PremiseQuery, PremiseQuery>>),
    Two(Box<LevelSubscription<PremiseQuery, Fold<PremiseQuery, PremiseQuery>>>),
    Three(Box<LevelSubscription<PremiseQuery, lower::Two<PremiseQuery>>>),
    Four(Box<LevelSubscription<PremiseQuery, lower::Three<PremiseQuery>>>),
}

/// A level subscription of a chain's nested fold, over `live`'s stack
/// when it has one and its branch otherwise.
macro_rules! levels {
    ($live:expr, $fold:expr) => {
        match $live.stack() {
            Some(stack) => stack.levels_subscription($fold),
            None => $live.branch().subscribe_levels($fold),
        }
    };
}

/// The same on each depth's subscription.
macro_rules! each {
    ($standing:expr, $subscription:ident => $then:expr) => {
        match $standing {
            Standing::One($subscription) => $then,
            Standing::Two($subscription) => $then,
            Standing::Three($subscription) => $then,
            Standing::Four($subscription) => $then,
        }
    };
}

/// One chain kept.
struct Kept {
    /// The view, by its query's name.
    view: String,
    /// The chain's levels from the root down, the root that stands once
    /// among them.
    levels: Vec<Level>,
    /// How many of its leading levels are its parent chain's.
    shared: usize,
    /// Whether its root stands once, above the fold.
    once: bool,
    standing: Standing,
    /// What the chain holds, where it shares levels: what a row of a
    /// shared level that goes had under it.
    held: Option<LevelReplica>,
}

/// A chain lowered for its level subscription: its line, whether its
/// root stands once above the fold (a root of no condition), and the
/// query of the rows of each level the fold keeps, the root's first
/// unless it stands once.
#[derive(Clone, Debug)]
pub struct Lowered {
    /// The chain and its levels.
    pub line: Line,
    /// Whether its root stands once, above the fold.
    pub once: bool,
    /// The query of each folded level's rows.
    pub queries: Vec<PremiseQuery>,
}

impl Lowered {
    /// Each of `lines` lowered over the queries `layered` makes, for
    /// `entity` where it is given: a root of no condition stands once,
    /// and every other level is folded by its keyed query
    /// ([`keyed_level_query`]).
    pub fn all(
        layered: Layered<'_>,
        lines: Vec<Line>,
        entity: Option<&Value>,
    ) -> Result<Vec<Self>, crate::Error> {
        lines
            .into_iter()
            .map(|line| {
                let once = line.levels.first().is_some_and(|root| {
                    layered
                        .layers
                        .get(root.layer)
                        .is_some_and(|layer| layer.conditions.is_empty())
                });
                let folded = &line.levels[usize::from(once)..];
                let queries = (0..folded.len())
                    .map(|depth| keyed_level_query(layered, folded, depth, entity))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Self {
                    line,
                    once,
                    queries,
                })
            })
            .collect()
    }
}

/// A view's chains, each kept by a level subscription.
pub struct Leveled {
    chains: Vec<Chain>,
    kept: Vec<Kept>,
}

impl Leveled {
    /// Each chain of `plan`, for `entity` where it is given, kept over
    /// `live`: its branch, or the stack over it, whose layers each level
    /// reads. A plan that shows a count is refused: a count is kept by a
    /// fold of its own, which is no level yet.
    pub fn new(live: &Live, plan: &Plan, entity: Option<&Value>) -> Result<Self, LiveError> {
        if !plan.counts.is_empty() {
            return Err(LiveError::Lower(LowerError::Counted {
                view: plan.name.clone(),
            }));
        }
        let lowered = Lowered::all(plan.layered(), lines(plan)?, entity)?;
        Self::over(live, &plan.name, lowered)
    }

    /// The chains `lowered` names, each kept over `live` as
    /// [`new`](Self::new) keeps a plan's: what any structure whose
    /// levels are laid out as lines is kept by, a plan's or a shape's
    /// ([`Shaped`](super::shape::Shaped)).
    pub fn over(live: &Live, view: &str, lowered: Vec<Lowered>) -> Result<Self, LiveError> {
        let mut chains = Vec::new();
        let mut kept = Vec::new();
        for Lowered {
            line,
            once,
            queries,
        } in lowered
        {
            let folded = &line.levels[usize::from(once)..];
            let standing = match nest(view, folded, &queries)? {
                Nested::One(fold) => Standing::One(Box::new(levels!(live, fold))),
                Nested::Two(fold) => Standing::Two(Box::new(levels!(live, fold))),
                Nested::Three(fold) => Standing::Three(Box::new(levels!(live, fold))),
                Nested::Four(fold) => Standing::Four(Box::new(levels!(live, fold))),
            };
            kept.push(Kept {
                view: view.to_string(),
                shared: line.chain.shared,
                levels: line.levels,
                once,
                standing,
                held: None,
            });
            chains.push(line.chain);
        }
        Ok(Self { chains, kept })
    }

    /// The chains, as [`Mount::new`](super::mount::Mount::new) takes them.
    pub fn chains(&self) -> &[Chain] {
        &self.chains
    }

    /// What changed since the last poll, as one frame: every chain's
    /// snapshot the first time, then a batch of each chain that changed.
    pub async fn poll<E: Reader>(&mut self, env: &E) -> Result<Frame, LiveError> {
        self.poll_between(env, async |_| {}).await
    }

    /// [`poll`](Self::poll), running `between` after each chain is polled
    /// and before the next is: for the tests, to land a commit between
    /// two chains' polls.
    ///
    /// A frame is one state of what the chains read. Every chain's stamp
    /// is taken before a round and after it, and a round whose stamps
    /// moved is followed by another, its broadcasts kept, until one
    /// begins and ends with every chain's stamp where it was. A stamp is
    /// where what a chain reads stands now, not what it last read, so a
    /// commit that lands anywhere in a round moves the stamps after it.
    pub async fn poll_between<E: Reader>(
        &mut self,
        env: &E,
        mut between: impl AsyncFnMut(usize),
    ) -> Result<Frame, LiveError> {
        let mut frame = Vec::new();
        loop {
            let before = self.stamps();
            for (index, kept) in self.kept.iter_mut().enumerate() {
                let polled = each!(&mut kept.standing, s => s.poll(env).await)?;
                if let Some(broadcast) = polled {
                    frame.push(kept.said(&self.chains[index].id, broadcast)?);
                }
                between(index).await;
            }
            if self.stamps() == before {
                return Ok(frame);
            }
        }
    }

    /// Where what each chain reads stands now.
    fn stamps(&self) -> Vec<dialog_repository::ReadStamp> {
        self.kept
            .iter()
            .map(|kept| each!(&kept.standing, s => s.stamp()))
            .collect()
    }

    /// What each chain's levels have done so far, chain by chain and
    /// outermost level first, the root that stands once left out: how
    /// many groups each level folded and how many times it evaluated its
    /// queries whole. Diagnostics: they say what a change cost, not what
    /// the view holds.
    #[cfg(feature = "inspect")]
    pub fn counts(&self) -> Vec<Vec<dialog_repository::LevelCounts>> {
        self.kept
            .iter()
            .map(|kept| each!(&kept.standing, s => s.counts()))
            .collect()
    }

    /// Every chain as the producer holds it, each a snapshot: what a
    /// receiver that holds nothing, or is out of date, is sent.
    pub fn snapshot(&self) -> Result<Frame, LiveError> {
        self.kept
            .iter()
            .zip(&self.chains)
            .map(|(kept, chain)| {
                let state = each!(&kept.standing, s => s.state())?;
                Ok(Broadcast::Snapshot(kept.snapshot(&chain.id, &state)?))
            })
            .collect()
    }
}

impl Kept {
    /// How many levels stand above the fold's: one for a root that
    /// stands once.
    fn above(&self) -> usize {
        usize::from(self.once)
    }

    /// `broadcast` of this chain in the mount's terms, and what the chain
    /// holds brought up to it.
    fn said(&mut self, chain: &str, broadcast: LevelBroadcast) -> Result<Broadcast, LiveError> {
        let said = match &broadcast {
            LevelBroadcast::Full(state) => Broadcast::Snapshot(self.snapshot(chain, state)?),
            LevelBroadcast::Changes(batch) => {
                let mut changes = Vec::new();
                for change in &batch.changes {
                    self.change(change, &mut changes)?;
                }
                Broadcast::Batch(LevelBatch {
                    chain: chain.to_string(),
                    from: batch.from,
                    to: batch.to,
                    from_lineage: Some(batch.from_lineage.as_bytes().to_vec()),
                    lineage: Some(batch.to_lineage.as_bytes().to_vec()),
                    changes,
                })
            }
        };
        if self.shared > 0 {
            match (&broadcast, &mut self.held) {
                (LevelBroadcast::Full(state), held) => *held = Some(LevelReplica::new(state)),
                (LevelBroadcast::Changes(_), Some(held)) => held
                    .apply(broadcast)
                    .map_err(|refused| LiveError::Lower(LowerError::Held(refused.to_string())))?,
                (LevelBroadcast::Changes(_), None) => {
                    return Err(LiveError::Lower(LowerError::Held(
                        "a batch came before any snapshot".into(),
                    )));
                }
            }
        }
        Ok(said)
    }

    /// The fold's rows in the mount's terms, under the root that stands
    /// once where there is one.
    fn snapshot(&self, chain: &str, state: &Folding) -> Result<LevelSnapshot, LowerError> {
        let above = self.above();
        let rows: Vec<LevelRow> = state
            .rows
            .iter()
            .map(|row| self.row(above, &[], row))
            .collect::<Result<_, _>>()?;
        Ok(LevelSnapshot {
            chain: chain.to_string(),
            generation: state.generation,
            lineage: Some(state.lineage.as_bytes().to_vec()),
            rows: if self.once {
                vec![LevelRow {
                    key: self.root(),
                    holes: Holes::new(),
                    children: rows,
                }]
            } else {
                rows
            },
        })
    }

    /// The key of the root that stands once.
    fn root(&self) -> RowKey {
        RowKey::new(
            self.levels
                .first()
                .map(|root| {
                    root.key
                        .iter()
                        .map(|field| (field.as_str(), None))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
        )
    }

    /// The value of `field` in a row keyed `own` under `parents`.
    fn keyed(field: &str, own: &FoldKey, parents: &[FoldKey]) -> Option<Value> {
        let name = column(field);
        std::iter::once(own)
            .chain(parents.iter().rev())
            .find_map(|key| {
                key.values()
                    .iter()
                    .find(|(held, _)| *held == name)
                    .map(|(_, value)| value.clone())
            })
            .flatten()
    }

    /// A key of the level at `depth`, in the mount's terms.
    fn key(&self, depth: usize, own: &FoldKey, parents: &[FoldKey]) -> RowKey {
        RowKey::new(
            self.levels[depth]
                .key
                .iter()
                .map(|field| (field.as_str(), Self::keyed(field, own, parents)))
                .collect::<Vec<_>>(),
        )
    }

    /// The keys of a row's parents in the mount's terms, the root that
    /// stands once first.
    fn parents(&self, parents: &[FoldKey]) -> Vec<RowKey> {
        let above = self.above();
        let mut said: Vec<RowKey> = if self.once {
            vec![self.root()]
        } else {
            Vec::new()
        };
        for (at, key) in parents.iter().enumerate() {
            said.push(self.key(above + at, key, &parents[..at]));
        }
        said
    }

    /// A row's holes in the mount's terms: each of its level's, from what
    /// the fold aggregated or, for a key field, from the key. Nothing of
    /// a level the chain shares.
    fn holes(
        &self,
        depth: usize,
        own: &FoldKey,
        parents: &[FoldKey],
        folded: &std::collections::BTreeMap<String, Option<Value>>,
        only_changed: bool,
    ) -> Result<Holes, LowerError> {
        let mut holes = Holes::new();
        if depth < self.shared {
            return Ok(holes);
        }
        for hole in &self.levels[depth].holes {
            match folded.get(&column(&hole.field)) {
                Some(value) => {
                    holes.insert(hole.field.clone(), self.one(&hole.field, value.as_ref())?);
                }
                None if !only_changed => {
                    holes.insert(hole.field.clone(), Self::keyed(&hole.field, own, parents));
                }
                None => {}
            }
        }
        Ok(holes)
    }

    /// The one value a hole's distinct values are: none for none, and a
    /// row that holds several refused.
    fn one(&self, hole: &str, values: Option<&Value>) -> Result<Option<Value>, LowerError> {
        let Some(values) = values else {
            return Ok(None);
        };
        let items = crate::data::items(values)
            .ok()
            .flatten()
            .ok_or_else(|| LowerError::Held(format!("?{hole} is folded to {values:?}, no list")))?;
        match items.as_slice() {
            [] => Ok(None),
            [one] => Ok(Some(one.clone())),
            several => Err(LowerError::Undetermined {
                view: self.view.clone(),
                hole: hole.to_string(),
                count: several.len(),
            }),
        }
    }

    /// A row of the level at `depth` under `parents`, with the rows below
    /// it, in the mount's terms.
    fn row(&self, depth: usize, parents: &[FoldKey], row: &Folded) -> Result<LevelRow, LowerError> {
        let mut path = parents.to_vec();
        path.push(row.key.clone());
        Ok(LevelRow {
            key: self.key(depth, &row.key, parents),
            holes: self.holes(depth, &row.key, parents, &row.holes, false)?,
            children: row
                .children
                .iter()
                .map(|child| self.row(depth + 1, &path, child))
                .collect::<Result<_, _>>()?,
        })
    }

    /// One change of the fold in the mount's terms, onto `said`.
    fn change(&self, change: &Changed, said: &mut Vec<LevelChange>) -> Result<(), LowerError> {
        let above = self.above();
        match change {
            Changed::Changed {
                parents,
                key,
                holes,
            } => {
                let depth = above + parents.len();
                if depth < self.shared {
                    return Ok(());
                }
                said.push(LevelChange::Changed {
                    parents: self.parents(parents),
                    key: self.key(depth, key, parents),
                    holes: self.holes(depth, key, parents, holes, true)?,
                });
            }
            Changed::Asserted { parents, row } => {
                self.asserted(above + parents.len(), parents, row, said)?;
            }
            Changed::Retracted { parents, key } => {
                let depth = above + parents.len();
                if depth >= self.shared {
                    said.push(LevelChange::Retracted {
                        parents: self.parents(parents),
                        key: self.key(depth, key, parents),
                    });
                    return Ok(());
                }
                // A row of a shared level went: each of the chain's own
                // rows under it went with it.
                let mut path = parents.clone();
                path.push(key.clone());
                let node = self.held.as_ref().and_then(|held| {
                    let mut at = held.rows().get(&path[0])?;
                    for key in &path[1..] {
                        at = at.children.get(key)?;
                    }
                    Some(at)
                });
                if let Some(node) = node {
                    self.retracted(depth + 1, &path, node, said);
                }
            }
        }
        Ok(())
    }

    /// A row that came at `depth`: itself where the chain owns it, else
    /// each of its own rows under it.
    fn asserted(
        &self,
        depth: usize,
        parents: &[FoldKey],
        row: &Folded,
        said: &mut Vec<LevelChange>,
    ) -> Result<(), LowerError> {
        if depth >= self.shared {
            said.push(LevelChange::Asserted {
                parents: self.parents(parents),
                row: self.row(depth, parents, row)?,
            });
            return Ok(());
        }
        let mut path = parents.to_vec();
        path.push(row.key.clone());
        for child in &row.children {
            self.asserted(depth + 1, &path, child, said)?;
        }
        Ok(())
    }

    /// The rows the chain owns under a row of a shared level that went,
    /// each retracted.
    fn retracted(
        &self,
        depth: usize,
        parents: &[FoldKey],
        node: &LevelNode,
        said: &mut Vec<LevelChange>,
    ) {
        for (key, child) in &node.children {
            if depth >= self.shared {
                said.push(LevelChange::Retracted {
                    parents: self.parents(parents),
                    key: self.key(depth, key, parents),
                });
            } else {
                let mut path = parents.to_vec();
                path.push(key.clone());
                self.retracted(depth + 1, &path, child, said);
            }
        }
    }
}
