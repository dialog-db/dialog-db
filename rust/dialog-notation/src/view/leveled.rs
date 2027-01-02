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
use dialog_query::query::Deep;
use dialog_query::query::PremiseQuery;
use dialog_repository::{
    LevelBroadcast, LevelChange as Changed, LevelNode, LevelReplica, LevelRow as Folded,
    LevelSnapshot as Folding, LevelSubscription, RowKey as FoldKey,
};
use futures_util::stream::{self, StreamExt as _};

use super::lower::{Level, LowerError, Lowered, Nested, column, gathered, nest};
use super::mount::{
    Broadcast, Chain, Frame, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, RowKey,
};
use crate::live::{Live, LiveError, Reader};

/// How many of a view's chains are polled at once: a page may hold any
/// number of lists that share nothing.
pub(crate) const CHAINS_AT_ONCE: usize = 16;

/// A level subscription of a chain's nested fold: one level, or a level
/// over the levels below it, to any depth.
enum Standing {
    One(Box<LevelSubscription<PremiseQuery, PremiseQuery>>),
    Deep(Box<LevelSubscription<PremiseQuery, Deep<PremiseQuery>>>),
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
            Standing::Deep($subscription) => $then,
        }
    };
}

/// One chain kept.
struct Kept {
    /// The chain's levels from the root down, the root that stands once
    /// among them.
    levels: Vec<Level>,
    /// How many of its leading levels are its parent chain's.
    shared: usize,
    /// Whether its root stands once, above the fold.
    once: bool,
    /// Its level subscription; `None` for a chain that is its root
    /// alone, standing once, which reads nothing and never changes.
    standing: Option<Standing>,
    /// Whether the root alone has been said, for a chain of no level.
    said: bool,
    /// Whether it has said something in a round that has not ended.
    saying: bool,
    /// What the chain holds, where it shares levels: what a row of a
    /// shared level that goes had under it.
    held: Option<LevelReplica>,
}

/// A view's chains, each kept by a level subscription.
pub struct Leveled {
    chains: Vec<Chain>,
    kept: Vec<Kept>,
    /// What the chains said and no poll returned yet. Where one chain of a
    /// poll fails, what the others said waits here for the next poll that
    /// does not fail: no chain says a change twice.
    untold: Frame,
    /// Whether a poll was dropped after a chain had said something: it may
    /// have ended before that reached `untold`, so the next frame is every
    /// chain's snapshot.
    lost: bool,
    /// The fold rules its levels read, held on the overlay while it is
    /// kept ([`Shaped::laid`](super::shape::Shaped::laid)).
    _lease: Option<crate::live::Lease>,
}

impl Leveled {
    /// The chains `lowered` names, each kept over `live`, its branch or
    /// the stack over it, whose layers each level reads: what a shape's
    /// levels ([`Shaped`](super::shape::Shaped)) are kept by. The check
    /// determined every hole of a shape's rows but those a level names as
    /// its `least` ([`Kept::one`]).
    pub(crate) fn over(live: &Live, view: &str, lowered: Vec<Lowered>) -> Result<Self, LiveError> {
        let mut chains = Vec::new();
        let mut kept = Vec::new();
        for Lowered {
            line,
            once,
            queries,
        } in lowered
        {
            let folded = &line.levels[usize::from(once)..];
            // A root that stands once with no level under it reads
            // nothing: it is its constant value, said once.
            let standing = match folded.is_empty() && once {
                true => None,
                false => Some(match nest(view, folded, &queries)? {
                    Nested::One(fold) => Standing::One(Box::new(levels!(live, fold))),
                    Nested::Deep(fold) => Standing::Deep(Box::new(levels!(live, fold))),
                }),
            };
            kept.push(Kept {
                shared: line.chain.shared,
                levels: line.levels,
                once,
                standing,
                said: false,
                saying: false,
                held: None,
            });
            chains.push(line.chain);
        }
        Ok(Self {
            chains,
            kept,
            untold: Frame::new(),
            lost: false,
            _lease: None,
        })
    }

    /// It, holding `lease`'s rules on the overlay for as long as it is
    /// kept.
    pub(crate) fn holding(mut self, lease: crate::live::Lease) -> Self {
        self._lease = Some(lease);
        self
    }

    /// The chains, as [`Mount::new`](super::mount::Mount::new) takes them.
    pub fn chains(&self) -> &[Chain] {
        &self.chains
    }

    /// What changed since the last poll, as one frame: every chain's
    /// snapshot the first time, then a batch of each chain that changed.
    pub async fn poll<E: Reader>(&mut self, env: &E) -> Result<Frame, LiveError> {
        self.poll_at_once(env, CHAINS_AT_ONCE).await
    }

    /// [`poll`](Self::poll), `at_once` chains side by side.
    pub(crate) async fn poll_at_once<E: Reader>(
        &mut self,
        env: &E,
        at_once: usize,
    ) -> Result<Frame, LiveError> {
        self.frame(env, at_once, async |_| {}).await
    }

    /// [`poll`](Self::poll) one chain at a time, running `between` after
    /// each is polled and before the next is: for the tests, to land a
    /// commit between two chains' polls.
    pub async fn poll_between<E: Reader>(
        &mut self,
        env: &E,
        between: impl AsyncFnMut(usize),
    ) -> Result<Frame, LiveError> {
        self.frame(env, 1, between).await
    }

    /// What changed since the last poll, `at_once` chains polled side by
    /// side, and `between` run after each, in their order.
    ///
    /// A frame is one state of what the chains read. Every chain's stamp
    /// is taken before a round and after it, and a round whose stamps
    /// moved is followed by another, its broadcasts kept, until one
    /// begins and ends with every chain's stamp where it was. A stamp is
    /// where what a chain reads stands now, not what it last read, so a
    /// commit that lands anywhere in a round moves the stamps after it.
    ///
    /// A chain that cannot be polled fails the frame once every chain of
    /// the round has been: none is stopped halfway through its poll. What
    /// the others said is returned by the next frame that does not fail.
    ///
    /// A round dropped before it ends loses what a chain said that waited
    /// for another's turn, or for the rest of its own.
    async fn frame<E: Reader>(
        &mut self,
        env: &E,
        at_once: usize,
        mut between: impl AsyncFnMut(usize),
    ) -> Result<Frame, LiveError> {
        loop {
            // No round ends with one still saying: this one was dropped.
            self.lost |= self.kept.iter().any(|kept| kept.saying);
            let before = self.stamps();
            let mut polls = Vec::with_capacity(self.kept.len());
            for (kept, chain) in self.kept.iter_mut().zip(&self.chains) {
                polls.push(Box::pin(kept.poll(&chain.id, env)));
            }
            let mut polls = stream::iter(polls).buffered(at_once).enumerate();
            let mut refused = None;
            while let Some((index, polled)) = polls.next().await {
                match polled {
                    Ok(broadcast) => self.untold.extend(broadcast),
                    Err(error) => {
                        refused.get_or_insert(error);
                    }
                }
                between(index).await;
            }
            drop(polls);
            for kept in &mut self.kept {
                kept.saying = false;
            }
            if let Some(error) = refused {
                return Err(error);
            }
            if self.stamps() == before {
                if self.lost {
                    let whole = self.snapshot()?;
                    self.lost = false;
                    self.untold.clear();
                    return Ok(whole);
                }
                return Ok(std::mem::take(&mut self.untold));
            }
        }
    }

    /// What the rows its chains hold left out, each once: what the
    /// evaluations that gave them, the first frame's and each update's,
    /// reported. Nothing is evaluated again to say it, and a rule left
    /// out that is gone since a chain evaluated afresh is not said.
    pub fn left_out(&self) -> Vec<crate::store::LeftOut> {
        let mut entries = Vec::new();
        for kept in &self.kept {
            if let Some(standing) = &kept.standing {
                for entry in each!(standing, s => s.left_out()) {
                    if !entries.contains(&entry) {
                        entries.push(entry);
                    }
                }
            }
        }
        crate::store::left_out_of(entries)
    }

    /// Where what each chain reads stands now.
    fn stamps(&self) -> Vec<dialog_repository::ReadStamp> {
        self.kept
            .iter()
            .filter_map(|kept| kept.standing.as_ref())
            .map(|standing| each!(standing, s => s.stamp()))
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
            .map(|kept| match &kept.standing {
                Some(standing) => each!(standing, s => s.counts()),
                None => Vec::new(),
            })
            .collect()
    }

    /// Every chain as the producer holds it, each a snapshot: what a
    /// receiver that holds nothing, or is out of date, is sent.
    ///
    /// After a poll that failed it may be ahead of what was said: it holds
    /// what the next frame tells the receivers that were there before. A
    /// mount given it refuses that frame, by its generation, and is sent a
    /// snapshot again as any that refuses one is.
    pub fn snapshot(&self) -> Result<Frame, LiveError> {
        self.kept
            .iter()
            .zip(&self.chains)
            .map(|(kept, chain)| {
                let Some(standing) = &kept.standing else {
                    return Ok(Broadcast::Snapshot(kept.alone(&chain.id)));
                };
                let state = each!(standing, s => s.state())?;
                Ok(Broadcast::Snapshot(kept.snapshot(&chain.id, &state)?))
            })
            .collect()
    }
}

impl Kept {
    /// What the chain, `chain` by its id, says since its last poll.
    async fn poll<E: Reader>(
        &mut self,
        chain: &str,
        env: &E,
    ) -> Result<Option<Broadcast>, LiveError> {
        match &mut self.standing {
            Some(standing) => match each!(standing, s => s.poll(env).await)? {
                Some(broadcast) => {
                    self.saying = true;
                    self.said(chain, broadcast).map(Some)
                }
                None => Ok(None),
            },
            None if !self.said => {
                self.said = true;
                self.saying = true;
                Ok(Some(Broadcast::Snapshot(self.alone(chain))))
            }
            None => Ok(None),
        }
    }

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

    /// The snapshot of a chain that is its root alone: the root's row,
    /// with nothing under it.
    fn alone(&self, chain: &str) -> LevelSnapshot {
        LevelSnapshot {
            chain: chain.to_string(),
            generation: 0,
            lineage: None,
            rows: vec![LevelRow {
                key: self.root(),
                holes: Holes::new(),
                children: Vec::new(),
            }],
        }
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
            match folded.get(&gathered(depth - self.above(), &hole.field)) {
                Some(value) => {
                    let least = self.levels[depth].least.contains(&hole.field);
                    holes.insert(
                        hole.field.clone(),
                        self.one(&hole.field, value.as_ref(), least)?,
                    );
                }
                None if !only_changed => {
                    holes.insert(hole.field.clone(), Self::keyed(&hole.field, own, parents));
                }
                None => {}
            }
        }
        Ok(holes)
    }

    /// The one value a hole's distinct values are: none for none, and of
    /// several the one [`chosen`] gives. One of a level's `least` may hold
    /// several: a member under two keys of one collection stands once, at
    /// its least key, on every replica alike.
    ///
    /// Under a shape the check determines every other hole from the row's
    /// identity by what the engine elects (a cardinality-one read, a
    /// formula of determined inputs, an equality), so the fold holds one
    /// value, the one a select reads: what two replicas wrote to a
    /// cardinality-one claim is elected before it is folded. Where data
    /// still gives several (a claim of the same attribute another session
    /// or a peer declared otherwise), the hole shows the one the engine's
    /// election at equal standing elects, the same on every replica: data
    /// never fails a subscription, nor panics one.
    fn one(
        &self,
        hole: &str,
        values: Option<&Value>,
        least: bool,
    ) -> Result<Option<Value>, LowerError> {
        let Some(values) = values else {
            return Ok(None);
        };
        let items = crate::data::items(values)
            .ok()
            .flatten()
            .ok_or_else(|| LowerError::Held(format!("?{hole} is folded to {values:?}, no list")))?;
        Ok(chosen(hole, items, !least))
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

/// The one value of `items`, the distinct values a hole holds. For a hole
/// the check `determined`, the engine's election at equal standing: the
/// greatest [`Value::tiebreak`], as a cardinality-one read elects between
/// two claims no version separates. The fold carries no standing, so this
/// is that election's tie-break, the same on every replica. For any
/// other hole, the least, as the mount orders values: a member under two
/// keys of one collection stands at its least key.
fn chosen(hole: &str, items: Vec<Value>, determined: bool) -> Option<Value> {
    if determined {
        return items.into_iter().max_by_key(Value::tiebreak);
    }
    items
        .into_iter()
        .min_by_key(|value| RowKey::new([(hole, Some(value.clone()))]))
}

#[cfg(test)]
mod tests {
    use super::chosen;
    use dialog_corpus::Value;

    /// A determined hole that holds several values shows the one the
    /// engine's election at equal standing elects, the greatest tie-break,
    /// whatever order they come in; any other shows the least.
    #[test]
    fn it_shows_what_the_election_elects_in_a_determined_hole() {
        let values = vec![
            Value::String("Milk".into()),
            Value::String("Tea".into()),
            Value::String("Coffee".into()),
        ];
        let elected = values.iter().max_by_key(|value| value.tiebreak()).cloned();
        let mut reversed = values.clone();
        reversed.reverse();
        assert_eq!(chosen("t", values.clone(), true), elected);
        assert_eq!(chosen("t", reversed, true), elected);
        assert_eq!(
            chosen("t", values, false),
            Some(Value::String("Coffee".into()))
        );
    }
}
