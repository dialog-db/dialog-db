//! Succession of a claim under cardinality one, settled at commit and
//! in a transaction's own reads.
//!
//! A write through an attribute of cardinality one succeeds the newest
//! claim the layer it writes to stores for the cell, whoever makes the
//! write, whatever other layers hold and whatever rules derive (decided
//! 2026-12-24, #1283; before, it succeeded what a read returned, which a
//! rule or another layer may have offered). Older claims the cell holds
//! besides stay. That is a transactional guarantee: a write observes the
//! line and the writes before it in its own transaction, in order. A
//! write under cardinality many asserts and succeeds nothing. An
//! inductive rule's head observes the round view it fired on.
//!
//! The settlement runs here, over the transaction's ordered log: each
//! write is replayed in order over the claims the layer it writes holds
//! for its cell; a succession retracts the newest of them and adds its
//! value. What rules derive and what another layer holds decide one
//! thing: whether a write of the value the newest claim holds already is
//! a change. It is none where a read
//! returns that claim, and writes nothing; where a read returns a derived
//! value or another layer's, the claim is asserted again and becomes the
//! newest. At commit a write is left to the tree,
//! which elects among the cell's stored claims in the descent that
//! writes the value ([`dialog_corpus::Instruction::Assert`] under
//! [`Cardinality::One`]); the settlement here is for a write the tree did
//! nothing for, where rules derive its relation, for what a rule the
//! commit fires reads, whose candidates the tree cannot see, and for a
//! transaction's own reads. What a cell's writes settle to is squashed
//! as one commit's writes are: an assertion a later retraction cancels
//! leaves only the retraction, so a claim that lived only inside the
//! transaction leaves no tombstone. The same settlement runs for a
//! transaction's own reads, so a read over the transaction sees what
//! the commit will leave.

use super::batch::beside;
use super::induce::held::{HeldClaims, Mixed};
use super::retractions::{Replaced, RetractionOutcome};
use crate::placement::{is_channel, is_session};
use crate::repository::CellSettlement;
use crate::repository::branch::session::{Composite, Erased, QueryEnv};
use crate::repository::staged::squash;
use crate::rules::{derived_relation, derives_attr, derives_selector, reads_attr};
use crate::{CommitError, Ephemeral, Staged, memory_layer};
use dialog_capability::{Provider, Resume};
use dialog_corpus::history::{Edition, Origin};
use dialog_corpus::{
    Change, Changes, Contender, DialogCorpusError, Entity, Fact, FactView, HeldValues, Instruction,
    Relation as CorpusRelation, Select, Selector, Settled, Value, ValueDataType, Written,
};
use dialog_query::Application as _;
use dialog_query::attribute::{AttributeDescriptor, Keyed, Relation, The};
use dialog_query::concept::query::ConceptRules;
use dialog_query::query::Output as _;
use dialog_query::rule::statement::Reach;
use dialog_query::source::SelectRules;
use dialog_query::types::Any;
use dialog_query::{
    Binding, Cardinality, ConceptDescriptor, ConceptFieldDescriptor, ConceptQuery, EvaluationError,
    Match, Parameters, Standing, Term,
};
use futures_util::future::{Either, join, select, try_join, try_join_all};
use futures_util::{FutureExt as _, StreamExt as _, TryStreamExt, stream};
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::future::{pending, ready};
use std::mem::take;
use std::pin::pin;
use std::slice::from_ref;
use std::sync::Arc;

/// The rules set aside in settling a write, each with why.
pub(crate) type Aside = Vec<(Entity, String)>;

/// Settle a transaction's writes for its commit against `sources`,
/// read with `overlay`. A write under cardinality one succeeds the
/// newest claim of the primary. Where no rule is involved and the session
/// overlay holds none of the cells, the tree sees every candidate: the
/// batch passes through as written, and the tree elects in the descent
/// that lands each write, in the order every election shares. Otherwise
/// the [`ReadSettlement`] a read of the transaction keeps settles every
/// write, over the line and the writes before it, in the order the
/// transaction made them, so the commit applies what the transaction
/// read.
///
/// Answers beside the settled writes the rules set aside, each with why:
/// one that raises an error where a write is settled against what it
/// concludes stops no write, which lands (see [`Concluded`]).
#[tracing::instrument(skip_all, name = "settle")]
pub(crate) async fn settle<'a>(
    composite: Composite,
    overlay: Ephemeral,
    staged: &'a Staged,
    env: &'a Erased<'a>,
) -> Result<(Changes, Aside, Option<Deferred<'a>>), CommitError> {
    if !staged.has_successions() {
        return Ok((staged.export(), Vec::new(), None));
    }

    // A commit leaves a cell to the tree unless the tree cannot see
    // every candidate the read elects among: a rule derives the
    // relation (one the line knows, or one this transaction installs,
    // which the line cannot know yet and the settlement below reads
    // through the writes before each succession), or the session
    // overlay holds the cell.
    if !staged.holds_rules() {
        let unseen = staged
            .log()
            .iter()
            .any(|(the, of, change)| change.elects() && overlay_holds(&composite, the, of));
        if !unseen {
            let deferred = Deferred {
                composite,
                overlay,
                staged,
                env,
                open: true,
            };
            return Ok((staged.export(), Vec::new(), Some(deferred)));
        }
    }
    let (cells, aside) = settle_whole(&composite, &overlay, staged, env).await?;
    // The settled cells replace the writes the export passes through.
    let mut settled = staged.export();
    replace(&mut settled, cells);
    Ok((settled, aside, None))
}

/// What a cell's writes settled to.
type SettledCells = Vec<((CorpusRelation, Entity), Vec<Change>)>;

/// Put what `cells` settled to in place of their writes in `changes`.
pub(crate) fn replace(changes: &mut Changes, cells: SettledCells) {
    for ((the, of), settled) in cells {
        changes.take_cell(&the, &of);
        changes.put_cell(the, of, settled);
    }
}

/// Every cell of `staged` some write under one wrote, settled over the line
/// and the writes before each, and the rules set aside.
async fn settle_whole(
    composite: &Composite,
    overlay: &Ephemeral,
    staged: &Staged,
    env: &Erased<'_>,
) -> Result<(SettledCells, Aside), CommitError> {
    let line = QueryEnv::over(composite.clone(), overlay.clone(), env);
    // Some write needs the transactor: the settlement a read of the
    // transaction keeps, advanced over the whole log. A read under the
    // same observation of the lines has settled a prefix of it already.
    let observed = line.observation();
    let mut settlement = staged
        .take_settlement(&observed)
        .unwrap_or_else(|| ReadSettlement::new(line.pending_edition()));
    settlement
        .advance(composite, overlay, staged, None, env)
        .await?;
    let cells = settlement
        .cells
        .iter()
        .map(|(key, cell)| (key.clone(), cell.clone().squashed()))
        .collect();
    let aside = settlement.aside.clone();
    staged.put_settlement(&observed, settlement);
    Ok((cells, aside))
}

/// The writes of a commit left to the tree: a write under one replaces the
/// newest value stored, which the tree finds as it lands it. What a read
/// answers matters to one alone that writes the value stored already, which
/// is a change where a rule concludes another over it.
///
/// So no rule is looked up for a write until the tree says it did nothing
/// for it ([`judge`](Self::judge)), or a rule the commit fires reads what
/// the writes leave ([`settle`](Self::settle)).
pub(crate) struct Deferred<'a> {
    composite: Composite,
    overlay: Ephemeral,
    staged: &'a Staged,
    env: &'a Erased<'a>,
    /// Whether the writes are still the tree's to settle.
    open: bool,
}

/// How many cells are read at once ahead of the work that needs them.
const AHEAD: usize = 64;

/// `cells` in the order to read them ahead in: as they sort, but each
/// [`AHEAD`] of them spread over all there are. Cells that sort together
/// share a block, so the first that are read reach as many blocks as they
/// can, and which those are is no matter of chance or of the order the cells
/// were written in.
fn spread<T: Ord>(cells: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut cells: Vec<T> = cells.into_iter().collect();
    cells.sort();
    let apart = cells.len().div_ceil(AHEAD).max(1);
    let mut placed: Vec<(usize, T)> = cells.into_iter().enumerate().collect();
    placed.sort_by_key(|(at, _)| at % apart);
    placed.into_iter().map(|(_, cell)| cell).collect()
}

/// Read what a commit of `staged` that leaves its writes to the tree is going
/// to need: the cell of each write, and of one under cardinality one the rules
/// that conclude its relation, and what they conclude where the write says what
/// is stored already.
///
/// The rows of a rule or an effect it saves are such cells: whether an effect
/// was held already, which its own rows say, decides whether it fires over
/// what stands.
///
/// Whether a rule concludes the relation is asked beside the cell. The rules
/// themselves are read only where the write says what is stored already: no
/// other needs them, and there may be many. That keeps no commit waiting, as
/// which rules to read is known no sooner than the cell.
///
/// Whether what they read is derived is asked beside their bodies too
/// ([`derives_ahead`]): the `reads` facts of the rule index say what each rule
/// reads. And what minting a revision takes of the one before it is read beside
/// the cells ([`QueryEnv::read_parent`]), before it is known whether a write
/// lands: one that does would wait for it apart, and one that does not does not
/// wait for it.
///
/// The commit asks for these one after another, each only once it is known to
/// matter. This runs beside it, so that over a remote they arrive while it
/// waits for something else. It answers nothing: what it reads is held for
/// the commit, and what fails here fails there, if the commit asks for it.
pub(crate) fn look_ahead<'a>(
    composite: Composite,
    overlay: Ephemeral,
    staged: &'a Staged,
    parent: Option<Origin>,
    env: &'a Erased<'a>,
) -> Resume<'a, ()> {
    Resume::later(async move {
        let line = QueryEnv::over(composite, overlay, env).keeping_judged();
        let edition = line.pending_edition();
        let primary = memory_layer();
        let layer = staged.layer().unwrap_or(&primary);
        let line = &line;
        let bodies = &Box::pin(bodies_read(line)).shared();
        let parent = async {
            if let Some(origin) = parent {
                line.read_parent(origin).await;
            }
        };
        let mut cells = Vec::new();
        let log = staged.log().iter().enumerate();
        for (_, _, at) in spread(log.map(|(at, (the, of, _))| (the, of, at))) {
            let (the, of, change) = &staged.log()[at];
            if !change.elects() {
                // The tree looks for the claim itself, and no rule matters.
                cells.push(Resume::later(async move {
                    claims_in(line, the, of, Some(layer)).await.ok()?;
                    Some(())
                }));
                continue;
            }
            cells.push(Resume::later(async move {
                let asks = async {
                    let claims = claims_in(line, the, of, Some(layer)).await.ok()?;
                    Some(Cell::over(claims).asks(change, edition))
                };
                // The rules first, so that it is known here where none derive the
                // relation and that is held already.
                let (derives, asks) = join(rules_derive(line, the), asks).await;
                if !(asks? && derives.ok()?) {
                    return None;
                }
                let derived = Derives::default().at(line, the).await.ok()?;
                let reads: Vec<ConceptQuery> = derived_reads(the, of, derived).collect();
                let mut ahead = Box::pin(derives_ahead(line, the, bodies.clone())).fuse();
                // Asked first: where the rules are held nothing is read.
                beside(
                    pin!(try_join_all(reads.iter().map(|read| rules_of(line, read)))),
                    &mut ahead,
                )
                .await
                .ok()?;
                let _ = derived_candidates(line, the, of, derived).await;
                Some(())
            }));
        }
        let cells = stream::iter(cells)
            .buffer_unordered(AHEAD)
            .for_each(|_| ready(()));
        join(cells, parent).await;
    })
}

/// What the writes of `staged` settle to, once a block is asked of a remote,
/// where each writes the value stored already and is no change over what the
/// rules conclude either. It never answers for others, nor where a read fails:
/// the commit goes on as if it had not been asked.
///
/// A commit that writes nothing waits for its cells alone then, and not for the
/// index of what rules watch, which it asks for beside them. Where no rule
/// concludes a relation written this does not answer: an effect on it fires for
/// such a write (dialog-db/dialog-db#1439).
pub(crate) fn unchanged<'a>(
    composite: Composite,
    overlay: Ephemeral,
    staged: &'a Staged,
    env: &'a Erased<'a>,
) -> Resume<'a, (SettledCells, Aside)> {
    Resume::later(async move {
        let line = QueryEnv::over(composite.clone(), overlay.clone(), env).keeping_judged();
        line.routes().asked().await;
        match settled_to_nothing(&line, &composite, &overlay, staged, env).await {
            Some(settled) => settled,
            None => pending().await,
        }
    })
}

/// Whether what the rules conclude decides if `change` is one: it writes the
/// value `layer` holds already, of a relation a rule concludes.
async fn asks_rules(
    line: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
    change: &Change,
    layer: &Entity,
    edition: Edition,
) -> Option<()> {
    let claims = claims_in(line, the, of, Some(layer)).await.ok()?;
    let asks = Cell::over(claims).asks(change, edition);
    (asks && rules_derive(line, the).await.ok()?).then_some(())
}

async fn settled_to_nothing(
    line: &QueryEnv<'_>,
    composite: &Composite,
    overlay: &Ephemeral,
    staged: &Staged,
    env: &Erased<'_>,
) -> Option<(SettledCells, Aside)> {
    let edition = line.pending_edition();
    let primary = memory_layer();
    let layer = staged.layer().unwrap_or(&primary);
    let log = staged.log();
    if log.iter().any(|(_, _, change)| !change.elects()) {
        return None;
    }
    let asked: Vec<_> = log
        .iter()
        .map(|(the, of, change)| asks_rules(line, the, of, change, layer, edition))
        .collect();
    let mut asked = stream::iter(asked).buffer_unordered(AHEAD);
    while let Some(asks) = asked.next().await {
        asks?;
    }
    let (cells, aside) = settle_whole(composite, overlay, staged, env).await.ok()?;
    let nothing = cells.iter().all(|(_, changes)| changes.is_empty());
    nothing.then_some((cells, aside))
}

/// Read `cells` in every layer once a block is asked of a remote, for work
/// beside it that reads them one after the other. That work reads what is
/// held here once; what is not arrives together. It answers nothing, and what
/// fails here fails there.
pub(crate) fn cells_ahead<'v>(
    view: &'v QueryEnv<'_>,
    cells: HashSet<(CorpusRelation, Entity)>,
) -> Resume<'v, ()> {
    let asked = view.routes().asked();
    let mut reads = Vec::with_capacity(cells.len());
    for (the, of) in spread(cells) {
        reads.push(Resume::later(async move {
            let _ = claims_of(view, &the, &of).await;
        }));
    }
    Resume::later(async move {
        asked.await;
        stream::iter(reads)
            .buffer_unordered(AHEAD)
            .collect::<()>()
            .await;
    })
}

/// What the body of each rule reads, by rule.
type Bodies = Arc<HashMap<Entity, Vec<Entity>>>;

/// The `reads` facts of the rules `view` knows. A commit scans them already,
/// for the rules its writes trigger.
async fn bodies_read(view: &QueryEnv<'_>) -> Option<Bodies> {
    let selector = Selector::new().the(reads_attr());
    let mut rows = Provider::<Select<'_>>::execute(view, selector).await.ok()?;
    let mut bodies: HashMap<Entity, Vec<Entity>> = HashMap::new();
    while let Some(row) = rows.try_next().await.ok()? {
        if let Ok(claim) = row.to_owned()
            && let Value::Entity(on) = claim.is
        {
            bodies.entry(claim.of).or_default().push(on);
        }
    }
    Some(Arc::new(bodies))
}

/// Ask of all that the rules deriving `the` read whether some rule derives it,
/// and the same of those rules in turn, by `bodies` and the rule index alone.
/// The rules themselves ask this once their bodies are read; the answers are
/// held for them.
async fn derives_ahead(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    bodies: impl Future<Output = Option<Bodies>>,
) -> Option<()> {
    let bodies = bodies.await?;
    let filed = |the: &CorpusRelation| {
        let keys = Keys::of(the);
        keys.own.into_iter().chain(keys.entries)
    };
    let mut asked: HashSet<Entity> = filed(the).collect();
    let mut derived: Vec<Entity> = asked.iter().cloned().collect();
    while !derived.is_empty() {
        let rules = try_join_all(derived.iter().map(|on| async move {
            Provider::<Select<'_>>::execute(view, derives_selector(on))
                .await?
                .try_collect::<Vec<_>>()
                .await
        }))
        .await
        .ok()?;
        let read: Vec<Entity> = rules
            .iter()
            .flatten()
            .filter_map(|row| bodies.get(&row.to_owned().ok()?.of))
            .flatten()
            .filter_map(|on| derived_relation(on)?.parse::<CorpusRelation>().ok())
            .flat_map(|the| filed(&the))
            .filter(|on| asked.insert(on.clone()))
            .collect();
        let known = read.into_iter().map(|on| async move {
            let on = Some(on);
            Ok::<_, CommitError>(rules_under(view, &on).await?.then_some(on).flatten())
        });
        derived = try_join_all(known)
            .await
            .ok()?
            .into_iter()
            .flatten()
            .collect();
    }
    Some(())
}

impl Deferred<'_> {
    pub(crate) fn is_open(&self) -> bool {
        self.open
    }

    /// The writes were settled apart ([`unchanged`]).
    pub(crate) fn close(&mut self) {
        self.open = false;
    }

    /// Settle every write now, where a rule concludes some relation written.
    /// Answers nothing where none does: the writes stand as they are. Where
    /// this fails they are still the tree's to settle.
    pub(crate) async fn settle(&mut self) -> Result<Option<(SettledCells, Aside)>, CommitError> {
        let env = self.env;
        let line = QueryEnv::over(self.composite.clone(), self.overlay.clone(), env);
        let mut asked: Vec<&CorpusRelation> = Vec::new();
        for (the, _, change) in self.staged.log() {
            if !change.elects() || asked.contains(&the) {
                continue;
            }
            asked.push(the);
            if rules_derive(&line, the).await? {
                let settled = settle_whole(&self.composite, &self.overlay, self.staged, env);
                let settled = settled.await?;
                self.open = false;
                return Ok(Some(settled));
            }
        }
        self.open = false;
        Ok(None)
    }

    /// Of `unchanged`, the writes the tree did nothing for, those to land
    /// after all, as a rule concludes another value over the one stored; and
    /// the rules set aside in finding out.
    pub(crate) async fn judge(
        &self,
        unchanged: Vec<Fact>,
    ) -> Result<(Vec<Instruction>, Aside), CommitError> {
        let env = self.env;
        let line = QueryEnv::over(self.composite.clone(), self.overlay.clone(), env);
        let mut derived: HashMap<CorpusRelation, bool> = HashMap::new();
        let mut asked = Vec::new();
        for fact in unchanged {
            let known = match derived.get(&fact.the) {
                Some(known) => *known,
                None => {
                    let known = rules_derive(&line, &fact.the).await?;
                    derived.insert(fact.the.clone(), known);
                    known
                }
            };
            if known {
                asked.push(fact);
            }
        }
        if asked.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let cells: HashSet<(CorpusRelation, Entity)> = asked
            .iter()
            .map(|fact| (fact.the.clone(), fact.of.clone()))
            .collect();
        // The settlement reads one cell after the other: where there are
        // several, the rules they all need are asked for together first.
        if cells.len() > 1 {
            let line = &line;
            let rules = spread(&cells).into_iter().map(|(the, of)| {
                Resume::later(async move {
                    let derived = Derives::default().at(line, the).await?;
                    let reads: Vec<ConceptQuery> = derived_reads(the, of, derived).collect();
                    try_join_all(reads.iter().map(|read| rules_of(line, read))).await
                })
            });
            // What fails here fails the settlement that needs it.
            stream::iter(rules.collect::<Vec<_>>())
                .buffer_unordered(AHEAD)
                .for_each(|_| ready(()))
                .await;
        }
        let mut settlement = ReadSettlement::new(line.pending_edition());
        settlement
            .advance(
                &self.composite,
                &self.overlay,
                self.staged,
                Some(&cells),
                env,
            )
            .await?;
        // What each cell settles to, over what the tree made of its other
        // writes: a value it is settled to retract, and the value the tree did
        // nothing for, or the claim asserted again in its place (a 4.369 for
        // the `decimal:2` 4.36). A retraction the tree made already does
        // nothing.
        let mut landing = Vec::new();
        for Fact { the, of, .. } in &asked {
            // Once a cell, in the order they were written.
            let Some(cell) = settlement.cells.remove(&(the.clone(), of.clone())) else {
                continue;
            };
            let renewed = cell.renewed.clone();
            for change in cell.squashed() {
                let is = change.value().clone();
                let fact = Fact {
                    the: the.clone(),
                    of: of.clone(),
                    is,
                };
                match change {
                    Change::Retract(_) | Change::RetractThrough(..) => {
                        landing.push(Instruction::Retract(fact));
                    }
                    Change::Assert(..) | Change::AssertThrough(..)
                        if asked.contains(&fact) || renewed.contains(&fact.is) =>
                    {
                        landing.push(Instruction::Assert(fact, Cardinality::Many));
                    }
                    Change::Assert(..) | Change::AssertThrough(..) => {}
                }
            }
        }
        Ok((landing, settlement.aside))
    }
}

/// A transaction's writes settled in the order it made them, as far as
/// [`upto`](Self::upto): what the commit applies, and what a read of
/// the transaction sees. Each write under cardinality one elects
/// among the cell's claims as the line and the writes before it leave
/// them, and among the candidates rules derive through the line and
/// the writes before it, already settled. A write under many and a
/// retraction settle to themselves. One engine for the commit and for
/// reads, so a transaction reads what its commit leaves; advanced only
/// over writes it has not settled, so each write is settled once.
#[derive(Clone)]
pub(crate) struct ReadSettlement {
    /// The edition the commit will mint: what a staged write stands at.
    edition: Edition,
    /// How many of the log's writes are settled.
    upto: usize,
    /// Each cell some write under cardinality one wrote, with its
    /// claims and what its writes settled to.
    cells: HashMap<(CorpusRelation, Entity), Cell>,
    /// The settled writes, as the view later writes read the derived
    /// candidates through.
    prefix: Staged,
    /// Which relations rules derive as the settlement proceeds.
    derives: Derives,
    /// The rules a write was settled without, each with why.
    aside: Aside,
}

impl ReadSettlement {
    pub(crate) fn new(edition: Edition) -> Self {
        Self {
            edition,
            upto: 0,
            cells: HashMap::new(),
            prefix: Staged::default(),
            derives: Derives::default(),
            aside: Vec::new(),
        }
    }

    /// Settle the writes `layer` logs past [`upto`](Self::upto), against
    /// the lines read with `overlay`: of the cells `only` names, where it
    /// names any. Another's writes then settle to themselves.
    #[tracing::instrument(skip_all, name = "settle_cell")]
    pub(crate) async fn advance(
        &mut self,
        composite: &Composite,
        overlay: &Ephemeral,
        layer: &Staged,
        only: Option<&HashSet<(CorpusRelation, Entity)>>,
        env: &Erased<'_>,
    ) -> Result<(), CommitError> {
        let log = layer.log();
        if self.upto >= log.len() {
            return Ok(());
        }
        let line = QueryEnv::over(composite.clone(), overlay.clone(), env);
        // A write lands in the layer it names, or in the primary, and
        // succeeds the newest of that layer's own claims: a row another
        // layer holds is no claim it succeeds.
        let primary = memory_layer();
        let within = layer.layer().filter(|layer| **layer != primary);
        // A read of the transaction settled the writes before it. Where one
        // after it adds to what they write into a cell, the cell is settled
        // for all of them at once, as if it had not been read between.
        let joins = |(the, of, change): &(CorpusRelation, Entity, Change)| {
            let cell = self.cells.get(&(the.clone(), of.clone()));
            cell.is_some_and(|cell| cell.joined_by(change))
        };
        if log[self.upto..].iter().any(joins) {
            *self = Self::new(self.edition);
        }
        // The lines and the writes settled so far, until another is.
        let mut view: Option<QueryEnv<'_>> = None;
        for index in self.upto..log.len() {
            let (the, of, change) = &log[index];
            let key = (the.clone(), of.clone());
            let fresh = !self.cells.contains_key(&key);
            if fresh && (!change.elects() || only.is_some_and(|only| !only.contains(&key))) {
                // A cell no cardinality one write has written yet: the
                // write settles to itself.
                view = None;
                self.derives.gained(the, change);
                self.prefix.apply_change(the, of, change);
                continue;
            }
            if fresh {
                // The cell's claims as the line holds them in the layer the
                // write lands in.
                let claims = claims_in(&line, the, of, Some(within.unwrap_or(&primary))).await?;
                // The cell's earlier writes, all settling to themselves,
                // replayed over its claims.
                let mut cell = Cell::over(claims);
                for (earlier_the, earlier_of, earlier) in &log[..index] {
                    if earlier_the == the && earlier_of == of {
                        let written = cell.stage(earlier, &Concluded::default(), self.edition);
                        cell.settled.extend(written);
                    }
                }
                self.cells.insert(key.clone(), cell);
            }
            let cell = self.cells.get_mut(&key).expect("cell loaded above");
            let writes = match fresh {
                true => layer.writes_of(the, of),
                false => &[],
            };
            let mut concluded = Concluded::default();
            // The first of the cell's writes asks for all of them.
            let asks = |change: &Change| cell.asks(change, self.edition);
            if asks(change) || writes.iter().any(asks) {
                let (known, prefix, view) = (&mut self.derives, &self.prefix, &mut view);
                let rules = async {
                    let derived = known.at(&line, the).await?;
                    if !(derived.own || derived.entries) {
                        return Ok(Concluded::default());
                    }
                    let view = view.get_or_insert_with(|| {
                        QueryEnv::over(composite.clone(), overlay.clone(), env)
                            .with_layers(vec![prefix.clone()])
                            .keeping_judged()
                    });
                    derived_candidates(view, the, of, derived).await
                };
                let beside = async {
                    match within {
                        None => claims_of(&line, the, of).await,
                        Some(_) => Ok(Vec::new()),
                    }
                };
                // Apart from the settling of every other write, which would
                // carry its size.
                let (rules, beside) = Box::pin(try_join(rules, beside)).await?;
                concluded = rules;
                // Within a layer the other layers' rows are not read, so
                // which candidate a rule alone offers is not known.
                if within.is_none() {
                    concluded.tell_apart(&beside, &cell.live);
                }
                concluded.candidates.extend(cell.beside(beside));
            }
            if fresh {
                cell.judge(writes, &concluded);
            }
            for raised in &concluded.raised {
                raised.set_aside(&mut self.aside);
            }
            for written in cell.stage(change, &concluded, self.edition) {
                view = None;
                self.derives.gained(the, &written);
                self.prefix.apply_change(the, of, &written);
                cell.settled.push(written);
            }
        }
        self.upto = log.len();
        Ok(())
    }

    /// How a read sees `cell` once settled: the claims hidden from the
    /// line and the store's rows alike, the line's that the writes
    /// succeeded and the store's the writes left dead; the store's rows
    /// hidden from it alone, a value the line holds a live claim of,
    /// whose row the line's is; and the line's rows hidden from it
    /// alone, a value the writes succeeded and wrote back, whose row the
    /// store's is. `None` for a cell no choosing write
    /// wrote, which reads as written.
    pub(crate) fn settlement_of(
        &self,
        key: &(CorpusRelation, Entity),
        layer: &Staged,
    ) -> Option<CellSettlement> {
        let cell = self.cells.get(key)?;
        let (the, of) = key;
        let live: Vec<&Value> = cell
            .live
            .iter()
            .filter(|candidate| candidate.claim)
            .map(|candidate| &candidate.value)
            .collect();
        let held: Vec<Value> = layer
            .scan(&Selector::new().the(the.clone()).of(of.clone()))
            .into_iter()
            .map(|fact| fact.is)
            .collect();
        let fact = |value: &Value| Fact {
            the: the.clone(),
            of: of.clone(),
            is: value.clone(),
        };
        let mut settlement = CellSettlement::default();
        for value in cell.line.iter().chain(held.iter()) {
            if !holds(&live, value)
                && !settlement
                    .succeeded
                    .iter()
                    .any(|gone| gone.is.same_number(value))
            {
                settlement.succeeded.push(fact(value));
            }
        }
        for value in &held {
            if !holds(&cell.line, value) || !holds(&live, value) {
                continue;
            }
            if holds(&cell.restaged, value) {
                let replaced = &mut settlement.replaced;
                if !replaced.iter().any(|gone| gone.is.same_number(value)) {
                    settlement.replaced.push(fact(value));
                }
            } else if !settlement
                .held
                .iter()
                .any(|kept| kept.is.same_number(value))
            {
                settlement.held.push(fact(value));
            }
        }
        for value in &cell.renewed {
            if holds(&live, value) && !holds(&held, value) {
                settlement.replaced.push(fact(value));
                settlement.renewed.push(fact(value));
            }
        }
        Some(settlement)
    }
}

/// Settle every succession `head` holds against `view`, the round view
/// an inductive rule fired on, which is what its head observed: the
/// claims the view holds, the writes before it in the round included,
/// and the candidates rules derive through it. A write the cell already
/// reads as settles to nothing, and the claim it reads is noted in
/// `held_claims` with the value written ([`HeldClaims::hold`]).
///
/// `derives` keeps which rules derive the relations written, for as long as
/// the view stands.
///
/// An error a rule raises is the caller's, as [`CommitError::Read`].
///
/// Answers the facts the writes under one assert. Each is news, though the
/// view may hold it: in another layer, or as a claim a read does not return.
pub(crate) async fn resolve_against(
    view: &QueryEnv<'_>,
    head: &mut Changes,
    held_claims: &mut HeldClaims,
    derives: &mut Derives,
) -> Result<Vec<Fact>, CommitError> {
    let mut news = Vec::new();
    let cells = head.cells_with_successions();
    if cells.is_empty() {
        return Ok(news);
    }
    let edition = view.pending_edition();
    let primary = memory_layer();
    for (the, of) in cells {
        let list = head.take_cell(&the, &of);
        let claims = claims_in(view, &the, &of, Some(&primary)).await?;
        let mut cell = Cell::over(claims);
        let mut concluded = Concluded::default();
        if list.iter().any(|change| cell.asks(change, edition)) {
            let rules = async {
                let derived = derives.at(view, &the).await?;
                derived_candidates(view, &the, &of, derived).await
            };
            let (rules, beside) = try_join(rules, claims_of(view, &the, &of)).await?;
            concluded = rules;
            concluded.tell_apart(&beside, &cell.live);
            concluded.candidates.extend(cell.beside(beside));
        }
        if let Some(raised) = concluded.raised.first() {
            return Err(CommitError::Read(raised.error.clone()));
        }
        cell.judge(&list, &concluded);
        let mixed = cell.mixed().then(|| cell.stand(&list, &concluded));
        for change in &list {
            let written = cell.write(change, &concluded, edition);
            if change.elects() {
                let asserted = written.iter().filter_map(Change::asserted);
                news.extend(asserted.map(|value| Fact {
                    the: the.clone(),
                    of: of.clone(),
                    is: value.clone(),
                }));
            }
            cell.settled.extend(written);
        }
        if let Some(stands) = mixed {
            let renewed = take(&mut cell.outranked);
            held_claims.mix(None, &the, &of, Mixed { stands, renewed });
        }
        for (held, written) in cell.kept.drain(..) {
            held_claims.hold(None, &the, &of, held, &written);
        }
        head.put_cell(the, of, cell.squashed());
    }
    Ok(news)
}

/// The candidate a read returns of `pool`: the newest.
fn elected<'a>(pool: impl Iterator<Item = &'a Candidate>) -> Option<&'a Candidate> {
    let pool: Vec<&Candidate> = pool.collect();
    Cardinality::One
        .elect(
            pool.iter()
                .map(|candidate| (&candidate.value, candidate.standing.as_ref())),
        )
        .map(|index| pool[index])
}

/// A claim or candidate a succession may elect: its value and its
/// standing, and whether it is a stored claim a write can succeed. A
/// candidate a rule derives is not; neither is a session overlay row,
/// which only the session takes back.
#[derive(Clone)]
struct Candidate {
    value: Value,
    standing: Option<Standing>,
    claim: bool,
    /// A rule concludes it and no layer holds its value: where it stands
    /// equal with a stored row a read returns the row (#2149). Not said of a
    /// candidate whose source is not known, which ties by its value.
    derived: bool,
}

impl Candidate {
    /// Whether it, a stored claim, stands at `edition`: at a version of it,
    /// whichever that is.
    fn stands_at(&self, edition: Edition) -> bool {
        let at = |hash| Standing::new(Some((edition, hash)));
        let standing = self.standing.as_ref();
        standing.is_some_and(|standing| (at([0; 32])..=at([u8::MAX; 32])).contains(standing))
    }
}

/// Whether some line's session overlay, or some memory layer, holds a
/// fact of the cell.
fn overlay_holds(composite: &Composite, the: &CorpusRelation, of: &Entity) -> bool {
    let selector = Selector::new().the(the.clone()).of(of.clone());
    composite
        .sources
        .iter()
        .any(|source| !source.overlay().scan(&selector).is_empty())
        || composite
            .memories
            .iter()
            .any(|(_, memory)| !memory.scan(&selector).is_empty())
}

/// The claims a cell holds as `view` reads them in every layer (see
/// [`claims_in`]).
async fn claims_of(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
) -> Result<Vec<Candidate>, CommitError> {
    claims_in(view, the, of, None).await
}

/// The commit's error where a read of a cell failed with `error`.
fn unsettled(error: DialogCorpusError) -> CommitError {
    match error {
        unread @ DialogCorpusError::UnreadLayer { .. } => CommitError::Fact(unread),
        error => CommitError::Succession(error.to_string()),
    }
}

/// The value each cell of `asserted`, those a commit writes under one, stores
/// in the layer named as `composite`, which holds none of the writes, reads it:
/// the claim the write succeeds, or the one that reads as the value written.
///
/// A claim whose value this replica can't read is passed over, as every read
/// passes it over. A cell that holds none it can read is left out, and so is
/// one whose rows don't come: the commit doesn't fail for what is only told
/// of it.
pub(super) async fn replaced(
    composite: &Composite,
    metadata: &Ephemeral,
    asserted: Vec<(Entity, CorpusRelation, Entity, Change)>,
    env: &Erased<'_>,
) -> Vec<Replaced> {
    let view = &QueryEnv::over(composite.clone(), metadata.clone(), env);
    let mut found = Vec::with_capacity(asserted.len());
    for (layer, the, of, change) in asserted {
        found.push(Resume::later(async move {
            let selector = Selector::new().the(the.clone()).of(of.clone());
            let selector = selector.in_layer(layer.clone());
            let rows = Provider::<Select<'_>>::execute(view, selector).await.ok()?;
            let rows: Vec<FactView> = rows.try_collect().await.ok()?;
            let mut claims: Vec<(Value, Standing)> = rows
                .iter()
                .filter_map(|row| Some((row.to_owned().ok()?.is, Standing::new(row.standing()))))
                .collect();
            let contending = claims.iter().map(|(is, standing)| (is, Some(standing)));
            let at = match Cardinality::settle(contending, change.value(), change.lens()) {
                Settled::Held(at) | Settled::Renews(at) => at,
                Settled::Succeeds(at) => at?,
            };
            let is = claims.swap_remove(at).0;
            let fact = Fact { the, of, is };
            Some(Replaced { layer, fact })
        }));
    }
    let found = stream::iter(found).buffered(AHEAD);
    found.filter_map(ready).collect().await
}

/// The claims a cell holds as `view` reads them in `layer`, or in every
/// layer when none is named: the stored claims a write can succeed, the
/// commit's own writes bound for the primary among them (an earlier
/// round of induction's included), and the rows it cannot: the session
/// overlay's, a layer's share's and the loopback's.
async fn claims_in(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
    layer: Option<&Entity>,
) -> Result<Vec<Candidate>, CommitError> {
    let mut selector = Selector::new().the(the.clone()).of(of.clone());
    if let Some(layer) = layer {
        selector = selector.in_layer(layer.clone());
    }
    let rows = Provider::<Select<'_>>::execute(view, selector)
        .await
        .map_err(unsettled)?
        .try_collect::<Vec<_>>()
        .await
        .map_err(unsettled)?;
    // A durable layer's copy of a claim comes out in place of the
    // primary's where it stands higher, and the write lands in the primary:
    // the claim is one it can succeed where the primary holds it too.
    let durable = |row: &FactView| {
        row.layer()
            .is_some_and(|at| *at != memory_layer() && !is_session(at) && !is_channel(at))
    };
    let mut primary = HashSet::new();
    if layer.is_none() && rows.iter().any(durable) {
        let selector = Selector::new()
            .the(the.clone())
            .of(of.clone())
            .in_layer(memory_layer());
        let mut held = Provider::<Select<'_>>::execute(view, selector)
            .await
            .map_err(unsettled)?;
        while let Some(row) = held.try_next().await.map_err(unsettled)? {
            if row.key().is_some() {
                primary.insert(row.to_owned().map_err(unsettled)?.is);
            }
        }
    }
    let mut claims = Vec::with_capacity(rows.len());
    for row in rows {
        let fact = row.to_owned().map_err(unsettled)?;
        // A row the commit's own writes hold is a claim the commit
        // makes: a later write under one succeeds it, as a transaction's
        // later write succeeds its earlier one.
        let written = || {
            let selector = Selector::new()
                .the(the.clone())
                .of(of.clone())
                .is(fact.is.clone());
            view.primary_writes()
                .any(|layer| !layer.scan(&selector).is_empty())
        };
        let claim = row.key().is_some() || durable(&row) && primary.contains(&fact.is) || written();
        claims.push(Candidate {
            standing: Some(Standing::new(row.standing())),
            value: fact.is,
            claim,
            derived: false,
        });
    }
    Ok(claims)
}

/// What the retractions of one fact, as they were made, do.
pub(crate) struct Named {
    /// The layer they are made in.
    pub(crate) layer: Entity,
    pub(crate) fact: Fact,
    /// What each, in order, does, `None` for one that is found as any
    /// retraction is.
    pub(crate) each: Vec<Option<RetractionOutcome>>,
    /// What the cell held before the commit, where one of them found the fact
    /// absent.
    pub(crate) beside: Vec<Value>,
}

/// Put in place of each retraction in `written`, the writes bound for the
/// primary, and in `shares`, those into layers, the retractions of the facts
/// it takes ([`Change::RetractThrough`]). A commit and a read of a
/// transaction do so before anything else reads the writes.
///
/// The cells are read together, over the lines of `composite`, and nothing
/// is read where no write is such a retraction. Returns what the retractions
/// of each fact in the cells it read do.
pub(crate) async fn name_retracted(
    composite: &Composite,
    overlay: &Ephemeral,
    written: &mut Staged,
    shares: &mut [(Entity, Changes)],
    env: &Erased<'_>,
) -> Result<Vec<Named>, CommitError> {
    let primary = memory_layer();
    let mut cells: Vec<(Entity, CorpusRelation, Entity)> = written
        .cells_retracted_through()
        .into_iter()
        .map(|(the, of)| (primary.clone(), the, of))
        .collect();
    let own = cells.len();
    for (layer, share) in shares.iter() {
        let through = share.cells_retracted_through().into_iter();
        cells.extend(through.map(|(the, of)| (layer.clone(), the, of)));
    }
    if cells.is_empty() {
        return Ok(Vec::new());
    }
    let view = QueryEnv::over(composite.clone(), overlay.clone(), env);
    let reads = cells.iter().map(|(layer, the, of)| {
        let view = &view;
        async move {
            let held = held_in(view, layer, the, of);
            if *layer == memory_layer() {
                return held.await;
            }
            // The commit then asks whether what it retracts from a layer is
            // held in any, which these rows answer: read together, that
            // waits for nothing more.
            Ok(try_join(held, claims_of(view, the, of)).await?.0)
        }
    });
    let held = try_join_all(reads).await?;
    let mut named = Vec::with_capacity(cells.len());
    let mut note = |layer: &Entity,
                    the: &CorpusRelation,
                    of: &Entity,
                    changes: &[Change],
                    (held, own): (Vec<Value>, bool)| {
        let mut facts: Vec<Named> = Vec::new();
        let stood = held.clone();
        // Every value that was in the cell so far.
        let mut seen = held.clone();
        let mut wrote: Vec<Value> = Vec::new();
        let mut held = HeldValues::from(held);
        for change in changes {
            let before = held.clone();
            let gone = change.clone().named(&mut held);
            let value = change.value();
            if change.asserted().is_some() {
                seen.push(value.clone());
                wrote.push(value.clone());
                continue;
            }
            let itself = gone == [Change::Retract(value.clone())];
            let took = match itself {
                true => before.contains(value),
                false => gone.iter().any(|gone| before.contains(gone.value())),
            };
            let outcome = if took {
                // A session layer that holds none was read beneath, where
                // another one's facts are not its to take, but what this
                // commit wrote into it is.
                (!itself || own || wrote.contains(value)).then_some(RetractionOutcome::Taken)
            } else if change.passes_over(&before) {
                Some(RetractionOutcome::NotLast)
            } else if !itself || *layer == primary || seen.contains(value) {
                Some(RetractionOutcome::Absent)
            } else {
                None
            };
            match facts.iter_mut().find(|named| named.fact.is == *value) {
                Some(named) => named.each.push(outcome),
                None => facts.push(Named {
                    layer: layer.clone(),
                    fact: Fact {
                        the: the.clone(),
                        of: of.clone(),
                        is: value.clone(),
                    },
                    each: vec![outcome],
                    beside: Vec::new(),
                }),
            }
        }
        for named in &mut facts {
            if named.each.contains(&Some(RetractionOutcome::Absent)) {
                named.beside = stood.clone();
            }
        }
        named.extend(facts);
    };
    let mut in_primary = HashMap::new();
    for (at, ((layer, the, of), held)) in cells.into_iter().zip(held).enumerate() {
        if at < own {
            note(&layer, &the, &of, written.cell(&the, &of), held.clone());
            in_primary.insert((the, of), held.0);
            continue;
        }
        for (_, share) in shares.iter_mut().filter(|(into, _)| *into == layer) {
            note(&layer, &the, &of, share.cell(None, &the, &of), held.clone());
            share.name_retracted(&the, &of, held.0.clone());
        }
    }
    written.name_retracted(in_primary);
    Ok(named)
}

/// The values a retraction from the cell of `the` and `of` in `layer` may
/// take, the one a read returns last: the ones the layer holds, and of the
/// primary the ones the session overlay of its line does, which its commit
/// takes out too, and which stand before every stored one. A session layer
/// that holds none hides the ones beneath it, so there they are every
/// layer's. With them, whether they are the layer's own.
pub(crate) async fn held_in(
    view: &QueryEnv<'_>,
    layer: &Entity,
    the: &CorpusRelation,
    of: &Entity,
) -> Result<(Vec<Value>, bool), CommitError> {
    let ordered = |claims: Vec<Candidate>| -> Vec<Value> {
        let standing = claims
            .into_iter()
            .map(|claim| (claim.value, claim.standing));
        Cardinality::ordered(standing.collect())
    };
    let mut held = ordered(claims_in(view, the, of, Some(layer)).await?);
    let own = *layer == memory_layer() || !held.is_empty();
    if *layer == memory_layer() {
        let mut overlaid = view.overlay_values(the, of);
        overlaid.retain(|value| !held.contains(value));
        held.splice(0..0, overlaid);
    } else if held.is_empty() && is_session(layer) {
        held = ordered(claims_of(view, the, of).await?);
    }
    Ok((held, own))
}

/// The value the cell of `fact` holds in `layer`, as `view` holds it, where
/// a write of the fact there under cardinality one, through the number type
/// `lens` if any, would change nothing: a read of it returns the fact's
/// value already.
pub(crate) async fn read_as(
    view: &QueryEnv<'_>,
    layer: &Entity,
    fact: &Fact,
    lens: Option<ValueDataType>,
) -> Result<Option<Value>, CommitError> {
    let mut claims = claims_in(view, &fact.the, &fact.of, Some(layer)).await?;
    let contenders = claims
        .iter()
        .map(|claim| (&claim.value, claim.standing.as_ref()));
    Ok(match Cardinality::settle(contenders, &fact.is, lens) {
        Settled::Held(index) => Some(claims.swap_remove(index).value),
        Settled::Renews(_) | Settled::Succeeds(_) => None,
    })
}

/// The stored claims a cell holds as `view` reads them, each with its
/// standing: what a reference election runs over.
#[cfg(test)]
pub(crate) async fn stored_claims(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
) -> Result<Vec<(Value, Standing)>, CommitError> {
    Ok(claims_of(view, the, of)
        .await?
        .into_iter()
        .filter(|candidate| candidate.claim)
        .filter_map(|candidate| Some((candidate.value, candidate.standing?)))
        .collect())
}

/// The read of `the` for `of`, at `key` where `the` is a keyed collection,
/// under whose attribute concept the rules deriving it are found.
fn relation_read(the: The, key: Option<String>, of: &Entity) -> ConceptQuery {
    let attribute = AttributeDescriptor::over(the, "", Cardinality::Many, None);
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
    terms.insert(
        ConceptDescriptor::VALUE.to_string(),
        Term::<Any>::var(ConceptDescriptor::VALUE),
    );
    if let Some(key) = key {
        terms.insert(
            The::key_operand(ConceptDescriptor::VALUE),
            Term::<Any>::constant(key),
        );
    }
    ConceptQuery {
        terms,
        predicate: ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(attribute)),
    }
}

/// Which relations rules derive as a commit's writes are settled in
/// order: those the line's rules derive, asked once per relation, and
/// those a rule the writes before installed derives, known by the
/// `derives` facts the settled prefix holds.
#[derive(Clone, Default)]
pub(crate) struct Derives {
    /// Which of the line's rules derive the relation, by attribute.
    line: HashMap<CorpusRelation, Derived>,
    /// The `on:` entities of the rules the prefix installed.
    staged: HashSet<Entity>,
    /// The keys each relation is derived under, by attribute.
    keys: HashMap<CorpusRelation, Keys>,
}

/// Which rules derive a relation.
#[derive(Clone, Copy, Default)]
struct Derived {
    /// A rule derives it by its own name.
    own: bool,
    /// A rule concludes entries of the keyed collection it is an entry of.
    entries: bool,
}

/// The `derives` keys the rules deriving a relation are filed under.
#[derive(Clone)]
struct Keys {
    /// The relation's own.
    own: Option<Entity>,
    /// That of the keyed collection it is an entry of.
    entries: Option<Entity>,
}

impl Keys {
    fn of(the: &CorpusRelation) -> Self {
        let relation = Reach::Relation(the.clone());
        Self {
            own: relation.on_entity(),
            entries: relation.half().and_then(|half| half.on_entity()),
        }
    }
}

impl Derives {
    /// Which rules derive `the` at this point of the settlement.
    async fn at(
        &mut self,
        line: &QueryEnv<'_>,
        the: &CorpusRelation,
    ) -> Result<Derived, CommitError> {
        let known = match self.line.get(the) {
            Some(known) => *known,
            None => {
                let keys = Keys::of(the);
                let known = Derived {
                    own: rules_under(line, &keys.own).await?,
                    entries: rules_under(line, &keys.entries).await?,
                };
                self.line.insert(the.clone(), known);
                known
            }
        };
        if self.staged.is_empty() {
            return Ok(known);
        }
        let keys = self
            .keys
            .entry(the.clone())
            .or_insert_with(|| Keys::of(the));
        let staged = |on: &Option<Entity>| on.as_ref().is_some_and(|on| self.staged.contains(on));
        Ok(Derived {
            own: known.own || staged(&keys.own),
            entries: known.entries || staged(&keys.entries),
        })
    }

    /// Note a write the prefix gained: a `derives` fact names a
    /// relation a rule the prefix installs derives.
    fn gained(&mut self, the: &CorpusRelation, change: &Change) {
        if *the == derives_attr()
            && let Some(Value::Entity(on)) = change.asserted()
        {
            self.staged.insert(on.clone());
        }
    }
}

/// Whether some rule `view` knows derives the relation `the` names, or
/// concludes entries of the keyed collection it is an entry of: read from
/// the rule index alone, at the key each is filed under, without assembling
/// the relation's bundle.
async fn rules_derive(view: &QueryEnv<'_>, the: &CorpusRelation) -> Result<bool, CommitError> {
    let keys = Keys::of(the);
    let own = Box::pin(rules_under(view, &keys.own));
    let entries = Box::pin(rules_under(view, &keys.entries));
    // One yes is enough, and an answer held already comes first: the other
    // is not fetched then.
    match select(own, entries).await {
        Either::Left((known, other)) | Either::Right((known, other)) => Ok(known? || other.await?),
    }
}

/// Whether some rule `view` knows is filed under the `derives` key `on`.
async fn rules_under(view: &QueryEnv<'_>, on: &Option<Entity>) -> Result<bool, CommitError> {
    let Some(on) = on else {
        return Ok(false);
    };
    let Some(name) = derived_relation(on) else {
        return Ok(false);
    };
    view.derives_key(name)
        .await
        .map_err(|error| CommitError::Succession(error.to_string()))
}

/// What the rules deriving a cell conclude for it.
///
/// Where one raised an error, what a read of the cell answers is not known,
/// nor that it is the value written. The write then lands: to assert again a
/// claim a read returns changes no answer, and a write taken for one would
/// be lost.
#[derive(Default)]
struct Concluded {
    /// Every candidate they offer.
    candidates: Vec<Candidate>,
    /// The rules that raised an error, and offer nothing.
    raised: Vec<Raised>,
}

impl Concluded {
    /// Says of each candidate whether a rule alone offers it: its value is
    /// none that `stored`, the rows every layer holds of the cell, or `live`,
    /// the cell's own, holds. A read of the relation returns stored rows and
    /// concluded ones alike, and does not say which is which.
    fn tell_apart(&mut self, stored: &[Candidate], live: &[Candidate]) {
        for candidate in &mut self.candidates {
            let mut held = stored.iter().chain(live);
            candidate.derived = !held.any(|row| row.value.same_number(&candidate.value));
        }
    }
}

/// What rules deriving a cell raised: an error of theirs or of the data they
/// read, not of the store.
#[derive(Clone)]
struct Raised {
    /// The rule that raises it, or every rule deriving the relation where
    /// none raises it without the others.
    rules: Vec<Entity>,
    /// The relation or keyed collection they conclude.
    concludes: The,
    /// What the read raised.
    error: EvaluationError,
}

impl Raised {
    /// Note each rule in `aside` with why, once however many cells it is
    /// read for.
    fn set_aside(&self, aside: &mut Aside) {
        let Self {
            rules,
            concludes,
            error,
        } = self;
        for rule in rules {
            let reason = format!(
                "rule {rule} was set aside in settling a write against what rules conclude for \
                 {concludes}, which raised: {error}"
            );
            let said = (rule.clone(), reason);
            if !aside.contains(&said) {
                aside.push(said);
            }
        }
    }
}

/// The reads that answer what the rules `derived` says derive the relation
/// conclude for the entity: of the relation itself, and of the entry in its
/// keyed collection.
fn derived_reads(
    the: &CorpusRelation,
    of: &Entity,
    derived: Derived,
) -> impl Iterator<Item = ConceptQuery> {
    let own = derived
        .own
        .then(|| relation_read(The::Relation(Relation::from(the.clone())), None, of));
    let entries = match the.split() {
        Ok((domain, name)) if derived.entries => {
            let collection = The::collection(domain, Keyed::from(name.shape()));
            let key = the.name().to_string();
            Some(relation_read(collection, Some(key), of))
        }
        _ => None,
    };
    own.into_iter().chain(entries)
}

/// The rules `read` is answered from, with whether what they read is derived
/// in turn.
async fn rules_of(view: &QueryEnv<'_>, read: &ConceptQuery) -> Result<ConceptRules, CommitError> {
    Provider::<SelectRules>::execute(view, read.predicate.clone())
        .await
        .map_err(|error| CommitError::Succession(error.to_string()))
}

/// Every candidate a read of the relation sees for the entity through
/// `view`, from the rules `derived` says derive it; nothing where none does,
/// as the claims are then all there is. A derived one is what the read
/// offers beyond the claims.
async fn derived_candidates(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
    derived: Derived,
) -> Result<Concluded, CommitError> {
    let mut concluded = Concluded::default();
    for read in derived_reads(the, of, derived) {
        let rules = rules_of(view, &read).await?;
        if rules.installed().is_empty() {
            continue;
        }
        let Some((_, field)) = read.predicate.attribute_field() else {
            continue;
        };
        let concludes = field.the();
        let error = match candidates_of(view, &read).await? {
            Ok(candidates) => {
                concluded.candidates.extend(candidates);
                continue;
            }
            Err(error) => error,
        };
        match Reach::of(concludes).on_entity() {
            Some(on) => {
                let raised = raised_by(view, &read, &on, concludes, error).await?;
                concluded.raised.extend(raised);
            }
            None => concluded.raised.push(Raised {
                rules: Vec::new(),
                concludes: concludes.clone(),
                error,
            }),
        }
    }
    Ok(concluded)
}

/// Which of the rules filed under `on` raise an error where `read` asks them
/// through `view`, where a read of them all raised `error`: each that does so
/// without the others, or all of them where none does.
async fn raised_by(
    view: &QueryEnv<'_>,
    read: &ConceptQuery,
    on: &Entity,
    concludes: &The,
    error: EvaluationError,
) -> Result<Vec<Raised>, CommitError> {
    let rules = view
        .rules_deriving(on)
        .await
        .map_err(|error| CommitError::Succession(error.to_string()))?;
    let mut raised = Vec::new();
    if rules.len() > 1 {
        for rule in &rules {
            let alone = view.only(on, from_ref(rule));
            if let Err(error) = Box::pin(candidates_of(&alone, read)).await? {
                raised.push(Raised {
                    rules: vec![rule.clone()],
                    concludes: concludes.clone(),
                    error,
                });
            }
        }
    }
    if raised.is_empty() {
        raised.push(Raised {
            rules,
            concludes: concludes.clone(),
            error,
        });
    }
    Ok(raised)
}

/// The candidates `read` sees through `view`, or, inside, what the rules or
/// the data they read raise.
async fn candidates_of(
    view: &QueryEnv<'_>,
    read: &ConceptQuery,
) -> Result<Result<Vec<Candidate>, EvaluationError>, CommitError> {
    let failed = |error: &dyn Display| CommitError::Succession(error.to_string());
    let read = view
        .setting_aside(|| {
            // Run again once a rule of a cycle the read went round is set
            // aside.
            Box::pin(read.clone().evaluate(Match::new().seed(), view).try_vec())
        })
        .await;
    let rows: Vec<Match> = match read {
        Ok(rows) => rows,
        // The store's failure is the succession's.
        Err(error @ EvaluationError::Store(_)) => return Err(failed(&error)),
        // A layer standing at a claim this replica cannot read fails the
        // read, naming the layer and the block.
        Err(EvaluationError::UnreadLayer {
            layer,
            tree,
            reason,
        }) => {
            return Err(CommitError::Fact(DialogCorpusError::UnreadLayer {
                layer,
                tree,
                reason,
            }));
        }
        Err(error) => return Ok(Err(error)),
    };
    Ok(Ok(rows
        .into_iter()
        .filter_map(|row| match row.get(ConceptDescriptor::VALUE) {
            Some(Binding::Present(value)) => Some(Candidate {
                value: value.clone(),
                standing: row
                    .standing_of(ConceptDescriptor::VALUE)
                    .or_else(|| row.standing()),
                claim: false,
                derived: false,
            }),
            _ => None,
        })
        .collect()))
}

/// Whether one of `values` is `value`. A number is one claim of its cell
/// whatever type it is written in: the store reads a signed 1 back as the
/// natural it is, under the same key.
fn holds(values: &[impl Borrow<Value>], value: &Value) -> bool {
    let mut values = values.iter();
    values.any(|held| held.borrow().same_number(value))
}

/// One cell's live claims as the writes replayed so far leave them,
/// the values the line held before any of them, what the writes
/// settled to, in order, and the values the writes staged afresh.
#[derive(Clone)]
struct Cell {
    live: Vec<Candidate>,
    line: Vec<Value>,
    settled: Vec<Change>,
    /// A value a write asserted, rather than settling to nothing: one
    /// written back after its retraction, or a held claim the write did
    /// not elect, whose version the commit refreshes. The transaction's
    /// row, not the line's, is the one a read sees.
    restaged: Vec<Value>,
    /// The claims a write under one already read as, so that it settled
    /// to nothing: each is the claim the read returns, which the write
    /// leaves standing, and the value written.
    kept: Vec<(Value, Value)>,
    /// The claims a write under one asserted again as they are stored, in
    /// place of the number written, which its writer reads them as.
    renewed: Vec<Value>,
    /// The claims asserted again only because a value of another kind is newer,
    /// each with the value written.
    outranked: Vec<(Value, Value)>,
    /// The first two kinds of value the commit asserts in the cell.
    asserted: [Option<ValueDataType>; 2],
    /// Whether what the cell held of the commit's writes before the first landed stands
    /// as it is ([`Cardinality::stands`]). None where they are of one kind of
    /// value, each weighed as it lands.
    stands: Option<bool>,
}

/// What a read of a cell returns, to one writing a value into it.
enum Returned {
    /// One of the cell's own claims, which reads as the value.
    Claim,
    /// The value, but not of a claim of the cell: a rule concludes it, or
    /// another layer holds it.
    Beside,
    /// Another value.
    Other,
    /// It is not known, as a rule raised an error (see [`Concluded`]).
    Unknown,
}

/// `claims`, as an election compares them.
fn contending<'a>(
    claims: impl Iterator<Item = &'a Candidate> + Clone,
) -> impl Iterator<Item = Contender<'a>> + Clone {
    claims.map(|claim| (&claim.value, claim.standing.as_ref()))
}

/// The one of `claims` by which a read of them through the type `change`, a
/// write under one, is written through gives the value written.
fn settle_among<'a>(
    mut claims: impl Iterator<Item = &'a Candidate> + Clone,
    change: &Change,
) -> Option<&'a Candidate> {
    match Cardinality::settle(contending(claims.clone()), change.value(), change.lens()) {
        Settled::Held(index) => claims.nth(index),
        Settled::Renews(_) | Settled::Succeeds(_) => None,
    }
}

/// The newest claim of the kind of value `change` writes, where it reads as
/// that value, whatever stands over it.
fn settle_beside<'a>(
    mut claims: impl Iterator<Item = &'a Candidate> + Clone,
    change: &Change,
) -> Option<&'a Candidate> {
    let (contenders, value) = (contending(claims.clone()), change.value());
    match Cardinality::settle_beside(contenders, value, change.lens(), true) {
        Settled::Held(index) => claims.nth(index),
        Settled::Renews(_) | Settled::Succeeds(_) => None,
    }
}

impl Cell {
    /// A cell over the claims the line holds.
    fn over(claims: Vec<Candidate>) -> Self {
        Self {
            line: claims
                .iter()
                .filter(|claim| claim.claim)
                .map(|claim| claim.value.clone())
                .collect(),
            live: claims,
            settled: Vec::new(),
            restaged: Vec::new(),
            kept: Vec::new(),
            renewed: Vec::new(),
            outranked: Vec::new(),
            asserted: [None; 2],
            stands: None,
        }
    }

    /// Take `writes`, every write the commit makes to the cell, before the
    /// first of them lands: whether what the cell holds of them stands as it
    /// is, over what `concluded` offers beside.
    /// Where they are of one kind of value each is weighed as it lands
    /// ([`Written::several`]).
    fn judge(&mut self, writes: &[Change], concluded: &Concluded) {
        let mut kinds = writes
            .iter()
            .filter_map(Change::asserted)
            .map(Value::stratum);
        let first = kinds.next();
        self.asserted = [first, kinds.find(|kind| Some(*kind) != first)];
        self.stands = Written::several(writes.iter().map(Written::from))
            .then(|| self.stand(writes, concluded));
    }

    /// Whether the cell holds claims of several kinds of value, so that what a
    /// round's other matches write there decides if one of them is written
    /// again.
    fn mixed(&self) -> bool {
        let claims = self.live.iter().filter(|claim| claim.claim);
        let mut kinds = claims.map(|claim| claim.value.stratum());
        let first = kinds.next();
        kinds.any(|kind| Some(kind) != first)
    }

    /// Whether what the cell holds of `writes` stands as it is
    /// ([`Cardinality::stands`]). A value that a read gives, but by no claim of
    /// the cell, is one the commit writes anew.
    fn stand(&self, writes: &[Change], concluded: &Concluded) -> bool {
        let pool = self.pool(concluded, None);
        let claims = contending(pool.iter().copied());
        let mut elects = writes.iter().filter(|write| write.elects());
        concluded.raised.is_empty()
            && (elects.any(|write| !self.reads(write, concluded))
                || Cardinality::stands(claims, writes.iter().map(Written::from)))
    }

    /// Whether a read of the kind of value `change` writes, over what
    /// `concluded` offers beside, gives that value by a claim of the cell.
    fn reads(&self, change: &Change, concluded: &Concluded) -> bool {
        let pool = self.pool(concluded, change.lens()).into_iter();
        concluded.raised.is_empty() && settle_beside(pool, change).is_some_and(|read| read.claim)
    }

    /// Whether `change`, a write after those settled, is one more to settle
    /// them with: one of another kind of value.
    fn joined_by(&self, change: &Change) -> bool {
        let kind = change.value().stratum();
        self.asserted.iter().flatten().any(|other| *other != kind)
    }

    /// [`write`](Self::write), noting a value the write asserts.
    fn stage(&mut self, change: &Change, concluded: &Concluded, edition: Edition) -> Vec<Change> {
        let written = self.write(change, concluded, edition);
        for value in written.iter().filter_map(Change::asserted) {
            if !holds(&self.restaged, value) {
                self.restaged.push(value.clone());
            }
        }
        written
    }

    /// The newest of the cell's own claims `value` succeeds: those of its
    /// stratum, as a claim of another is a claim of another relation.
    fn newest(&self, value: &Value) -> Option<&Candidate> {
        let stratum = value.stratum();
        elected(
            self.live
                .iter()
                .filter(|claim| claim.claim && claim.value.stratum() == stratum),
        )
    }

    /// The cell's own claim, if any, by which a read of those claims alone,
    /// through the type `change` is written through, gives the value written.
    fn held(&self, change: &Change) -> Option<&Candidate> {
        change.asserted()?;
        settle_among(self.live.iter().filter(|claim| claim.claim), change)
    }

    /// The cell's own claims and what `concluded` offers beside them, as a
    /// read through `lens` elects among them: what is stored stands over what
    /// a rule alone concludes where the two stand equal (#2149), so such a
    /// candidate is left out. A read through a number type elects among the
    /// values the type sees: a stored row it does not see leaves a candidate
    /// it does see standing.
    fn pool<'a>(
        &'a self,
        concluded: &'a Concluded,
        lens: Option<ValueDataType>,
    ) -> Vec<&'a Candidate> {
        let pool: Vec<&Candidate> = self.live.iter().chain(&concluded.candidates).collect();
        let sees = |value: &Value| lens.is_none_or(|lens| value.clone().viewed_as(lens).is_some());
        let yields = |candidate: &Candidate| {
            candidate.derived
                && pool.iter().any(|row| {
                    !row.derived
                        && row.standing == candidate.standing
                        && row.value.stratum() == candidate.value.stratum()
                        && (sees(&row.value) || !sees(&candidate.value))
                })
        };
        let kept = pool.iter().copied().filter(|candidate| !yields(candidate));
        kept.collect()
    }

    /// What a read of the cell through the type `change` is written through
    /// returns, over its own claims and what `concluded` offers beside them.
    fn returned(&self, change: &Change, concluded: &Concluded) -> Returned {
        if !concluded.raised.is_empty() {
            return Returned::Unknown;
        }
        let pool = self.pool(concluded, change.lens());
        match settle_among(pool.into_iter(), change) {
            Some(read) if read.claim => Returned::Claim,
            Some(_) => Returned::Beside,
            None => Returned::Other,
        }
    }

    /// Whether what a read returns decides if `change` changes anything: it
    /// writes, under one, what the cell's own claims give already. Any other
    /// write lands whatever a read returns. So does none of a claim that
    /// stands at `edition`, the commit's own: writing it again makes it no
    /// newer.
    fn asks(&self, change: &Change, edition: Edition) -> bool {
        change.elects()
            && self
                .held(change)
                .is_some_and(|held| !held.stands_at(edition))
    }

    /// Of `rows`, what every layer holds of the cell, those a read may
    /// return in place of the cell's own claims: another layer's, and a
    /// copy of a claim that stands higher there.
    fn beside(&self, rows: Vec<Candidate>) -> Vec<Candidate> {
        let live = |value: &Value| {
            let mut live = self.live.iter();
            live.any(|claim| claim.value.same_number(value))
        };
        rows.into_iter()
            .filter(|row| live(&row.value) || !holds(&self.line, &row.value))
            .collect()
    }

    /// What the writes settled to, squashed as one commit's writes are:
    /// a retraction of a value the line never held, cancelling a staged
    /// assertion of it, leaves nothing.
    fn squashed(self) -> Vec<Change> {
        let line = self.line;
        squash(self.settled, &|value| holds(&line, value))
    }

    /// Replay one write: an assertion under many adds a claim, standing
    /// at the commit's edition, as every write of the transaction does;
    /// a retraction removes one; an assertion under one retracts the
    /// newest of the cell's own claims and adds its value. It adds nothing
    /// where a claim of the cell reads as the value already and a read returns
    /// it, over what `concluded` offers beside: what rules derive, and what
    /// other layers hold. A value both claimed and offered beside stands
    /// twice, and where the two stand equal the claim is returned. Where the
    /// read returns the number written, but not that claim, the claim is
    /// asserted again in place of the value.
    /// Returns what the write settles to.
    fn write(&mut self, change: &Change, concluded: &Concluded, edition: Edition) -> Vec<Change> {
        // A staged claim stands as a reader sees it: at the commit's
        // edition, like every claim of one commit, so a tie among them
        // falls to the value, as it does in every read and in the tree.
        let staged = |value: &Value| Candidate {
            standing: Some(Standing::new(Some((edition, [0; 32])))),
            value: value.clone(),
            claim: true,
            derived: false,
        };
        match change {
            Change::Assert(value, Cardinality::Many) => {
                self.live.retain(|claim| !claim.value.same_number(value));
                self.live.push(staged(value));
                vec![change.clone()]
            }
            Change::Retract(value) => {
                self.live.retain(|claim| !claim.value.same_number(value));
                vec![change.clone()]
            }
            // The commit and a read name the facts it takes before they
            // settle anything (see `name_retracted`): this is what naming
            // leaves of the same cell.
            Change::RetractThrough(..) => {
                let live = self.live.iter();
                let standing = live.map(|claim| (claim.value.clone(), claim.standing.clone()));
                let mut held = HeldValues::from(Cardinality::ordered(standing.collect()));
                let named = change.clone().named(&mut held);
                self.live
                    .retain(|claim| !named.iter().any(|gone| gone.value() == &claim.value));
                named
            }
            Change::Assert(value, Cardinality::One) | Change::AssertThrough(value, _) => {
                let newest = self.newest(value).map(|newest| newest.value.clone());
                // The claim of the cell a read through the write's type gives
                // the written value by, as 4.0 and 4.3 do an integer 4 (#1510),
                // and through no type 4.0 alone (#1145). The write changes
                // nothing where a read of everything there is returns a claim
                // that does.
                let held = self
                    .held(change)
                    .map(|held| (held.value.clone(), held.stands_at(edition)));
                let mut lands = value;
                // A value of another kind is newer than the claim. It stands
                // as it is where the commit's other writes let it, and where
                // the commit wrote it, which writing it again would not raise.
                let beneath = match &held {
                    Some(_) => None,
                    None => settle_beside(self.live.iter().filter(|claim| claim.claim), change)
                        .map(|own| (own.value.clone(), own.stands_at(edition))),
                };
                let judged = self.stands == Some(true);
                let reads = (judged || beneath.is_some()) && self.reads(change, concluded);
                let stands = judged && reads;
                if let Some((own, _)) = &beneath
                    && reads
                    && !stands
                {
                    self.outranked.push((own.clone(), value.clone()));
                }
                let held = held.or_else(|| {
                    let (own, committed) = beneath?;
                    (stands || committed).then_some((own, true))
                });
                if let Some((held, committed)) = &held {
                    let returned = self.returned(change, concluded);
                    if *committed || stands || matches!(returned, Returned::Claim) {
                        let kept = (held.clone(), value.clone());
                        if !self.kept.contains(&kept) {
                            self.kept.push(kept);
                        }
                        return Vec::new();
                    }
                    // The writer reads the number written, but as a rule or
                    // another layer gives it, or may do: it writes back what it
                    // read. The claim is asserted again as it is stored, so no
                    // digit of it is lost. Where the writer reads another
                    // number, the write is a change like any other.
                    if !matches!(returned, Returned::Other) {
                        lands = held;
                        if !self.renewed.contains(held) {
                            self.renewed.push(held.clone());
                        }
                    }
                }
                let mut settled = Vec::with_capacity(2);
                if let Some(newest) = newest.filter(|newest| !newest.same_number(lands)) {
                    self.live.retain(|claim| claim.value != newest);
                    settled.push(Change::Retract(newest));
                }
                // A claim of the landing value a read does not return is
                // asserted again: the tree folds the commit's version into
                // it, so it stands past what the read returned.
                self.live
                    .retain(|claim| !(claim.claim && claim.value.same_number(lands)));
                self.live.push(staged(lands));
                settled.push(Change::Assert(lands.clone(), Cardinality::Many));
                settled
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::Branch;
    use crate::helpers::test_repo;
    use anyhow::Result;
    use dialog_corpus::history::Edition;
    use dialog_corpus::{Change, Entity, Relation as CorpusRelation, Selector, Value};
    use dialog_credentials::Credential;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::attribute::Relation;
    use dialog_query::query::Output as _;
    use dialog_query::rule::DeductiveRuleDescriptor;
    use dialog_query::types::Any;
    use dialog_query::{
        AttributeStatement, Cardinality, ConceptConclusion, ConceptDescriptor, ConceptQuery,
        DeductiveRule, Parameters, Term,
    };
    use dialog_storage::provider::storage::VolatileSpace;
    use futures_util::StreamExt as _;
    use std::slice::from_ref;

    /// What a round of induction may succeed among the rows its view
    /// reads of a cell: a stored claim and the commit's own write bound
    /// for the primary, an earlier round's included. A row a layer's
    /// share holds, or the loopback (`channel:`), a transient, is read
    /// and is no claim a write succeeds.
    #[dialog_common::test]
    async fn it_succeeds_the_commits_own_writes_and_no_transient_or_share() -> Result<()> {
        use crate::repository::branch::session::{QueryEnv, shared_metadata};
        use crate::repository::source::Live;
        use crate::{Staged, channel_layer};
        use dialog_corpus::Update as _;
        use dialog_effects::authority::Identify;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let the: CorpusRelation = "xyz.r/o".parse()?;
        let of: Entity = "x:1".parse()?;
        let text = |value: &str| Value::String(value.into());
        // Every write under many, so the view reads every row: a staged
        // write under one would hide the stored claim it is to succeed.
        let many = dialog_corpus::Cardinality::Many;

        let mut stored = dialog_corpus::Changes::new();
        stored.associate(the.clone(), of.clone(), text("stored"), many);
        branch
            .transaction()
            .assert(stored)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let mut written = dialog_corpus::Changes::new();
        written.associate(the.clone(), of.clone(), text("written"), many);
        let mut transient = dialog_corpus::Changes::new();
        transient.associate(the.clone(), of.clone(), text("transient"), many);
        let mut shared = dialog_corpus::Changes::new();
        shared.associate(the.clone(), of.clone(), text("shared"), many);

        let view = Live::from(&branch).pin();
        let identity = Identify.perform(&operator).await?;
        let metadata = shared_metadata(from_ref(&view), &identity);
        let round = QueryEnv::new(vec![view.into_source()], metadata, &operator).with_layers(vec![
            Staged::from(written),
            Staged::from(transient).in_layer(channel_layer()),
            Staged::from(shared).in_layer("session:state".parse()?),
        ]);

        let mut read: Vec<(String, bool)> = super::claims_of(&round, &the, &of)
            .await?
            .into_iter()
            .map(|candidate| (format!("{:?}", candidate.value), candidate.claim))
            .collect();
        read.sort();
        let transient_read = read.iter().find(|(value, _)| value.contains("transient"));
        assert_eq!(
            transient_read,
            Some(&(format!("{:?}", text("transient")), false)),
            "the transient is read and is no claim"
        );
        assert!(
            read.iter()
                .filter(|(value, _)| value.contains("shared"))
                .all(|(_, claim)| !claim),
            "a layer's share is no claim"
        );
        let claims: Vec<&String> = read
            .iter()
            .filter(|(_, claim)| *claim)
            .map(|(value, _)| value)
            .collect();
        assert_eq!(
            claims,
            vec![
                &format!("{:?}", text("stored")),
                &format!("{:?}", text("written"))
            ],
            "the stored claim and the commit's own write are claims"
        );
        Ok(())
    }

    /// Two `last` writes of one cell in one transaction settle to the
    /// later one alone: the second succeeds the first, and the squash
    /// cancels the first's assertion against its retraction, so the
    /// commit carries one assertion and no tombstone.
    #[dialog_common::test]
    fn it_settles_two_last_writes_to_the_later_one() -> Result<()> {
        let edition = Edition::from(7u64);
        let mut cell = super::Cell::over(Vec::new());
        for value in [200u32, 300] {
            let change = Change::Assert(Value::UnsignedInt(value.into()), Cardinality::One);
            cell.judge(from_ref(&change), &super::Concluded::default());
            let written = cell.write(&change, &super::Concluded::default(), edition);
            cell.settled.extend(written);
        }
        assert_eq!(
            cell.settled,
            vec![
                Change::Assert(Value::UnsignedInt(200), dialog_corpus::Cardinality::Many),
                Change::Retract(Value::UnsignedInt(200)),
                Change::Assert(Value::UnsignedInt(300), dialog_corpus::Cardinality::Many),
            ]
        );
        assert_eq!(
            cell.squashed(),
            vec![Change::Assert(
                Value::UnsignedInt(300),
                dialog_corpus::Cardinality::Many
            )]
        );
        Ok(())
    }

    /// What the line holds of a cell: `value`, written at `edition`.
    fn claim(value: &str, edition: u64) -> super::Candidate {
        super::Candidate {
            value: Value::String(value.into()),
            standing: Some(super::Standing::new(Some((
                Edition::from(edition),
                [0; 32],
            )))),
            claim: true,
            derived: false,
        }
    }

    /// Writing again the value stored is no change where a read returns it,
    /// and lands where a rule deriving the cell raised an error: what a read
    /// returns is then not known, and the write must not be lost.
    #[dialog_common::test]
    fn it_lands_a_stored_value_where_a_rule_raised() -> Result<()> {
        let again = Change::Assert(Value::String("held".into()), Cardinality::One);
        let write = |concluded: &super::Concluded| {
            let mut cell = super::Cell::over(vec![claim("held", 1)]);
            cell.judge(from_ref(&again), concluded);
            cell.write(&again, concluded, Edition::from(7u64))
        };
        assert_eq!(write(&super::Concluded::default()), vec![]);
        let raised = super::Concluded {
            candidates: Vec::new(),
            raised: vec![super::Raised {
                rules: vec!["rule:1".parse()?],
                concludes: "doc/tag".parse()?,
                error: super::EvaluationError::UnboundVariable {
                    variable_name: "is".into(),
                },
            }],
        };
        assert_eq!(
            write(&raised),
            vec![Change::Assert(
                Value::String("held".into()),
                dialog_corpus::Cardinality::Many
            )]
        );
        Ok(())
    }

    /// A stored number and a rule's number that stand equal: a read returns
    /// the stored one, so writing through an integer type the number it reads
    /// as is no change, whichever value's hash is the greater. Settled by
    /// the hash, the write would replace the stored 4.3 by 4 where the
    /// rule's number wins. A candidate whose source is not known still ties
    /// by its value.
    #[dialog_common::test]
    fn it_keeps_a_stored_number_that_ties_with_a_rules() -> Result<()> {
        use dialog_corpus::ValueDataType;

        let standing = Some(super::Standing::new(Some((Edition::from(1u64), [0; 32]))));
        let stored = Value::Float(4.3);
        let write = Change::AssertThrough(Value::SignedInt(4), ValueDataType::SignedInt);
        let settle = |number: i128, derived: bool| {
            let mut cell = super::Cell::over(vec![super::Candidate {
                value: stored.clone(),
                standing: standing.clone(),
                claim: true,
                derived: false,
            }]);
            let concluded = super::Concluded {
                candidates: vec![super::Candidate {
                    value: Value::SignedInt(number),
                    standing: standing.clone(),
                    claim: false,
                    derived,
                }],
                raised: Vec::new(),
            };
            cell.write(&write, &concluded, Edition::from(7u64))
        };
        let mut greater = 0;
        for number in 9..60 {
            if Value::SignedInt(number).tiebreak() < stored.tiebreak() {
                continue;
            }
            greater += 1;
            assert_eq!(settle(number, true), vec![], "a rule's {number}");
            assert_ne!(settle(number, false), vec![], "a stored {number}");
        }
        assert!(greater > 0, "a number whose hash is the greater");
        Ok(())
    }

    /// A claim an earlier write of the transaction took out of the cell is
    /// not offered beside what is left: the cell holds an older "a" and a
    /// newer "b", and once "b" is retracted a read returns "a", so writing "a"
    /// is no change.
    #[dialog_common::test]
    fn it_offers_no_claim_the_transaction_took_out() -> Result<()> {
        let edition = Edition::from(7u64);
        let rows = || vec![claim("a", 1), claim("b", 2)];
        let mut cell = super::Cell::over(rows());
        let retract = Change::Retract(Value::String("b".into()));
        cell.write(&retract, &super::Concluded::default(), edition);
        let concluded = super::Concluded {
            candidates: cell.beside(rows()),
            raised: Vec::new(),
        };
        let write = Change::Assert(Value::String("a".into()), Cardinality::One);
        cell.judge(from_ref(&write), &concluded);
        assert_eq!(cell.write(&write, &concluded, edition), vec![]);
        Ok(())
    }

    /// A write of `org/salary` under cardinality one: the statement a
    /// field of that cardinality writes.
    fn salary(of: &Entity, value: u32) -> AttributeStatement {
        AttributeStatement {
            the: Relation::from(
                "org/salary"
                    .parse::<CorpusRelation>()
                    .expect("an attribute"),
            ),
            of: of.clone(),
            is: Value::UnsignedInt(value.into()),
            cardinality: Some(Cardinality::One),
        }
    }

    /// The live claims of `of`'s `org/salary` cell, sorted.
    async fn stored(
        branch: &Branch,
        operator: &dialog_peer::Peer<VolatileSpace, dialog_peer::Session>,
        of: &Entity,
    ) -> Result<Vec<u128>> {
        let selector = Selector::new().the("org/salary".parse()?).of(of.clone());
        let stream = branch.claims().select(selector).perform(operator).await?;
        let mut values: Vec<u128> = stream
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|item| item.and_then(|view| view.to_owned()))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter_map(|fact| match fact.is {
                Value::UnsignedInt(value) => Some(value),
                _ => None,
            })
            .collect();
        values.sort();
        Ok(values)
    }

    /// `org/salary` read for `of`.
    async fn read_last(
        branch: &Branch,
        operator: &dialog_peer::Peer<VolatileSpace, dialog_peer::Session>,
        of: &Entity,
    ) -> Result<Vec<u64>> {
        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:" }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let rows: Vec<ConceptConclusion> = branch
            .select(ConceptQuery { predicate, terms })
            .perform(operator)
            .try_vec()
            .await?;
        rows.iter()
            .map(|row| Ok(row.get::<u64>("salary")?))
            .collect()
    }

    /// A write under cardinality one succeeds the claim a read returns:
    /// the newest live claim is retracted beside the written value,
    /// whether the write is greater or smaller than it, so the cell
    /// holds one claim after each write and a read returns the latest.
    #[dialog_common::test]
    async fn it_succeeds_the_claim_a_read_returns() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;

        for (write, expected) in [(100u32, 100u128), (200, 200), (150, 150)] {
            branch
                .transaction()
                .assert(salary(&alice, write))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            assert_eq!(
                stored(&branch, &operator, &alice).await?,
                vec![expected],
                "writing {write} succeeds the elected claim"
            );
            assert_eq!(
                read_last(&branch, &operator, &alice).await?,
                vec![expected as u64]
            );
        }

        // Writing the value the cell already holds retracts nothing.
        branch
            .transaction()
            .assert(salary(&alice, 150))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![150]);
        Ok(())
    }

    /// Two writers succeed the same claim concurrently: each retracts
    /// the claim it observed and asserts its own, and the merge keeps
    /// both of theirs, among which every replica's read elects the same. No write is
    /// lost and no merge is refused.
    #[dialog_common::test]
    async fn it_keeps_both_claims_of_concurrent_successions() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let a = repo.branch("a").open().perform(&operator).await?;
        let b = repo.branch("b").open().perform(&operator).await?;
        let alice = Entity::new()?;

        a.transaction()
            .assert(salary(&alice, 100))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        b.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        assert_eq!(stored(&b, &operator, &alice).await?, vec![100]);

        a.transaction()
            .assert(salary(&alice, 200))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        b.transaction()
            .assert(salary(&alice, 300))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(stored(&a, &operator, &alice).await?, vec![200]);
        assert_eq!(stored(&b, &operator, &alice).await?, vec![300]);

        let mut quiesced = false;
        for _ in 0..4 {
            let pulled_a = a
                .pull(crate::Download::MinimalRanges)
                .from(&b)
                .perform(&operator)
                .await?;
            let pulled_b = b
                .pull(crate::Download::MinimalRanges)
                .from(&a)
                .perform(&operator)
                .await?;
            if pulled_a.is_none() && pulled_b.is_none() {
                quiesced = true;
                break;
            }
        }
        assert!(quiesced, "mutual pulls reach a fixed point");
        assert_eq!(
            stored(&a, &operator, &alice).await?,
            vec![200, 300],
            "both successions stand; the claim both observed is gone"
        );
        // The two successions are concurrent: which is newest is
        // decided by their versions, the same way on every replica.
        let read = read_last(&a, &operator, &alice).await?;
        assert!(read == vec![200] || read == vec![300], "{read:?}");
        assert_eq!(read_last(&b, &operator, &alice).await?, read);
        Ok(())
    }

    /// A candidate a rule derives is not a claim, and changes nothing of
    /// what a write succeeds: where a read resolves to it, a write
    /// succeeds the newest stored claim beneath it, as it does once the
    /// candidate is gone.
    #[dialog_common::test]
    async fn it_succeeds_the_stored_claim_beneath_a_derived_candidate() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;

        // `org/salary(x) := bonus :- org/bonus(x) = bonus`.
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "salary": { "the": "org/salary", "as": "natural:" }
            }},
            "when": [{
                "assert": { "with": {
                    "bonus": { "the": "org/bonus", "as": "natural:" }
                }},
                "where": {
                    "this": { "?": { "name": "this" } },
                    "bonus": { "?": { "name": "salary" } }
                }
            }]
        }))?;
        let rule: DeductiveRule = descriptor.compile()?;
        // The bonus is stored after the salary, so what the rule derives
        // from it is the newer and a read resolves to it. Of the two in one
        // commit the stored salary would be read (#2149).
        branch
            .transaction()
            .assert(&rule)
            .assert(salary(&alice, 100))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch
            .transaction()
            .assert(dialog_query::the!("org/bonus").of(alice.clone()).is(500u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(read_last(&branch, &operator, &alice).await?, vec![500]);

        branch
            .transaction()
            .assert(salary(&alice, 200))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            stored(&branch, &operator, &alice).await?,
            vec![200],
            "the write succeeds the stored claim, though the read elected the derived candidate"
        );
        assert_eq!(
            read_last(&branch, &operator, &alice).await?,
            vec![200],
            "the derived candidate stands, and the write is newer"
        );

        // Once the derived candidate is gone, the newest stored claim
        // is what a read returns, and a write succeeds it.
        branch
            .transaction()
            .retract(dialog_query::the!("org/bonus").of(alice.clone()).is(500u32))
            .assert(salary(&alice, 150))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            stored(&branch, &operator, &alice).await?,
            vec![150],
            "the write succeeds the stored claim the read now elects"
        );
        Ok(())
    }

    /// A stored claim and a derived candidate that stand equal: a read
    /// returns the stored one, whichever value's hash is the greater
    /// (#2149), and a write succeeds it.
    #[dialog_common::test]
    async fn it_reads_a_stored_claim_over_a_derived_candidate_that_ties_with_it() -> Result<()> {
        use std::cmp::Ordering;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "salary": { "the": "org/salary", "as": "natural:" }
            }},
            "when": [{
                "assert": { "with": {
                    "bonus": { "the": "org/bonus", "as": "natural:" }
                }},
                "where": {
                    "this": { "?": { "name": "this" } },
                    "bonus": { "?": { "name": "salary" } }
                }
            }]
        }))?;
        let rule: DeductiveRule = descriptor.compile()?;
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let hash = |number: u32| Value::UnsignedInt(number.into()).tiebreak();
        let mut greater = 0;
        let mut lesser = 0;
        for bonus in 500u32..540 {
            match hash(bonus).cmp(&hash(100)) {
                Ordering::Greater if greater < 2 => greater += 1,
                Ordering::Less if lesser < 2 => lesser += 1,
                _ => continue,
            }
            let alice = Entity::new()?;
            branch
                .transaction()
                .assert(salary(&alice, 100))
                .assert(dialog_query::the!("org/bonus").of(alice.clone()).is(bonus))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            assert_eq!(
                read_last(&branch, &operator, &alice).await?,
                vec![100],
                "the stored claim stands over the candidate {bonus} of the same commit"
            );
            branch
                .transaction()
                .assert(salary(&alice, 200))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            assert_eq!(stored(&branch, &operator, &alice).await?, vec![200]);
            assert_eq!(read_last(&branch, &operator, &alice).await?, vec![200]);
        }
        assert_eq!(
            (greater, lesser),
            (2, 2),
            "candidates on both sides of the stored value's hash"
        );
        Ok(())
    }

    /// `org/salary` read for `of` under `cardinality`, every row.
    async fn read_under(
        branch: &Branch,
        operator: &dialog_peer::Peer<VolatileSpace, dialog_peer::Session>,
        of: &Entity,
        cardinality: &str,
    ) -> Result<Vec<u64>> {
        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:", "cardinality": cardinality }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let rows: Vec<ConceptConclusion> = branch
            .select(ConceptQuery { predicate, terms })
            .perform(operator)
            .try_vec()
            .await?;
        let mut read: Vec<u64> = rows
            .iter()
            .map(|row| row.get::<u64>("salary"))
            .collect::<Result<_, _>>()?;
        read.sort();
        Ok(read)
    }

    /// An `org/salary` fact for `of`, as a session asserts it into the
    /// overlay.
    fn session_salary(of: &Entity, value: u32) -> AttributeStatement {
        salary(of, value)
    }

    /// The session overlay is the newest facts: an overlay row wins a
    /// `last` read over the committed claim of its cell. A write succeeds
    /// the committed claim, the newest its own layer stores, and leaves
    /// the overlay row, since a commit never takes back what only the
    /// session put there. The written claim is what a `last` read elects
    /// once the session drops its row.
    #[dialog_common::test]
    async fn it_leaves_an_overlay_row_a_last_read_elects() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let last = |value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(&alice, value)
        };
        branch
            .transaction()
            .assert(last(300))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.overlay().assert(session_salary(&alice, 500))?;
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![500],
            "the overlay row is the newest fact of the cell"
        );

        branch
            .transaction()
            .assert(last(400))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            stored(&branch, &operator, &alice).await?,
            vec![400],
            "the write succeeds the committed claim, though the read elected the overlay row"
        );
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![500],
            "the overlay row still stands above the written claim"
        );
        assert_eq!(
            read_under(&branch, &operator, &alice, "many").await?,
            vec![400, 500]
        );

        branch.overlay().clear();
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![400],
            "with the session row gone the written claim is the newest"
        );
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![400]);
        Ok(())
    }

    /// A transaction reads the overlay above its own writes, as a read
    /// after its commit will: the overlay row stays the newest fact.
    /// A transaction's writes under cardinality one read back through
    /// the transaction, by entity and over the whole relation, on a line
    /// holding nothing of them; a cell written twice reads as its later
    /// write alone, and a value written back after another reads once.
    #[dialog_common::test]
    async fn it_reads_its_own_choosing_writes_on_an_empty_line() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let last = |of: &Entity, value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(of, value)
        };
        let carol: Entity = "id:carol".parse()?;
        let transaction = branch
            .transaction()
            .assert(last(&alice, 10))
            .assert(last(&bob, 20))
            .assert(last(&bob, 21))
            .assert(last(&carol, 30))
            .assert(last(&carol, 40))
            .assert(last(&carol, 30));

        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:" }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(alice.clone()));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(ConceptQuery {
                predicate: predicate.clone(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        let read: Vec<u64> = rows
            .iter()
            .map(|row| row.get::<u64>("salary"))
            .collect::<Result<_, _>>()?;
        assert_eq!(read, vec![10], "alice's write reads by entity");

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(ConceptQuery { predicate, terms })
            .perform(&operator)
            .try_vec()
            .await?;
        let mut read: Vec<(String, u64)> = rows
            .iter()
            .map(|row| Ok((row.entity().to_string(), row.get::<u64>("salary")?)))
            .collect::<Result<_>>()?;
        read.sort();
        assert_eq!(
            read,
            vec![
                ("id:alice".to_string(), 10),
                ("id:bob".to_string(), 21),
                ("id:carol".to_string(), 30)
            ],
            "every write reads over the relation: a cell by its later write, a value written back once"
        );
        Ok(())
    }

    /// A value the line holds, retracted and written back under
    /// cardinality one in one transaction, reads through the transaction
    /// once, and the commit keeps it; one retracted and replaced reads as
    /// the replacement, and the commit lands that.
    #[dialog_common::test]
    async fn it_keeps_a_value_written_back_after_its_retraction() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let last = |of: &Entity, value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(of, value)
        };
        branch
            .transaction()
            .assert(last(&alice, 10))
            .assert(last(&bob, 20))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let transaction = branch
            .transaction()
            .retract(last(&alice, 10))
            .assert(last(&alice, 10))
            .retract(last(&bob, 20))
            .assert(last(&bob, 25));
        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:", "cardinality": "many" }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(ConceptQuery {
                predicate: predicate.clone(),
                terms: terms.clone(),
            })
            .perform(&operator)
            .try_vec()
            .await?;
        let mut read: Vec<(String, u64)> = rows
            .iter()
            .map(|row| Ok((row.entity().to_string(), row.get::<u64>("salary")?)))
            .collect::<Result<_>>()?;
        read.sort();
        assert_eq!(
            read,
            vec![("id:alice".to_string(), 10), ("id:bob".to_string(), 25)],
            "the transaction reads the value written back once, and the replacement"
        );

        transaction.commit().publish().perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![10]);
        assert_eq!(stored(&branch, &operator, &bob).await?, vec![25]);
        Ok(())
    }

    /// A whole number a cell holds, written again as a signed one, reads as
    /// itself through the transaction and after it. The store reads a signed
    /// 1 back as the natural 1, which is the same claim: it is neither
    /// succeeded by the write nor lost where the transaction takes it back
    /// first, under either cardinality.
    #[dialog_common::test]
    async fn it_keeps_a_whole_number_written_again() -> Result<()> {
        use futures_util::TryStreamExt;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let cardinalities = [Cardinality::One, Cardinality::Many];
        for (at, cardinality) in cardinalities.into_iter().enumerate() {
            let branch = repo.branch(format!("main-{at}"));
            let branch = branch.open().perform(&operator).await?;
            let count = |of: &str, value: i128| -> Result<AttributeStatement> {
                Ok(AttributeStatement {
                    of: of.parse()?,
                    is: Value::SignedInt(value),
                    cardinality: Some(cardinality),
                    ..salary(&"id:any".parse()?, 0)
                })
            };
            let items = ["id:again", "id:back", "id:gone", "id:less"];
            let mut first = branch.transaction();
            for of in items {
                let value = if of == "id:less" { -1 } else { 1 };
                first = first.assert(count(of, value)?);
            }
            first.commit().publish().perform(&operator).await?;

            let transaction = branch
                .transaction()
                .assert(count("id:again", 1)?)
                .retract(count("id:back", 1)?)
                .assert(count("id:back", 1)?)
                .assert(count("id:gone", 1)?)
                .retract(count("id:gone", 1)?)
                .assert(count("id:less", -1)?);
            let kept = [("id:again", 1), ("id:back", 1), ("id:less", -1)];
            let kept = kept.map(|(of, value)| (of.to_string(), value));
            for spelled in ["one", "many"] {
                let predicate: ConceptDescriptor =
                    serde_json::from_value(serde_json::json!({ "with": {
                        "salary": { "the": "org/salary", "as": "integer:", "cardinality": spelled }
                    }}))?;
                let mut terms = Parameters::new();
                terms.insert("this".to_string(), Term::<Any>::var("this"));
                terms.insert("salary".to_string(), Term::<Any>::var("salary"));
                let query = ConceptQuery { predicate, terms };
                let rows: Vec<ConceptConclusion> = transaction
                    .query()
                    .select(query)
                    .perform(&operator)
                    .try_vec()
                    .await?;
                let mut read: Vec<(String, i64)> = rows
                    .iter()
                    .map(|row| Ok((row.entity().to_string(), row.get::<i64>("salary")?)))
                    .collect::<Result<_>>()?;
                read.sort();
                assert_eq!(
                    read, kept,
                    "written under {cardinality:?}, read as {spelled}"
                );
            }

            transaction.commit().publish().perform(&operator).await?;
            for of in items {
                let selector = Selector::new()
                    .the("org/salary".parse()?)
                    .of(of.parse::<Entity>()?);
                let rows = branch.claims().select(selector).perform(&operator).await?;
                let rows: Vec<_> = TryStreamExt::try_collect(rows).await?;
                let held = kept.iter().filter(|(kept, _)| kept == of).count();
                assert_eq!(rows.len(), held, "{of} after the commit, {cardinality:?}");
            }
        }
        Ok(())
    }

    /// A commit that installs a rule lands every other cell it writes
    /// under cardinality one: one written once, which the tree
    /// settles, and one written twice with one value, which the
    /// transactor settles to a single claim.
    #[dialog_common::test]
    async fn it_lands_choosing_writes_beside_a_rule_it_installs() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let last = |of: &Entity, value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(of, value)
        };
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "title": { "the": "org/title", "as": "text:" }
            }},
            "when": [{
                "assert": { "with": {
                    "level": { "the": "org/level", "as": "text:" }
                }},
                "where": {
                    "this": { "?": { "name": "this" } },
                    "level": { "?": { "name": "title" } }
                }
            }]
        }))?;
        let rule: DeductiveRule = descriptor.compile()?;
        branch
            .transaction()
            .assert(&rule)
            .assert(last(&alice, 10))
            .assert(last(&alice, 10))
            .assert(last(&bob, 20))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![10]);
        assert_eq!(stored(&branch, &operator, &bob).await?, vec![20]);

        // Written again with the same values, beside the rule again;
        // bob's cell written once more with another value, so its
        // writes are not one write repeated and settle here.
        branch
            .transaction()
            .assert(&rule)
            .assert(last(&alice, 10))
            .assert(last(&bob, 20))
            .assert(last(&bob, 20))
            .assert(last(&bob, 21))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![10]);
        assert_eq!(stored(&branch, &operator, &bob).await?, vec![21]);
        Ok(())
    }

    /// A read bounded on the value settles the cells it reaches by
    /// their entity and attribute: a succeeded claim is hidden from a
    /// read of its own value, though the write succeeding it wrote
    /// another.
    #[dialog_common::test]
    async fn it_hides_a_succeeded_claim_from_a_read_of_its_value() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        let last = |of: &Entity, value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(of, value)
        };
        branch
            .transaction()
            .assert(last(&alice, 10))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let transaction = branch.transaction().assert(last(&alice, 11));
        let read = |value: u32| {
            let predicate: ConceptDescriptor =
                serde_json::from_value(serde_json::json!({ "with": {
                    "salary": { "the": "org/salary", "as": "natural:", "cardinality": "many" }
                }}))
                .expect("a descriptor");
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Any>::var("this"));
            terms.insert(
                "salary".to_string(),
                Term::<Any>::Constant(Value::UnsignedInt(value.into())),
            );
            ConceptQuery { predicate, terms }
        };
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(read(10))
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(rows.is_empty(), "the succeeded claim is hidden by value");
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(read(11))
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(rows.len(), 1, "the write reads by value");
        Ok(())
    }

    /// A write under cardinality one reads, through its transaction,
    /// as the commit will leave the cell: the line's claim it succeeds
    /// is gone from an `all` read, and a write of the value the line
    /// holds reads that claim once. A read of another cell settles
    /// nothing of this one.
    #[dialog_common::test]
    async fn it_reads_a_succession_as_the_commit_leaves_it() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let last = |of: &Entity, value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(of, value)
        };
        branch
            .transaction()
            .assert(last(&alice, 10))
            .assert(last(&bob, 20))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let transaction = branch
            .transaction()
            .assert(last(&alice, 11))
            .assert(last(&bob, 20));
        let read = |of: &Entity| {
            let predicate: ConceptDescriptor =
                serde_json::from_value(serde_json::json!({ "with": {
                    "salary": { "the": "org/salary", "as": "natural:", "cardinality": "many" }
                }}))
                .expect("a descriptor");
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
            terms.insert("salary".to_string(), Term::<Any>::var("salary"));
            ConceptQuery { predicate, terms }
        };
        let salaries = |rows: Vec<ConceptConclusion>| -> Result<Vec<u64>> {
            let mut read: Vec<u64> = rows
                .iter()
                .map(|row| row.get::<u64>("salary"))
                .collect::<Result<_, _>>()?;
            read.sort();
            Ok(read)
        };
        let rows = transaction
            .query()
            .select(read(&alice))
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            salaries(rows)?,
            vec![11],
            "the succeeded claim is gone from an all read"
        );
        let rows = transaction
            .query()
            .select(read(&bob))
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(salaries(rows)?, vec![20], "the held value reads once");

        transaction.commit().publish().perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![11]);
        assert_eq!(stored(&branch, &operator, &bob).await?, vec![20]);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_reads_the_overlay_above_its_own_writes() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let last = |value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(&alice, value)
        };
        branch
            .transaction()
            .assert(last(300))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.overlay().assert(session_salary(&alice, 500))?;

        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:" }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(alice.clone()));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let transaction = branch.transaction().assert(last(400));
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(ConceptQuery { predicate, terms })
            .perform(&operator)
            .try_vec()
            .await?;
        let read: Vec<u64> = rows
            .iter()
            .map(|row| row.get::<u64>("salary"))
            .collect::<Result<_, _>>()?;
        assert_eq!(read, vec![500], "the overlay row outranks the staged write");

        transaction.commit().publish().perform(&operator).await?;
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![500]
        );
        Ok(())
    }

    /// Writing the value the overlay holds still lands it: the overlay
    /// row is not a claim of the line, so the cell does not hold the
    /// value yet, and the write stands once the session row is gone.
    #[dialog_common::test]
    async fn it_lands_a_value_only_the_overlay_holds() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let last = |value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(&alice, value)
        };
        branch
            .transaction()
            .assert(last(300))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.overlay().assert(session_salary(&alice, 400))?;
        branch
            .transaction()
            .assert(last(400))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![400]);
        branch.overlay().clear();
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![400]
        );
        Ok(())
    }

    /// A rule installed in the transaction that writes counts: what it
    /// derives stands at the commit, newer than the value stored, so
    /// writing that value again is a change. Both then stand at the commit,
    /// and of the two the stored one is read (#2149), whichever value is
    /// the greater. A settlement over the line alone would find nothing to
    /// write, and the derived one would be read.
    #[dialog_common::test]
    async fn it_sees_a_rule_the_same_transaction_installs() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "salary": { "the": "org/salary", "as": "natural:" }
            }},
            "when": [{
                "assert": { "with": {
                    "bonus": { "the": "org/bonus", "as": "natural:" }
                }},
                "where": {
                    "this": { "?": { "name": "this" } },
                    "bonus": { "?": { "name": "salary" } }
                }
            }]
        }))?;
        let rule: DeductiveRule = descriptor.compile()?;
        let mut read = Vec::new();
        for (written, derived) in [(100u32, 50u32), (50, 100)] {
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let alice = Entity::new()?;
            branch
                .transaction()
                .assert(salary(&alice, written))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch
                .transaction()
                .assert(&rule)
                .assert(
                    dialog_query::the!("org/bonus")
                        .of(alice.clone())
                        .is(derived),
                )
                .assert(salary(&alice, written))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            assert_eq!(
                stored(&branch, &operator, &alice).await?,
                vec![u128::from(written)]
            );
            read.push(read_last(&branch, &operator, &alice).await?);
        }
        assert_eq!(read, [vec![100], vec![50]], "the write is not lost");
        Ok(())
    }

    /// A transaction reads its own `last` write as the commit will: the
    /// staged row stands at the edition the commit mints, so it is
    /// elected over the committed claim, and a second write in the same
    /// transaction succeeds the first, which was never committed and
    /// leaves no trace.
    #[dialog_common::test]
    async fn it_reads_its_own_last_write_before_the_commit() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let last = |value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(&alice, value)
        };
        branch
            .transaction()
            .assert(last(100))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:" }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(alice.clone()));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let query = ConceptQuery { predicate, terms };

        let transaction = branch.transaction().assert(last(200)).assert(last(300));
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(query.clone())
            .perform(&operator)
            .try_vec()
            .await?;
        let read: Vec<u64> = rows
            .iter()
            .map(|row| row.get::<u64>("salary"))
            .collect::<Result<_, _>>()?;
        assert_eq!(read, vec![300], "the transaction reads its latest write");

        transaction.commit().publish().perform(&operator).await?;
        assert_eq!(
            stored(&branch, &operator, &alice).await?,
            vec![300],
            "the committed claim is succeeded and the superseded staged write is gone"
        );
        Ok(())
    }

    /// A value asserted under `all`, succeeded by a `last` write of the
    /// cell and asserted again, all in one transaction, stands beside
    /// the `last` value when the transaction commits, as it does when
    /// the writes commit one by one: the three writes the fact fuzz
    /// reduced to, and the four it first failed on.
    #[dialog_common::test]
    async fn it_keeps_a_value_asserted_again_after_a_last_write_succeeded_it() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let alice = Entity::new()?;
        let programs = [
            vec![Write::All(100), Write::Last(200), Write::All(100)],
            vec![
                Write::All(100),
                Write::Last(200),
                Write::Last(300),
                Write::All(100),
            ],
        ];
        for (at, program) in programs.iter().enumerate() {
            let (one, each) = commit_both_ways(
                &repo,
                &operator,
                &alice,
                &format!("reassert-{at}"),
                &[],
                program,
            )
            .await?;
            assert_eq!(
                one, each,
                "{program:?}: one transaction against one commit per write"
            );
            assert!(
                one.contains(&100),
                "{program:?}: the value asserted again stands"
            );
        }
        Ok(())
    }

    /// A retraction of a value asserted earlier in the transaction does
    /// not cancel that assertion when a `last` write between the two
    /// succeeded it: the `last` write succeeds the value the transaction
    /// asserted, as committed one by one, and the line's claim stands.
    #[dialog_common::test]
    async fn it_succeeds_a_value_the_transaction_retracts_afterwards() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let alice = Entity::new()?;
        let (one, each) = commit_both_ways(
            &repo,
            &operator,
            &alice,
            "retract-after-succession",
            &[Write::Last(50)],
            &[Write::All(100), Write::Last(200), Write::Retract(100)],
        )
        .await?;
        assert_eq!(
            each,
            vec![50, 200],
            "one commit per write keeps the line's claim"
        );
        assert_eq!(
            one, each,
            "one transaction leaves what one commit per write leaves"
        );
        Ok(())
    }

    /// Random programs of `all` and `last` writes and retractions over
    /// one cell, split into a line committed one write per commit and a
    /// transaction: the transaction committed at once leaves the claims
    /// it leaves committed one write per commit. A `last` write is drawn
    /// only while the transaction holds at most one live claim of the
    /// cell: two claims one commit wrote stand equal, and which of them
    /// the write succeeds is the one thing a commit leaves open.
    #[dialog_common::test]
    async fn it_commits_a_cells_writes_at_once_as_one_by_one() -> Result<()> {
        const CASES: u64 = 2000;
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let alice = Entity::new()?;
        for case in 0..CASES {
            let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ case;
            let mut next = move |bound: u32| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                ((rng >> 32) as u32) % bound
            };
            let length = 2 + next(6) as usize;
            let split = next(length as u32 + 1) as usize;
            // The live claims, each with whether the transaction wrote it.
            let mut live: Vec<(u32, bool)> = Vec::new();
            let mut program = Vec::with_capacity(length);
            for at in 0..length {
                let staged = at >= split;
                let value = 100 * (1 + next(3));
                let staged_live = live.iter().filter(|(_, mine)| *mine).count();
                let write = match next(3) {
                    0 if !staged || staged_live <= 1 => {
                        // The newest live claim is the one it succeeds.
                        live.pop();
                        live.retain(|(held, _)| *held != value);
                        live.push((value, staged));
                        Write::Last(value)
                    }
                    2 => {
                        live.retain(|(held, _)| *held != value);
                        Write::Retract(value)
                    }
                    _ => {
                        live.retain(|(held, _)| *held != value);
                        live.push((value, staged));
                        Write::All(value)
                    }
                };
                program.push(write);
            }
            let (line, transaction) = program.split_at(split);
            let (one, each) = commit_both_ways(
                &repo,
                &operator,
                &alice,
                &format!("case-{case}"),
                line,
                transaction,
            )
            .await?;
            assert_eq!(
                one, each,
                "case {case}: line {line:?}, transaction {transaction:?}"
            );
        }
        Ok(())
    }

    /// One write of `org/salary`.
    #[derive(Clone, Copy, Debug)]
    enum Write {
        All(u32),
        Last(u32),
        Retract(u32),
    }

    /// Commits `line` one write per commit on two fresh branches named
    /// after `name`, then `transaction` as one transaction on the first
    /// and one write per commit on the second, and returns each branch's
    /// `org/salary` claims of `of`.
    async fn commit_both_ways(
        repo: &crate::Repository<Credential>,
        operator: &dialog_peer::Peer<VolatileSpace, dialog_peer::Session>,
        of: &Entity,
        name: &str,
        line: &[Write],
        transaction: &[Write],
    ) -> Result<(Vec<u128>, Vec<u128>)> {
        let statement = |write: Write| {
            let (value, cardinality) = match write {
                Write::All(value) | Write::Retract(value) => (value, Cardinality::Many),
                Write::Last(value) => (value, Cardinality::One),
            };
            AttributeStatement {
                cardinality: Some(cardinality),
                ..salary(of, value)
            }
        };
        fn write(
            transaction: crate::Transaction<&Branch>,
            statement: AttributeStatement,
            write: Write,
        ) -> crate::Transaction<&Branch> {
            match write {
                Write::Retract(_) => transaction.retract(statement),
                _ => transaction.assert(statement),
            }
        }
        let one = repo
            .branch(format!("{name}-one"))
            .open()
            .perform(operator)
            .await?;
        let each = repo
            .branch(format!("{name}-each"))
            .open()
            .perform(operator)
            .await?;
        for branch in [&one, &each] {
            for &step in line {
                write(branch.transaction(), statement(step), step)
                    .commit()
                    .publish()
                    .perform(operator)
                    .await?;
            }
        }
        if !transaction.is_empty() {
            transaction
                .iter()
                .fold(one.transaction(), |staged, &step| {
                    write(staged, statement(step), step)
                })
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        for &step in transaction {
            write(each.transaction(), statement(step), step)
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        Ok((
            stored(&one, operator, of).await?,
            stored(&each, operator, of).await?,
        ))
    }

    /// A write observes the writes before it in its transaction and
    /// none after: a many write after a one write stands beside it, and
    /// a one write after a many write succeeds the staged claim, the
    /// newest, leaving the committed ones the read never returned.
    #[dialog_common::test]
    async fn it_settles_a_cell_in_the_order_the_transaction_wrote_it() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let last = |value: u32| AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(&alice, value)
        };
        let all = |value: u32| AttributeStatement {
            cardinality: Some(Cardinality::Many),
            ..salary(&alice, value)
        };

        branch
            .transaction()
            .assert(last(50))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // `last(200)` observes {50} and succeeds it; `all(300)` comes
        // after and adds.
        branch
            .transaction()
            .assert(last(200))
            .assert(all(300))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![200, 300]);

        // `salary(150)` observes {200, 300, 400}: 400 was written before
        // it in this transaction and is the newest, so it is what the
        // write succeeds; 200 and 300 stay.
        branch
            .transaction()
            .assert(all(400))
            .assert(salary(&alice, 150))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            stored(&branch, &operator, &alice).await?,
            vec![150, 200, 300],
            "the staged claim the read elected is gone, the others stand"
        );
        Ok(())
    }

    /// A transaction reads what its commit will leave: a write below
    /// the committed claim succeeds it, and a read over the
    /// transaction already returns the write alone.
    #[dialog_common::test]
    async fn it_reads_a_write_as_the_commit_will_settle_it() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(salary(&alice, 200))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let transaction = branch.transaction().assert(salary(&alice, 150));
        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:", "cardinality": "many" }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(alice.clone()));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let rows: Vec<ConceptConclusion> = transaction
            .query()
            .select(ConceptQuery { predicate, terms })
            .perform(&operator)
            .try_vec()
            .await?;
        let mut claims: Vec<u64> = rows
            .iter()
            .map(|row| row.get::<u64>("salary"))
            .collect::<Result<_, _>>()?;
        claims.sort();
        assert_eq!(
            claims,
            vec![150],
            "the claim the write succeeds is gone from the transaction's own view"
        );

        transaction.commit().publish().perform(&operator).await?;
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![150]);
        Ok(())
    }

    /// A write under cardinality one succeeds the claim a read returns:
    /// of two live claims, the newer. The older stays; a read returns
    /// the write afterwards, since it is newer than both.
    #[dialog_common::test]
    async fn it_succeeds_the_newest_claim_under_last() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;

        // Two claims written under cardinality many, one revision apart, so
        // the second is the newer.
        for value in [100u32, 200] {
            branch
                .transaction()
                .assert(dialog_query::the!("org/salary").of(alice.clone()).is(value))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![100, 200]);

        let last = AttributeStatement {
            cardinality: Some(Cardinality::One),
            ..salary(&alice, 150)
        };
        branch
            .transaction()
            .assert(last)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            stored(&branch, &operator, &alice).await?,
            vec![100, 150],
            "the newer claim is succeeded, the older stays"
        );

        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "org/salary", "as": "natural:" }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(alice.clone()));
        terms.insert("salary".to_string(), Term::<Any>::var("salary"));
        let rows: Vec<ConceptConclusion> = branch
            .select(ConceptQuery { predicate, terms })
            .perform(&operator)
            .try_vec()
            .await?;
        let read: Vec<u64> = rows
            .iter()
            .map(|row| row.get::<u64>("salary"))
            .collect::<Result<_, _>>()?;
        assert_eq!(read, vec![150], "a last read returns the write");
        Ok(())
    }
}
