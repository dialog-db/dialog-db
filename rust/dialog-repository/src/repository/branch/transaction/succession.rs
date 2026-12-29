//! Succession of a claim under cardinality one, settled at commit and
//! in a transaction's own reads.
//!
//! A write through an attribute of cardinality one succeeds the claim
//! the attribute stands for: the newest candidate, the one a read
//! returns, over what the write observed. That is a transactional
//! guarantee: a write observes the line and the writes before it in its
//! own transaction, in order, and succeeds whatever a reader at that
//! point would have observed. A write under cardinality many asserts
//! and succeeds nothing. An inductive rule's head observes the round
//! view it fired on.
//!
//! What a read returns depends on the line and on the rules deriving
//! the relation, so the statement records a [`Cardinality`] and the
//! settlement runs here, over the transaction's ordered log: each write
//! is replayed in order over the claims the line holds for its cell;
//! a succession elects among the live claims and the candidates rules
//! derive at that point, retracts the stored claim it elects, and adds
//! its value. A derived candidate is not a claim: when the read elects
//! a derived value nothing is retracted, and the write stands beside it
//! as one more candidate. Writing a value the cell already holds writes
//! nothing. At commit, a cell no rule derives is left to the tree,
//! which elects among the cell's stored claims in the descent that
//! writes the value ([`dialog_corpus::Instruction::Assert`] under
//! [`Cardinality::One`]); the settlement here is for the cells rules
//! derive, whose candidates the tree cannot see, and for a
//! transaction's own reads. What a cell's writes settle to is squashed
//! as one commit's writes are: an assertion a later retraction cancels
//! leaves only the retraction, so a claim that lived only inside the
//! transaction leaves no tombstone. The same settlement runs for a
//! transaction's own reads, so a read over the transaction sees what
//! the commit will leave.

use super::induce::held::HeldClaims;
use super::retractions::RetractionOutcome;
use crate::placement::{is_channel, is_session};
use crate::repository::CellSettlement;
use crate::repository::branch::session::{Composite, Erased, QueryEnv};
use crate::repository::staged::squash;
use crate::rules::derives_attr;
use crate::{CommitError, Ephemeral, Staged, memory_layer};
use dialog_capability::Provider;
use dialog_corpus::history::Edition;
use dialog_corpus::{
    Change, Changes, DialogCorpusError, Entity, Fact, FactView, HeldValues,
    Relation as CorpusRelation, Select, Selector, Settled, Value, ValueDataType,
};
use dialog_query::Application as _;
use dialog_query::attribute::{AttributeDescriptor, Relation, The};
use dialog_query::query::Output as _;
use dialog_query::rule::statement::Reach;
use dialog_query::source::SelectRules;
use dialog_query::types::Any;
use dialog_query::{
    Binding, Cardinality, ConceptDescriptor, ConceptFieldDescriptor, ConceptQuery, EvaluationError,
    Match, Parameters, Standing, Term,
};
use futures_util::TryStreamExt;
use futures_util::future::{try_join, try_join_all};
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::fmt::Display;

/// Settle a transaction's writes for its commit against `sources`,
/// read with `overlay`. A write under cardinality one succeeds the
/// newest claim. Where no rule is involved and the session
/// overlay holds none of the cells, the tree sees every candidate: the
/// batch passes through as written, and the tree elects in the descent
/// that lands each write, in the order every election shares. Otherwise
/// the [`ReadSettlement`] a read of the transaction keeps settles every
/// write, over the line and the writes before it, in the order the
/// transaction made them, so the commit applies what the transaction
/// read.
#[tracing::instrument(skip_all, name = "settle")]
pub(crate) async fn settle(
    composite: Composite,
    overlay: Ephemeral,
    staged: &Staged,
    env: &Erased<'_>,
) -> Result<Changes, CommitError> {
    if !staged.has_successions() {
        return Ok(staged.export());
    }

    // What every write observed of the line: its claims, read once per
    // cell a succession writes.
    let line = QueryEnv::over(composite.clone(), overlay.clone(), env);
    // A commit leaves a cell to the tree unless the tree cannot see
    // every candidate the read elects among: a rule derives the
    // relation (one the line knows, or one this transaction installs,
    // which the line cannot know yet and the settlement below reads
    // through the writes before each succession), or the session
    // overlay holds the cell.
    if !staged.holds_rules() {
        let mut relations: Vec<&CorpusRelation> = Vec::new();
        let mut unseen = false;
        for (the, of, change) in staged.log() {
            if !change.elects() {
                continue;
            }
            if !relations.contains(&the) {
                relations.push(the);
            }
            if overlay_holds(&composite, the, of) {
                unseen = true;
                break;
            }
        }
        if !unseen {
            for the in relations {
                if rules_derive(&line, the).await? {
                    unseen = true;
                    break;
                }
            }
        }
        if !unseen {
            return Ok(staged.export());
        }
    }
    // Some write needs the transactor: the settlement a read of the
    // transaction keeps, advanced over the whole log. A read under the
    // same observation of the lines has settled a prefix of it already.
    let observed = line.observation();
    let mut settlement = staged
        .take_settlement(&observed)
        .unwrap_or_else(|| ReadSettlement::new(line.pending_edition()));
    settlement
        .advance(&composite, &overlay, staged, env)
        .await?;
    // The settled cells replace the writes the export passes through.
    let mut settled = staged.export();
    for ((the, of), cell) in &settlement.cells {
        settled.take_cell(the, of);
        settled.put_cell(the.clone(), of.clone(), cell.clone().squashed());
    }
    staged.put_settlement(&observed, settlement);
    Ok(settled)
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
}

impl ReadSettlement {
    pub(crate) fn new(edition: Edition) -> Self {
        Self {
            edition,
            upto: 0,
            cells: HashMap::new(),
            prefix: Staged::default(),
            derives: Derives::default(),
        }
    }

    /// Settle the writes `layer` logs past [`upto`](Self::upto), against
    /// the lines read with `overlay`.
    #[tracing::instrument(skip_all, name = "settle_cell")]
    pub(crate) async fn advance(
        &mut self,
        composite: &Composite,
        overlay: &Ephemeral,
        layer: &Staged,
        env: &Erased<'_>,
    ) -> Result<(), CommitError> {
        let log = layer.log();
        if self.upto >= log.len() {
            return Ok(());
        }
        let line = QueryEnv::over(composite.clone(), overlay.clone(), env);
        // A share lands in the layer it names, which elects among its own
        // rows of a cell, as the commit settles it: a row another layer
        // holds is no claim it succeeds. The primary's writes are settled
        // against every layer's claims, as the commit settles them.
        let within = layer.layer().filter(|layer| **layer != memory_layer());
        for index in self.upto..log.len() {
            let (the, of, change) = &log[index];
            let key = (the.clone(), of.clone());
            if !self.cells.contains_key(&key) {
                if !change.elects() {
                    // A cell no cardinality one write has written yet: the
                    // write settles to itself.
                    self.derives.gained(the, change);
                    self.prefix.apply_change(the, of, change);
                    continue;
                }
                // The cell's claims as the line holds them in `within`,
                // with the cell's earlier writes, all settling to
                // themselves, replayed over them.
                let mut cell = Cell::over(claims_in(&line, the, of, within).await?);
                for (earlier_the, earlier_of, earlier) in &log[..index] {
                    if earlier_the == the && earlier_of == of {
                        let written = cell.stage(earlier, &[], self.edition)?;
                        cell.settled.extend(written);
                    }
                }
                self.cells.insert(key.clone(), cell);
            }
            let derived = match change.elects() {
                true if self.derives.at(&line, the).await? => {
                    let view = QueryEnv::over(composite.clone(), overlay.clone(), env)
                        .with_layers(vec![self.prefix.clone()]);
                    let candidates = derived_candidates(&view, the, of).await?;
                    drop(view);
                    candidates
                }
                _ => Vec::new(),
            };
            let cell = self.cells.get_mut(&key).expect("cell loaded above");
            for written in cell.stage(change, &derived, self.edition)? {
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
        Some(settlement)
    }
}

/// Settle every succession `head` holds against `view`, the round view
/// an inductive rule fired on, which is what its head observed: the
/// claims the view holds, the writes before it in the round included,
/// and the candidates rules derive through it. A write the cell already
/// reads as settles to nothing, and the claim it reads is noted in
/// `held_claims` with the value written ([`HeldClaims::hold`]).
pub(crate) async fn resolve_against(
    view: &QueryEnv<'_>,
    head: &mut Changes,
    held_claims: &mut HeldClaims,
) -> Result<(), CommitError> {
    let cells = head.cells_with_successions();
    if cells.is_empty() {
        return Ok(());
    }
    let edition = view.pending_edition();
    for (the, of) in cells {
        let list = head.take_cell(&the, &of);
        let mut cell = Cell::over(claims_of(view, &the, &of).await?);
        let derived = derived_candidates(view, &the, &of).await?;
        for change in &list {
            let written = cell.write(change, &derived, edition)?;
            cell.settled.extend(written);
        }
        for (held, written) in cell.kept.drain(..) {
            held_claims.hold(None, &the, &of, held, &written);
        }
        head.put_cell(the, of, cell.squashed());
    }
    Ok(())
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
                }),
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
    let stratum = fact.is.stratum();
    let mut claims = claims_in(view, &fact.the, &fact.of, Some(layer)).await?;
    claims.retain(|claim| claim.value.stratum() == stratum);
    let contenders = claims
        .iter()
        .map(|claim| (&claim.value, claim.standing.as_ref()));
    Ok(match Cardinality::settle(contenders, &fact.is, lens) {
        Settled::Held(index) => Some(claims.swap_remove(index).value),
        Settled::Succeeds(_) => None,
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

/// The attribute concept over `the`, under which the rules deriving the
/// relation are found.
fn relation_predicate(the: &CorpusRelation) -> ConceptDescriptor {
    let attribute = AttributeDescriptor::over(
        The::Relation(Relation::from(the.clone())),
        "",
        Cardinality::Many,
        None,
    );
    ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(attribute))
}

/// Which relations rules derive as a commit's writes are settled in
/// order: those the line's rules derive, asked once per relation, and
/// those a rule the writes before installed derives, known by the
/// `derives` facts the settled prefix holds.
#[derive(Clone, Default)]
struct Derives {
    /// Whether the line's rules derive the relation, by attribute.
    line: HashMap<CorpusRelation, bool>,
    /// The `on:` entities of the rules the prefix installed.
    staged: HashSet<Entity>,
    /// The trigger entities each relation probes, by attribute.
    probes: HashMap<CorpusRelation, Vec<Entity>>,
}

impl Derives {
    /// Whether some rule derives `the` at this point of the settlement.
    async fn at(&mut self, line: &QueryEnv<'_>, the: &CorpusRelation) -> Result<bool, CommitError> {
        let known = match self.line.get(the) {
            Some(known) => *known,
            None => {
                let known = rules_derive(line, the).await?;
                self.line.insert(the.clone(), known);
                known
            }
        };
        if known {
            return Ok(true);
        }
        if self.staged.is_empty() {
            return Ok(false);
        }
        let probes = self
            .probes
            .entry(the.clone())
            .or_insert_with(|| Reach::of(&The::Relation(Relation::from(the.clone()))).probes());
        Ok(probes.iter().any(|probe| self.staged.contains(probe)))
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

/// Whether some rule `view` knows derives the relation `the` names:
/// read from the rule index alone, without assembling the relation's
/// bundle.
async fn rules_derive(view: &QueryEnv<'_>, the: &CorpusRelation) -> Result<bool, CommitError> {
    view.derives_key(the.as_str())
        .await
        .map_err(|error| CommitError::Succession(error.to_string()))
}

/// Every candidate a read of the relation sees for the entity through
/// `view`, when some rule derives the relation; nothing otherwise, as
/// the claims are then all there is. A derived one is what the read
/// offers beyond the claims.
async fn derived_candidates(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
) -> Result<Vec<Candidate>, CommitError> {
    let failed = |error: &dyn Display| CommitError::Succession(error.to_string());
    let predicate = relation_predicate(the);
    let rules = Provider::<SelectRules>::execute(view, predicate.clone())
        .await
        .map_err(|error| failed(&error))?;
    if rules.installed().is_empty() {
        return Ok(Vec::new());
    }
    let query = |predicate| {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
        terms.insert(
            ConceptDescriptor::VALUE.to_string(),
            Term::<Any>::var(ConceptDescriptor::VALUE),
        );
        ConceptQuery { terms, predicate }
    };
    let mut predicate = Some(predicate);
    let rows: Vec<Match> = view
        .setting_aside(|| {
            // The first run takes the predicate made above; a run again,
            // once a rule of a cycle the read went round is set aside,
            // makes it afresh.
            let predicate = predicate.take().unwrap_or_else(|| relation_predicate(the));
            Box::pin(
                query(predicate)
                    .evaluate(Match::new().seed(), view)
                    .try_vec(),
            )
        })
        .await
        .map_err(|error| match error {
            // The store's failure is the succession's.
            EvaluationError::Store(_) => failed(&error),
            // A layer standing at a claim this replica cannot read fails the
            // read, naming the layer and the block.
            EvaluationError::UnreadLayer {
                layer,
                tree,
                reason,
            } => CommitError::Fact(DialogCorpusError::UnreadLayer {
                layer,
                tree,
                reason,
            }),
            // What the rules deriving the cell raise is what a read of the
            // relation raises: a commit's rules set the match it settles
            // aside for it (see `induce`'s `Judge`).
            error => CommitError::Read(error),
        })?;
    Ok(rows
        .into_iter()
        .filter_map(|row| match row.get(ConceptDescriptor::VALUE) {
            Some(Binding::Present(value)) => Some(Candidate {
                value: value.clone(),
                standing: row
                    .standing_of(ConceptDescriptor::VALUE)
                    .or_else(|| row.standing()),
                claim: false,
            }),
            _ => None,
        })
        .collect())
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
        }
    }

    /// [`write`](Self::write), noting a value the write asserts.
    fn stage(
        &mut self,
        change: &Change,
        derived: &[Candidate],
        edition: Edition,
    ) -> Result<Vec<Change>, CommitError> {
        let written = self.write(change, derived, edition)?;
        if let Some(value) = change.asserted()
            && !written.is_empty()
            && !holds(&self.restaged, value)
        {
            self.restaged.push(value.clone());
        }
        Ok(written)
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
    /// a retraction removes one; an assertion under one elects the
    /// newest among the live claims and the derived candidates that are
    /// not claims, retracts the elected claim when it is one and adds
    /// its value, or adds nothing when the cell holds the value already.
    /// Returns what the write settles to.
    fn write(
        &mut self,
        change: &Change,
        derived: &[Candidate],
        edition: Edition,
    ) -> Result<Vec<Change>, CommitError> {
        // A staged claim stands as a reader sees it: at the commit's
        // edition, like every claim of one commit, so a tie among them
        // falls to the value, as it does in every read and in the tree.
        let staged = |value: &Value| Candidate {
            standing: Some(Standing::new(Some((edition, [0; 32])))),
            value: value.clone(),
            claim: true,
        };
        Ok(match change {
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
                // The claim a read returns, the newest, among the live
                // claims (the written value's own claim included, when
                // the cell holds it) and the derived candidates, of the
                // written value's stratum: a claim of another is a claim
                // of another relation, which the write succeeds none of.
                let stratum = value.stratum();
                let pool: Vec<&Candidate> = self
                    .live
                    .iter()
                    .chain(derived.iter().filter(|candidate| {
                        !self
                            .live
                            .iter()
                            .any(|claim| claim.value.same_number(&candidate.value))
                    }))
                    .filter(|candidate| candidate.value.stratum() == stratum)
                    .collect();
                // A read through the write's type returns a claim of the
                // written value's number: the write changes nothing, as an
                // integer 4 over a held 4.0 or 4.3 does (#1510); through no
                // type a 4 is written over 4.3 (#1145). An overlay row or a
                // derived candidate of the value is not a claim, and the
                // write lands beside it.
                let settled = Cardinality::settle(
                    pool.iter()
                        .map(|candidate| (&candidate.value, candidate.standing.as_ref())),
                    value,
                    change.lens(),
                );
                let elected = match settled {
                    Settled::Held(index) if pool[index].claim => {
                        let held = (pool[index].value.clone(), value.clone());
                        if !self.kept.contains(&held) {
                            self.kept.push(held);
                        }
                        return Ok(Vec::new());
                    }
                    Settled::Held(index) => Some(index),
                    Settled::Succeeds(index) => index,
                }
                .map(|index| (pool[index].value.clone(), pool[index].claim));
                let mut settled = Vec::with_capacity(2);
                if let Some((elected, true)) = elected {
                    self.live.retain(|claim| claim.value != elected);
                    settled.push(Change::Retract(elected));
                }
                // A claim of the written value the read did not return is
                // asserted again: the tree folds the commit's version into
                // it, so it stands past the claim it succeeds.
                self.live
                    .retain(|claim| !(claim.claim && claim.value.same_number(value)));
                self.live.push(staged(value));
                settled.push(Change::Assert(value.clone(), Cardinality::Many));
                settled
            }
        })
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
        use std::slice::from_ref;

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
            let written = cell.write(&change, &[], edition)?;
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

    /// A candidate a rule derives is not a claim: a write the read
    /// resolves to the derived candidate succeeds no stored claim and
    /// stands beside it, and once the candidate is gone a write
    /// succeeds the newest stored claim.
    #[dialog_common::test]
    async fn it_succeeds_stored_claims_only_beside_a_derived_candidate() -> Result<()> {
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
        branch
            .transaction()
            .assert(&rule)
            .assert(salary(&alice, 100))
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
            vec![100, 200],
            "the read elected the derived candidate, so no stored claim is succeeded"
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
            vec![100, 150],
            "the write succeeds the stored claim the read now elects"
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
    /// `last` read over the committed claim of its cell, and a write
    /// the read resolves to the overlay row retires nothing, since a
    /// commit never takes back what only the session put there. The
    /// written claim stands beside the committed one, and is what a
    /// `last` read elects once the session drops its row.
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
            vec![300, 400],
            "the read elected the overlay row, so no stored claim is succeeded"
        );
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![500],
            "the overlay row still stands above the written claim"
        );
        assert_eq!(
            read_under(&branch, &operator, &alice, "many").await?,
            vec![300, 400, 500]
        );

        branch.overlay().clear();
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![400],
            "with the session row gone the written claim is the newest"
        );
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![300, 400]);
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
        assert_eq!(stored(&branch, &operator, &alice).await?, vec![300, 400]);
        branch.overlay().clear();
        assert_eq!(
            read_under(&branch, &operator, &alice, "one").await?,
            vec![400]
        );
        Ok(())
    }

    /// A rule installed in the transaction that writes counts: the
    /// derived candidate it brings wins the read, so the write succeeds
    /// nothing, where a settlement over the line alone would have
    /// retired the greatest stored claim.
    #[dialog_common::test]
    async fn it_sees_a_rule_the_same_transaction_installs() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(salary(&alice, 100))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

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
            .assert(dialog_query::the!("org/bonus").of(alice.clone()).is(500u32))
            .assert(salary(&alice, 150))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            stored(&branch, &operator, &alice).await?,
            vec![100, 150],
            "the derived candidate the transaction brings wins, so nothing is retired"
        );
        assert_eq!(read_last(&branch, &operator, &alice).await?, vec![500]);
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
