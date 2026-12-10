//! The parts a read electing across an ordered list of layers (see
//! [`Layering`](crate::attribute::Layering)) shares between its two
//! cardinalities: the rank of each layer a read names, the row the
//! cardinality-one window elects among, and the read of one cell that
//! settles which layer holds it.
//!
//! A read over listed layers reads them alone, in precedence order (an
//! [`Among`] not read apart, see [`ranked`]), so a claim two of them hold
//! comes out once, as the row of the higher ranked. Its rows carry the
//! index of their layer among those the read names ([`Layered::layers`]),
//! and a table read once per read gives each index its rank.
//!
//! It also holds the read of a set of layers, a list with no pick: with
//! its variable named, a row per layer holding the claim ([`layered`]);
//! with it blank, the set of the claims the listed layers hold, each once
//! ([`distinct_each`] for cardinality one).

use std::cmp::Ordering;
use std::collections::HashSet;
use std::pin::Pin;
use std::str::from_utf8;

use dialog_capability::Provider;
use dialog_corpus::{
    Among, Cause, DialogCorpusError, FactView, LayerIndex, Layered, SelectAmong, SelectIn,
};

use super::all::{AttributeQueryAll, Placement};
use super::only::{
    AttributeQueryOnly, Windowed, admitted, challenged, contend, elect, materialize_winner, reads,
    slide, unread,
};
use super::pipelined;
use crate::attribute::{LayerList, Relation};
use crate::corpus::{Constrained, Selector};
use crate::selection::{Match, Selection};
use crate::selective::Ranking;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Claim, Entity, EvaluationError, Term, Value, try_stream};

/// The rows of `selector`, each with its layer, read on the layers
/// `election` lists alone, in precedence order: a claim two of them hold
/// comes out once, as the row of the one ranked higher.
pub(super) async fn ranked<'a, Env>(
    env: &'a Env,
    election: &LayerList,
    selector: Selector<Constrained>,
) -> Result<Layered<'a>, DialogCorpusError>
where
    Env: crate::Scope<'a>,
{
    Provider::<SelectAmong<'_>>::execute(
        env,
        Among {
            selector,
            layers: election.precedence(),
            apart: false,
        },
    )
    .await
}

/// The rows of `selector`, each with its layer: read on the layers `set`
/// lists alone when the read lists a set of them, and on every layer
/// otherwise. A claim two listed layers hold comes out once from each
/// when the set names its variable, a read asking where each row came
/// from; with the variable blank the read is of the set of the layers'
/// claims, and it comes out once, as a read naming no layer reads it.
pub(super) async fn layered<'a, Env>(
    env: &'a Env,
    set: Option<&LayerList>,
    selector: Selector<Constrained>,
) -> Result<Layered<'a>, DialogCorpusError>
where
    Env: crate::Scope<'a>,
{
    match set {
        Some(set) => {
            Provider::<SelectAmong<'_>>::execute(
                env,
                Among {
                    selector,
                    layers: set.listed().to_vec(),
                    apart: !set.bind().is_blank(),
                },
            )
            .await
        }
        None => Provider::<SelectIn<'_>>::execute(env, selector).await,
    }
}

/// The rank of each layer a read names, by the index its rows carry: `0`
/// the highest ranked. A layer the election does not list ranks below
/// every listed one; the read takes no row of one.
pub(super) fn ranks(layers: &[Entity], election: &LayerList) -> Vec<usize> {
    layers
        .iter()
        .map(|layer| election.rank(layer).unwrap_or(usize::MAX))
        .collect()
}

/// A row of a read electing across listed layers: the row, the index of
/// the layer it was read from, and that layer's rank. Its cell is the
/// cell's rows on every listed layer, and of two rows of a cell the one
/// on the higher ranked layer stands; two on one layer elect as a read
/// of that layer alone elects.
pub(super) struct Ranked {
    pub(super) view: FactView,
    pub(super) at: LayerIndex,
    pub(super) rank: usize,
}

impl Ranked {
    /// The row `view`, read from the layer of index `at`, ranked by
    /// `ranks`.
    #[inline(always)]
    pub(super) fn new(view: FactView, at: LayerIndex, ranks: &[usize]) -> Self {
        let rank = ranks[usize::from(at)];
        Self { view, at, rank }
    }
}

impl Windowed for Ranked {
    #[inline(always)]
    fn view(&self) -> &FactView {
        &self.view
    }

    #[inline(always)]
    fn elect(
        self,
        challenger: Self,
        ranking: Option<&Ranking>,
        lens: Option<&Kind>,
    ) -> Result<Self, DialogCorpusError> {
        Ok(match self.rank.cmp(&challenger.rank) {
            Ordering::Less => self,
            Ordering::Greater => challenger,
            Ordering::Equal => {
                let Ranked { view, at, rank } = self;
                Ranked {
                    view: elect(ranking, lens, view, challenger.view)?,
                    at,
                    rank,
                }
            }
        })
    }

    #[inline(always)]
    fn into_parts(self) -> (FactView, Option<LayerIndex>) {
        (self.view, Some(self.at))
    }
}

/// The kind a read's value term declares, as a layer holding a cell is
/// judged by: its type alone, without the range or the conformance a
/// refinement adds, so a layer holds the cell whatever of it the read
/// then keeps.
pub(super) fn holding_lens(kind: Option<Kind>) -> Option<Kind> {
    kind.map(|kind| Kind::Primitive(kind.primitive_part()))
}

/// Whether `row` makes its layer one holding the cell: a claim a reader
/// can read, of a type `lens` reads.
#[inline(always)]
pub(super) fn holds(lens: Option<&Kind>, row: &FactView) -> bool {
    !unread(row) && reads(lens, row)
}

/// The cell `row` lies in: every claim of the row's relation on its
/// entity.
pub(super) fn cell_of(row: &FactView) -> Result<Selector<Constrained>, EvaluationError> {
    let text = |bytes: &[u8]| {
        from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|error| EvaluationError::Store(error.to_string()))
    };
    let the = text(&row.the_bytes()?)?
        .parse()
        .map_err(|error| EvaluationError::Store(format!("{error}")))?;
    let of = text(&row.of_bytes()?)?
        .parse()
        .map_err(|error| EvaluationError::Store(format!("{error}")))?;
    Ok(Selector::new().the(the).of(of))
}

/// The rank of the highest ranked listed layer holding `cell`, a read of
/// one cell: `None` when no listed layer holds it.
pub(super) async fn held_rank<'a, Env>(
    env: &'a Env,
    cell: Selector<Constrained>,
    election: &LayerList,
    lens: Option<&Kind>,
) -> Result<Option<usize>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    use futures_util::StreamExt as _;
    let Layered { layers, mut rows } = ranked(env, election, cell).await?;
    let ranks = ranks(&layers, election);
    let mut best: Option<usize> = None;
    while let Some(row) = rows.next().await {
        let (view, at) = row?;
        let rank = ranks[usize::from(at)];
        if best.is_none_or(|best| rank < best) && holds(lens, &view) {
            best = Some(rank);
        }
    }
    Ok(best)
}

/// The layer a read electing across listed layers requires its winner
/// to come from: the one a row binds the election's variable to, when
/// it binds it.
pub(super) fn required(election: &LayerList) -> Option<&Entity> {
    match election.bind() {
        Term::Constant(Value::Entity(layer)) => Some(layer),
        _ => None,
    }
}

/// Each row of `selection` extended by the winner of each cell
/// `selector` reads from it (see [`elect_across`]): the read of a
/// cardinality-one premise electing across listed layers.
pub(super) fn elect_each<'a, Env, M: Selection + 'a>(
    env: &'a Env,
    selector: AttributeQueryAll,
    ranking: Option<Ranking>,
    selection: M,
) -> Pin<Box<dyn Selection + 'a>>
where
    Env: crate::Scope<'a>,
{
    Box::pin(try_stream! {
        for await each in selection {
            let mut base = each?;
            // Every row this one extends into shares its bindings.
            base.share();
            // An Absent-bound parameter matches nothing: filter the row
            // without reading.
            if selector.absent_blocked(&base) {
                continue;
            }
            let resolved = selector.resolve(&base);
            let rows = Box::pin(elect_across(env, &selector, &base, resolved, ranking.as_ref()));
            for await extension in rows {
                yield extension?;
            }
        }
    })
}

/// Each row of `selection` extended by each winner `each` reads from it,
/// once: the read of a cardinality-one premise over a set of layers whose
/// variable is the blank. `each` names that variable, so every listed
/// layer holding a cell elects its own winner; two layers electing the
/// same claim give one row, as a read naming no layer gives one row of a
/// claim two layers hold. A row whose winners are all dropped but one
/// stays as long as any listed layer elects it.
pub(super) fn distinct_each<'a, Env, M: Selection + 'a>(
    env: &'a Env,
    each: AttributeQueryOnly,
    selection: M,
) -> Pin<Box<dyn Selection + 'a>>
where
    Env: crate::Scope<'a>,
{
    // Two layers electing one value give one row: the claims are the
    // same claim unless the read binds the cause, which tells them apart.
    let binds_cause = !each.cause().is_blank();
    Box::pin(try_stream! {
        for await row in selection {
            let base = row?;
            let source = each.source().clone();
            let winners = each.clone().evaluate(env, base.seed());
            let mut seen: HashSet<(Relation, Entity, Value, Option<Cause>)> = HashSet::new();
            for await extension in winners {
                let extension = extension?;
                let claim: Claim = extension.prove(&source)?;
                let key = (
                    claim.the().clone(),
                    claim.of().clone(),
                    claim.is().clone(),
                    binds_cause.then(|| claim.cause().clone()),
                );
                if seen.insert(key) {
                    yield extension;
                }
            }
        }
    })
}

/// `base` extended by the winner of each cell `scan` reads, under
/// cardinality one, electing across the layers `scan` lists: the
/// winner of a cell is the claim the highest ranked listed layer
/// holding the cell elects, and its layer is bound where the read binds
/// it. `scan` is the read `selector` resolved against `base`.
///
/// A stream of its own, boxed by the caller, as the variable layer's
/// read is (see `elect_layered`): the plain read's state pays a pointer
/// for it.
pub(super) fn elect_across<'a, 'b, Env>(
    env: &'a Env,
    selector: &'b AttributeQueryAll,
    base: &'b Match,
    scan: AttributeQueryAll,
    ranking: Option<&'b Ranking>,
) -> impl Selection + 'b
where
    Env: crate::Scope<'a>,
    'a: 'b,
{
    try_stream! {
        let election = scan.election().cloned().expect("a read electing across layers");
        let entity_known = scan.of().is_constant();
        let attribute_known = scan.the().is_constant();
        let value_known = scan.is().is_constant();
        let ranged = scan.is_ranged() && !value_known;
        if entity_known || (attribute_known && !value_known && !ranged) {
            // Every row of each cell, on every listed layer, in one
            // window: the read is grouped by cell.
            let constraint = scan.is().as_constant().cloned();
            let cells = AttributeQueryAll::lookup(
                scan.the().clone(),
                scan.of().clone(),
                Term::blank(),
                scan.cause().clone(),
            )
            .with_layer(scan.layer().clone());
            let input: Selector<Constrained> = (&cells).try_into()?;
            let Layered { layers, rows } = ranked(env, &election, input).await?;
            let ranks = ranks(&layers, &election);
            let required = required(&election);
            let mut window: Option<Ranked> = None;
            let mut placement: Option<Placement> = None;
            for await row in rows {
                let (view, at) = row?;
                let row = Ranked::new(view, at, &ranks);
                let Some(closed) = slide(&mut window, row, ranking, selector.is())? else {
                    continue;
                };
                if let Some(extension) = settled(selector, &mut placement, base, closed, constraint.as_ref(), &layers, required)? {
                    yield extension;
                }
            }
            let last = match window.take() {
                Some(closed) => settled(selector, &mut placement, base, closed, constraint.as_ref(), &layers, required)?,
                None => None,
            };
            if let Some(extension) = last {
                yield extension;
            }
        } else {
            // The read is not grouped by cell: each claim found is a
            // candidate, and its cell is read on the listed layers to
            // find the winner, which goes on the row if it is the claim
            // found. The candidates are read on every layer: the cell's
            // winner is among them wherever else it is held.
            let candidates = Box::pin(scan.clone().with_layer(Term::blank()).evaluate(env, base.clone().seed()));
            let source = selector.source().clone();
            let candidates = Box::pin(pipelined(candidates, env, move |candidate| {
                challenged(&source, candidate, None).ok()
            }));
            // Each cell gives one row, and more than one candidate can
            // find it.
            let mut answered: HashSet<(Relation, Entity)> = HashSet::new();
            for await candidate in candidates {
                let candidate = candidate?;
                let claim = candidate.prove(selector.source())?;
                let cell = (claim.the().clone(), claim.of().clone());
                if answered.contains(&cell) {
                    continue;
                }
                let verified = Box::pin(challenge_across(
                    env,
                    selector,
                    &election,
                    ranking,
                    base,
                    candidate,
                    ranged,
                ));
                for await row in verified {
                    answered.insert(cell.clone());
                    yield row?;
                }
            }
        }
    }
}

/// `base` extended by `closed`, the winner of a cell read across listed
/// layers, when it comes from the layer the row requires, if it requires
/// one, and the read admits it (see [`admitted`]).
#[inline(always)]
fn settled(
    selector: &AttributeQueryAll,
    placement: &mut Option<Placement>,
    base: &Match,
    closed: Ranked,
    constraint: Option<&Value>,
    layers: &[Entity],
    required: Option<&Entity>,
) -> Result<Option<Match>, EvaluationError> {
    let (winner, at) = closed.into_parts();
    let layer = at.map(|at| &layers[usize::from(at)]);
    if required.is_some_and(|required| Some(required) != layer) {
        return Ok(None);
    }
    admitted(selector, placement, base, winner, constraint, layer)
}

/// `base` extended by the winner of `candidate`'s cell, elected across
/// the layers `election` lists, when the winner is the claim `candidate`
/// found: its value, read as the candidate's (equal, for a range), and
/// its cause where the read binds one. The winner goes on the row with
/// the layer it came from.
fn challenge_across<'a, 'b, Env>(
    env: &'a Env,
    selector: &'b AttributeQueryAll,
    election: &'b LayerList,
    ranking: Option<&'b Ranking>,
    base: &'b Match,
    candidate: Match,
    ranged: bool,
) -> impl Selection + 'b
where
    Env: crate::Scope<'a>,
    'a: 'b,
{
    try_stream! {
        let claim = candidate.prove(selector.source())?;
        let value = claim.is().clone();
        if !ranged && selector.is().kind().is_some_and(|kind| !kind.reads(&value)) {
            return;
        }
        let cell = challenged(selector.source(), &candidate, None)?;
        let Layered { layers, rows } = ranked(env, election, cell).await?;
        let ranks = ranks(&layers, election);
        let mut winner: Option<Ranked> = None;
        for await row in rows {
            let (view, at) = row?;
            let row = Ranked::new(view, at, &ranks);
            winner = Some(match winner {
                None => row,
                Some(winner) => contend(winner, row, ranking, selector.is())?,
            });
        }
        let Some(winner) = winner else {
            return;
        };
        let (winner, at) = winner.into_parts();
        let Some(layer) = at.map(|at| layers[usize::from(at)].clone()) else {
            return;
        };
        if required(election).is_some_and(|required| *required != layer) {
            return;
        }
        if !ranged && !winner.value()?.reads_as(&value) {
            return;
        }
        let Some((winner, standing)) = materialize_winner(winner)? else {
            return;
        };
        let Some(winner) = selector.admit(winner) else {
            return;
        };
        if ranged && winner.is != value {
            return;
        }
        let cause_term = selector.cause();
        if !cause_term.is_blank() {
            let cause = Cause::try_from(candidate.lookup(&Term::<Any>::from(cause_term))?.content()?)?;
            if winner.cause.clone().unwrap_or(Cause([0; 32])) != cause {
                return;
            }
        }
        let mut row = base.clone();
        selector.merge(&mut row, winner, standing, Some(&layer))?;
        yield row;
    }
}
