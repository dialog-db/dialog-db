use super::Pipelined;
use super::all::{AttributeQueryAll, Placed, Placement};
use super::ends::{Ends, ends};
use crate::Claim;
use crate::Value;
use crate::attribute::Relation;
use crate::corpus::{Constrained, CorpusRelation, Selector, Type as ValueDataType};
use crate::environment::Environment;
#[cfg(feature = "trace-hydration")]
use crate::hydration;
use crate::proposition::slots::Slot;
use crate::query::Application;
use crate::query::Output;
use crate::schema::{Cardinality, estimate_cost};
use crate::selection::{Match, Selection};
use crate::selective::{Ranking, Selective};
use crate::type_system::Type as Kind;
use crate::types::{Any, Record};
use crate::{Entity, EvaluationError, Parameters, Schema, Term, try_stream};
use dialog_capability::Provider;
use dialog_common::ConditionalSend;
use dialog_corpus::history::Edition;
use dialog_corpus::{DialogCorpusError, Fact, FactView, LayerIndex, Layered, Select, SelectIn};
use futures_util::future::ready;
use futures_util::stream::{iter, once, select};
use futures_util::{Stream, StreamExt as _};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt::Display;
use std::fmt::{Formatter, Result as FmtResult};
use std::mem::take;
use std::pin::Pin;
use std::pin::pin;

/// An election winner: the fact and the standing it was stored with.
type Winner = (Fact, Option<(Edition, [u8; 32])>);

/// Materializes an election winner, treating a corrupt stored row
/// ([`DialogCorpusError::CorruptEntry`]) as an ignorable non-result
/// (`Ok(None)`, with a warning) rather than a query failure: a corrupt or
/// foreign-written tree entry must not poison every query that ranges over
/// it. All other errors propagate.
fn materialize_winner(winner: FactView) -> Result<Option<Winner>, DialogCorpusError> {
    let standing = winner.standing();
    #[cfg(feature = "trace-hydration")]
    hydration::here("fact (eager)");
    match winner.to_owned() {
        Ok(fact) => Ok(Some((fact, standing))),
        Err(DialogCorpusError::CorruptEntry(reason)) => {
            dialog_corpus::pass_over(winner.key(), reason);
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// The claim of a cell `ranking` elects between `current` and
/// `challenger`: by the ranking's order of their values, and by
/// [`FactView::elect`], the order every cardinality-one read shares,
/// where the values do not decide. With no ranking, that order alone.
/// A row whose value cannot be read falls to [`FactView::elect`], which
/// ranks a corrupt row below any readable one.
fn elect(
    ranking: Option<&Ranking>,
    lens: Option<&Kind>,
    current: FactView,
    challenger: FactView,
) -> Result<FactView, DialogCorpusError> {
    let Some(ranking) = ranking.filter(|ranking| ranking.aggregate != Selective::Last) else {
        return current.elect(challenger);
    };
    let (Ok(mine), Ok(theirs)) = (current.value(), challenger.value()) else {
        return current.elect(challenger);
    };
    // A pick compares the values as the read's type reads them: the
    // natural `2` a `natural:` field reads `2.5` as, not the float.
    let (mine, theirs) = match lens {
        Some(kind) => (
            kind.view(mine.clone()).unwrap_or(mine),
            kind.view(theirs.clone()).unwrap_or(theirs),
        ),
        None => (mine, theirs),
    };
    Ok(match ranking.order(&mine, &theirs) {
        Ordering::Greater => current,
        Ordering::Less => challenger,
        Ordering::Equal => current.elect(challenger)?,
    })
}

/// The `(attribute, entity)` lookup [`challenge`] verifies `candidate`
/// against: every stored value of the candidate's attribute on its
/// entity, among which the winner is elected.
fn challenged(
    source: &Term<Record>,
    candidate: &Match,
    layer: Option<&Term<Entity>>,
) -> Result<Selector<Constrained>, EvaluationError> {
    let claim = candidate.prove(source)?;
    let attribute = CorpusRelation::try_from(Value::from(claim.the().clone()))?;
    let selector = Selector::new().the(attribute).of(claim.of().clone());
    // A read of one layer, and one that binds each row's, elects within
    // the layer: the challengers are the layer's own, the one the read
    // names or the candidate's `in` binding. Any other read elects across
    // the layers as one cell.
    Ok(match layer {
        Some(term) => {
            let layer = candidate.lookup(&Term::<Any>::from(term))?.content()?;
            selector.in_layer(Entity::try_from(layer)?)
        }
        None => selector,
    })
}

/// Slide `window` over `row`: the window holds the standing row of the
/// current cell, and yields it when a row of another cell closes the
/// cell. The window's row is the one elected among the cell's rows.
/// Inlined: called per row, with the row moved in.
#[inline(always)]
fn slide(
    window: &mut Option<FactView>,
    row: FactView,
    ranking: Option<&Ranking>,
    is: &Term<Any>,
) -> Result<Option<FactView>, DialogCorpusError> {
    if let Some(current) = window
        && current.shares_cell(&row)?
    {
        let current = window.take().expect("the window holds the cell's row");
        *window = Some(contend(current, row, ranking, is)?);
        return Ok(None);
    }
    Ok(window.replace(row))
}

/// The row that stands of `current` and `challenger`, two rows of one
/// cell. A value the read's type does not read is a claim of another
/// relation: it takes no part in the cell's election, so the newest
/// claim of the read's own type stands. Nor does a claim no reader can
/// read (see [`dialog_corpus::Unread`]): the cell elects as if it
/// were absent. Asked only when a cell holds two rows, so the read's
/// type is taken from `is` here and not before: a cell's one row, of
/// whatever type, stands and is read through the type as the cell
/// closes (see [`admitted`]), which passes over an unread one.
#[inline(always)]
fn contend(
    current: FactView,
    challenger: FactView,
    ranking: Option<&Ranking>,
    is: &Term<Any>,
) -> Result<FactView, DialogCorpusError> {
    if unread(&challenger) {
        return Ok(current);
    }
    if unread(&current) {
        return Ok(challenger);
    }
    let lens = super::all::read_kind(is);
    let lens = lens.as_ref();
    if lens.is_some() {
        if !reads(lens, &challenger) {
            return Ok(current);
        }
        if !reads(lens, &current) {
            return Ok(challenger);
        }
    }
    elect(ranking, lens, current, challenger)
}

/// Whether `row` is a claim this replica cannot read yet, passing it over (see
/// [`dialog_corpus::pass_over`]) when it is. Its value is read in place,
/// nothing materialized. Any other failure to read it is left to the
/// read of the cell's winner, which reports it.
#[inline(always)]
fn unread(row: &FactView) -> bool {
    match row.value_view() {
        Err(DialogCorpusError::CorruptEntry(reason)) => {
            dialog_corpus::pass_over(row.key(), reason);
            true
        }
        _ => false,
    }
}

/// Whether `lens`, the type the read's value term declares, reads
/// `row`'s value: every value when it declares none. The value's type
/// is read off the key, so a row of a type the lens lists is admitted
/// without decoding it, and a number is admitted without decoding it by
/// a lens that reads every number (`float:`, `number:`). Any other row,
/// a number under `natural:`, `integer:` or a sized type among them, and
/// a composite under a lens that reads one kind of them and not another,
/// decodes its value to ask the lens, and one whose value does not
/// decode is admitted, to contend as it does with no type.
#[inline(always)]
fn reads(lens: Option<&Kind>, row: &FactView) -> bool {
    let Some(kind) = lens else {
        return true;
    };
    if let (Kind::Primitive(primitive), Some(stored)) = (kind, row.stored_type()) {
        if stored.is_number() || stored == ValueDataType::Number {
            if primitive.contains(ValueDataType::Float) {
                return true;
            }
        } else if primitive.includes(stored.into()) {
            return true;
        }
    }
    // A value that does not decode contends as it does with no type:
    // the election ranks it (see [`elect`]), so an older one loses to the
    // newest claim, and a newest one wins the cell and fails the read when
    // its value is read, as it does on main. Setting it aside here would
    // answer an older claim the newest one superseded.
    match row.value() {
        Ok(value) => kind.reads(&value),
        Err(_) => true,
    }
}

/// `base` extended by `winner`, a cell's elected row read from `layer`
/// (`None` is the primary), when `selector` admits it. Only the winner
/// pays for materialization. A winner whose stored bytes fail
/// validation (`CorruptEntry`) is a corrupt tree entry: its cell yields
/// nothing rather than failing the query. Inlined, as it was before it
/// was written once for every yield: called per cell, with the winner
/// moved in.
#[inline(always)]
fn admitted(
    selector: &AttributeQueryAll,
    placement: &mut Option<Placement>,
    base: &Match,
    winner: FactView,
    layer: Option<&Entity>,
) -> Result<Option<Match>, EvaluationError> {
    // The layer the winner lies in, as `AttributeQueryAll::extend` takes
    // it: the read's, or the one a row of another layer says.
    let stamp = match layer {
        Some(layer) => Some(layer.clone()),
        None => winner.layer().cloned(),
    };
    let layer = stamp.as_ref();
    let placement = placement.get_or_insert_with(|| selector.placement());
    admitted_placed(selector, placement, base, winner, layer)
}

/// [`admitted`] by `placement`.
#[inline(always)]
fn admitted_placed(
    selector: &AttributeQueryAll,
    placement: &Placement,
    base: &Match,
    winner: FactView,
    layer: Option<&Entity>,
) -> Result<Option<Match>, EvaluationError> {
    // A winner the scan's kinds admit as stored is bound in place (see
    // `AttributeQueryAll::place`). Decided on the first winner, not per
    // scan: a scan probed once per row of the step before it often elects
    // nothing.
    let winner = match selector.place(placement, base, winner)? {
        Placed::InPlace(row, standing, viewed) => {
            let mut extension = base.clone();
            let merged =
                selector.merge_scanned(placement, &mut extension, row, standing, viewed, layer);
            return Ok(super::all::agreed(merged)?.then_some(extension));
        }
        Placed::Corrupt => return Ok(None),
        Placed::Eager(winner) => winner,
    };
    match materialize_winner(winner)? {
        Some((winner, standing)) => {
            admitted_whole(selector, placement, base, winner, standing, layer)
        }
        None => Ok(None),
    }
}

/// [`admitted`] of a winner that is materialized.
#[inline(always)]
fn admitted_whole(
    selector: &AttributeQueryAll,
    placement: &Placement,
    base: &Match,
    winner: Fact,
    standing: Option<(Edition, [u8; 32])>,
    layer: Option<&Entity>,
) -> Result<Option<Match>, EvaluationError> {
    let Some(winner) = selector.admit_placed(placement, winner) else {
        return Ok(None);
    };
    let mut extension = base.clone();
    let merged = selector.merge(&mut extension, winner, standing, layer);
    Ok(super::all::agreed(merged)?.then_some(extension))
}

/// `base` extended by the winner of each cell of `input`, each row read
/// with its layer and the cell bounded by it: the read binding each row's
/// layer, `in` a variable, which elects within the layer. `resolved`
/// is the scan with what `base` binds, and holds the value it asks for, if
/// any.
///
/// The rows run in the order of the cells and, within one, of the values,
/// so the claims two layers hold of a cell interleave: the cell is held
/// with the standing row of every layer until a row of another cell
/// closes it for all of them.
///
/// A stream of its own, boxed by the caller, so that the layers, the
/// cell and the row with its index are this stream's state and not
/// the plain read's: `evaluate`'s generator is built per scan and holds
/// its locals for every row of its input, and a generator holds every
/// branch's locals at once, so the layered read's sat in the plain
/// read's state, which pays for them though it never takes this branch.
/// Held through a box, they cost it a pointer.
fn elect_layered<'a, 'b, Env>(
    env: &'a Env,
    selector: &'b AttributeQueryAll,
    resolved: &'b AttributeQueryAll,
    base: &'b Match,
    input: Selector<Constrained>,
    ranking: Option<&'b Ranking>,
) -> impl Selection + 'b
where
    Env: crate::Scope<'a>,
    'a: 'b,
{
    let is = selector.is();
    let electing = selector.reading(resolved, base);
    try_stream! {
        let Layered { layers, rows } = Provider::<SelectIn<'_>>::execute(env, input).await?;
        let mut cell: Vec<(LayerIndex, FactView)> = Vec::new();
        let mut placement: Option<Placement> = None;
        for await row in rows {
            let (row, layer) = row?;
            let mut closed = Vec::new();
            if let Some((_, held)) = cell.first()
                && !held.shares_cell(&row)?
            {
                closed = take(&mut cell);
            }
            match cell.iter().position(|(at, _)| *at == layer) {
                Some(at) => {
                    let (_, standing) = cell.remove(at);
                    cell.insert(at, (layer, contend(standing, row, ranking, is)?));
                }
                None => cell.push((layer, row)),
            }
            for (at, winner) in closed {
                let layer = Some(&layers[usize::from(at)]);
                if let Some(extension) = elected(selector, resolved, electing, &mut placement, base, winner, layer)? {
                    yield extension;
                }
            }
        }
        for (at, winner) in cell {
            let layer = Some(&layers[usize::from(at)]);
            if let Some(extension) = elected(selector, resolved, electing, &mut placement, base, winner, layer)? {
                yield extension;
            }
        }
    }
}

/// The rows of `resolved`, `selector` with what `base` binds, that a cell's
/// winner is then checked against. A number another read bound is read anew,
/// by `selector`'s type; any other value is found as it is. Boxed here, so
/// the stream that asks holds neither scan.
fn seek<'a, Env>(
    env: &'a Env,
    selector: &AttributeQueryAll,
    resolved: AttributeQueryAll,
    base: &Match,
) -> Pin<Box<dyn Selection + 'a>>
where
    Env: crate::Scope<'a>,
{
    let number = matches!(
        resolved.is(),
        Term::Constant(value) if value.data_type().is_number()
    );
    let finding = if number {
        selector.reading(&resolved, base).clone()
    } else {
        resolved
    };
    Box::pin(finding.evaluate(env, base.clone().seed()))
}

/// [`admitted`] of a cell's winner that is met by the value `scan` over
/// `base` asks for, if any: `resolved` is the scan with what `base` binds,
/// and `electing` the one of the two that reads its rows
/// ([`AttributeQueryAll::reading`]). The winner is taken whole: one the
/// stream that elects had borrowed would be held across its yield.
#[inline(always)]
fn elected(
    scan: &AttributeQueryAll,
    resolved: &AttributeQueryAll,
    electing: &AttributeQueryAll,
    placement: &mut Option<Placement>,
    base: &Match,
    winner: FactView,
    layer: Option<&Entity>,
) -> Result<Option<Match>, EvaluationError> {
    if resolved.is().is_constant() {
        return elected_meeting(scan, resolved, electing, placement, base, winner, layer);
    }
    admitted(electing, placement, base, winner, layer)
}

/// [`elected`] of a scan whose value is bound: the winner is materialized to
/// be met by what is stored, before the scan's type reads it to be bound.
/// Out of line, so that a scan of any value moves its winners as if nothing
/// were checked.
#[inline(never)]
fn elected_meeting(
    scan: &AttributeQueryAll,
    resolved: &AttributeQueryAll,
    electing: &AttributeQueryAll,
    placement: &mut Option<Placement>,
    base: &Match,
    winner: FactView,
    layer: Option<&Entity>,
) -> Result<Option<Match>, EvaluationError> {
    let layer = layer.cloned().or_else(|| winner.layer().cloned());
    let Some((winner, standing)) = materialize_winner(winner)? else {
        return Ok(None);
    };
    let kind = scan.is().kind();
    if super::all::asked(scan.is(), resolved.is(), kind.as_ref(), base)
        .is_some_and(|asked| !asked.met_by(&winner.is))
    {
        return Ok(None);
    }
    let placement = placement.get_or_insert_with(|| electing.placement());
    admitted_whole(electing, placement, base, winner, standing, layer.as_ref())
}

/// How many claims of an entity are read before the claims of the value asked
/// for are read beside them ([`seek_member`]). An entity that has fewer is
/// read as if there were no other way.
const FEW: usize = 64;

/// One claim read by [`seek_member`], or the end of a way to the answer.
enum Sought {
    /// A claim of the entity.
    Held(FactView),
    /// Every claim of the entity was read.
    HeldAll,
    /// A claim of the value, by whatever entity.
    Holder,
    /// A cell of the entity in which the value was claimed, elected.
    Cell(FactView),
    /// Every such cell was read.
    CellsAll,
}

/// The cells of one entity that a given entity stands in, under an attribute
/// that is not known: which key a list holds a message under.
///
/// There are two ways to them. The claims of the entity, which are many where
/// the list is long; and the claims of the value, which are many where many
/// others hold it. Which is the longer is not known before both are read. So
/// the entity's are read, and once they are more than [`FEW`], the value's
/// beside them, a claim of each in turn, until one way is at its end. That
/// reads at most twice what the shorter way does, and [`FEW`]. The first way
/// is never held up for the second, so no answer waits for more round trips.
///
/// A claim of the value names a cell and does not say that the value stands
/// in it. The cell is read and elected as the first way elects it.
fn seek_member<'a, 'b, Env>(
    env: &'a Env,
    scan: &'b AttributeQueryAll,
    resolved: &'b AttributeQueryAll,
    base: &'b Match,
    held: Selector<Constrained>,
    ranking: Option<&'b Ranking>,
    placement: &'b mut Option<Placement>,
) -> impl Selection + 'b
where
    'a: 'b,
    Env: crate::Scope<'a>,
{
    try_stream! {
        let electing = scan.reading(resolved, base);
        let pinned = resolved.pinned_layer();
        let mut window: Option<FactView> = None;
        // The attributes answered, so that the second way says none twice.
        let mut answered: HashSet<CorpusRelation> = HashSet::new();

        let mut held = Provider::<Select<'_>>::execute(env, held).await?;
        for _ in 0..FEW {
            let Some(fact) = held.next().await else {
                let last = window
                    .take()
                    .map(|winner| elected(scan, resolved, electing, placement, base, winner, pinned))
                    .transpose()?
                    .flatten();
                if let Some(row) = last {
                    yield row;
                }
                return;
            };
            let Some(winner) = slide(&mut window, fact?, ranking, scan.is())? else {
                continue;
            };
            let relation = winner.relation()?;
            if let Some(row) = elected(scan, resolved, electing, placement, base, winner, pinned)? {
                answered.insert(relation);
                yield row;
            }
        }

        let held = held
            .map(|fact| Ok::<_, EvaluationError>(Sought::Held(fact?)))
            .chain(once(ready(Ok(Sought::HeldAll))));
        let cells = member_cells(env, resolved, ranking, scan.is())
            .chain(once(ready(Ok(Sought::CellsAll))));
        let mut sought = pin!(select(held, cells));
        let mut cells = Vec::new();
        while let Some(step) = sought.next().await {
            match step? {
                Sought::Holder => {}
                Sought::Cell(winner) => cells.push(winner),
                Sought::Held(fact) => {
                    let Some(winner) = slide(&mut window, fact, ranking, scan.is())? else {
                        continue;
                    };
                    let relation = winner.relation()?;
                    if let Some(row) = elected(scan, resolved, electing, placement, base, winner, pinned)? {
                        answered.insert(relation);
                        yield row;
                    }
                }
                Sought::HeldAll => {
                    let last = window
                        .take()
                        .map(|winner| elected(scan, resolved, electing, placement, base, winner, pinned))
                        .transpose()?
                        .flatten();
                    if let Some(row) = last {
                        yield row;
                    }
                    return;
                }
                Sought::CellsAll => {
                    for winner in take(&mut cells) {
                        if answered.contains(&winner.relation()?) {
                            continue;
                        }
                        if let Some(row) = elected(scan, resolved, electing, placement, base, winner, pinned)? {
                            yield row;
                        }
                    }
                    return;
                }
            }
        }
    }
}

/// The cells of the entity of `resolved` in which its value is claimed, each
/// elected among all its claims: found by the claims of the value.
fn member_cells<'a, 'b, Env>(
    env: &'a Env,
    resolved: &'b AttributeQueryAll,
    ranking: Option<&'b Ranking>,
    is: &'b Term<Any>,
) -> impl Stream<Item = Result<Sought, EvaluationError>> + ConditionalSend + 'b
where
    'a: 'b,
    Env: crate::Scope<'a>,
{
    let scan = |the: Term<Relation>, of: Term<Entity>, is: Term<Any>| {
        AttributeQueryAll::lookup(the, of, is, resolved.cause().clone())
            .with_layer(resolved.layer().clone())
    };
    try_stream! {
        let Some(Value::Entity(entity)) = resolved.of().as_constant() else {
            return;
        };
        let holders = scan(resolved.the().clone(), Term::blank(), resolved.is().clone());
        let mut holders = Provider::<Select<'_>>::execute(env, (&holders).try_into()?).await?;
        let mut found: Vec<CorpusRelation> = Vec::new();
        while let Some(holder) = holders.next().await {
            let holder = holder?;
            if holder.of_str()? == entity.as_str() {
                let relation = holder.relation()?;
                if !found.contains(&relation) {
                    found.push(relation);
                }
            }
            yield Sought::Holder;
        }
        let mut cells = Vec::new();
        for relation in found {
            let cell = scan(
                Term::Constant(Value::Symbol(relation)),
                resolved.of().clone(),
                Term::blank(),
            );
            cells.push(Selector::try_from(&cell)?);
        }
        let mut cells = pin!(iter(cells)
            .map(|cell| async move {
                let mut claims = Provider::<Select<'_>>::execute(env, cell).await?;
                let mut window = None;
                while let Some(claim) = claims.next().await {
                    slide(&mut window, claim?, ranking, is)?;
                }
                Ok::<_, EvaluationError>(window)
            })
            .buffered(CELLS_AT_ONCE));
        while let Some(winner) = cells.next().await {
            if let Some(winner) = winner? {
                yield Sought::Cell(winner);
            }
        }
    }
}

/// How many cells [`member_cells`] reads at once.
const CELLS_AT_ONCE: usize = 16;

/// Winner verification.
///
/// When the entity is unknown, results from the base scan (VAE or AEV) are
/// not guaranteed to contain all competing values for the same
/// `(attribute, entity)` pair. Each candidate is verified by a secondary
/// `(attribute, entity)` lookup to find the true winner. Yields the match
/// only if the candidate matches the winner.
fn challenge<'a, Env>(
    env: &'a Env,
    selector: AttributeQueryAll,
    ranking: Option<Ranking>,
    candidate: Match,
) -> impl Selection + 'a
where
    Env: crate::Scope<'a>,
{
    try_stream! {
        // The candidate fact is cited on the row by `merge`; read it
        // from the claim rather than from the row's terms; a blank
        // term (e.g. an unconstrained entity) never stores a binding,
        // so term lookups cannot recover the fact.
        let claim = candidate.prove(selector.source())?;
        let value = claim.is().clone();
        // The scan that found the candidate was bound to the variable's
        // value, a constant, which carries none of the variable's type:
        // a value the type does not read is no fact of the field, as
        // the scan's own `admit` passes it over when the value is not
        // bound (see `AttributeQueryAll::admit`).
        if let Some(kind) = super::all::read_kind(selector.is())
            && !kind.reads(&value)
        {
            return;
        }
        let challengers = Provider::<Select<'_>>::execute(
            env,
            challenged(selector.source(), &candidate, selector.elected_layer())?,
        )
        .await?;

        let mut winner: Option<FactView> = None;
        for await each in challengers {
            let challenger = each?;
            // The election policy lives with the value layer
            // (`FactView::elect`); this loop only folds rows
            // through it.
            winner = Some(match winner {
                None => challenger,
                Some(winner) => contend(winner, challenger, ranking.as_ref(), selector.is())?,
            });
        }

        // Only the surviving winner decodes its value; the losing
        // challengers never materialized anything. The candidate's value
        // was met by the number asked for as it is stored, so the winner is
        // too when it is that number, in whatever type.
        if let Some(winner) = winner
            && winner.value()?.same_number(&value)
        {
            yield candidate;
        }
    }
}

/// Winner verification for a scan of a range: `base` extended by the winner
/// of `candidate`'s cell, when that winner is what `candidate` found.
///
/// A range finds claims by the stored number, and the winner of a cell can
/// stand outside the range: a cell can hold 160 and 5 with 5 the winner, and
/// a scan of `[150, 170)` finds only 160. The cell elects as every
/// cardinality-one read does ([`contend`]), and the winner, read through the
/// field's type, must be the value the candidate bound: a winner of 5.9
/// is not the natural 5 a candidate found, and that candidate lost. The
/// winner goes on the row, as a read of the cell gives it, so the two claims
/// of a cell that the type reads alike (160 and 160.5 under `natural:`) give
/// one row, which the caller keeps once per cell.
fn challenge_range<'a, Env>(
    env: &'a Env,
    selector: AttributeQueryAll,
    ranking: Option<Ranking>,
    base: Match,
    candidate: Match,
) -> impl Selection + 'a
where
    Env: crate::Scope<'a>,
{
    try_stream! {
        let claim = candidate.prove(selector.source())?;
        let challengers = Provider::<Select<'_>>::execute(
            env,
            challenged(selector.source(), &candidate, selector.elected_layer())?,
        )
        .await?;
        let mut winner: Option<FactView> = None;
        for await each in challengers {
            let challenger = each?;
            winner = Some(match winner {
                None => challenger,
                Some(winner) => contend(winner, challenger, ranking.as_ref(), selector.is())?,
            });
        }
        let Some(winner) = winner else {
            return;
        };
        // The cell was read in one layer, bare: a read binding each row's
        // layer has it from the candidate, whose layer it is.
        let bound = selector.bound_layer().and_then(Term::name);
        let stamp = match (selector.pinned_layer(), bound) {
            (Some(layer), _) => Some(layer.clone()),
            (None, Some(name)) => match candidate.value_of(name) {
                Some(Value::Entity(layer)) => Some(layer.clone()),
                _ => None,
            },
            (None, None) => winner.layer().cloned(),
        };
        let Some((winner, standing)) = materialize_winner(winner)? else {
            return;
        };
        let Some(winner) = selector.admit(winner) else {
            return;
        };
        if winner.is != *claim.is() {
            return;
        }
        let mut row = base;
        if super::all::agreed(selector.merge(&mut row, winner, standing, stamp.as_ref()))? {
            yield row;
        }
    }
}

/// Winner-selecting attribute query for `Cardinality::One`.
///
/// Wraps an [`AttributeQueryAll`] and yields one value per
/// `(attribute, entity)` pair. Competing rows fold through
/// [`FactView::elect`], the value layer's cardinality-one election,
/// unless the query reads for a concept field that declares a selective
/// aggregator: then by the aggregator's order of the values first (see
/// [`Selective`]), and by that election where the values do not decide.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize)]
pub struct AttributeQueryOnly {
    query: AttributeQueryAll,
    #[serde(skip_serializing_if = "Option::is_none")]
    ranking: Option<Ranking>,
}

impl AttributeQueryOnly {
    /// The slots of this read that take values of one type (see
    /// [`slots`](crate::proposition::slots)).
    pub(crate) fn each_slot<'a>(&'a self, visit: &mut dyn FnMut(Slot<'a>)) {
        self.query.each_slot(visit)
    }

    /// Whether `other` reads what this query reads, bound as it binds
    /// and choosing alike (see [`AttributeQueryAll::reads_as`]).
    pub(crate) fn reads_as(&self, other: &Self) -> bool {
        self.query.reads_as(&other.query) && self.ranking == other.ranking
    }

    /// Create a new winner-selecting attribute query. Scalar like
    /// every associative-layer lookup: zero rows on miss.
    pub fn new(the: Term<Relation>, of: Term<Entity>, is: Term<Any>, cause: Term<Vec<u8>>) -> Self {
        Self {
            query: AttributeQueryAll::new(the, of, is, cause),
            ranking: None,
        }
    }

    /// Get the 'the' (attribute) term.
    pub fn the(&self) -> &Term<Relation> {
        self.query.the()
    }

    /// Get the 'of' (entity) term.
    pub fn of(&self) -> &Term<Entity> {
        self.query.of()
    }

    /// Get the 'is' (value) parameter.
    pub fn is(&self) -> &Term<Any> {
        self.query.is()
    }

    /// See [`AttributeQueryAll::ranged`].
    pub(crate) fn ranged(self) -> Self {
        Self {
            query: self.query.ranged(),
            ranking: self.ranking,
        }
    }

    /// See [`AttributeQueryAll::is_ranged`].
    pub(crate) fn is_ranged(&self) -> bool {
        self.query.is_ranged()
    }

    /// This query with `is` for the value it reads.
    pub(crate) fn with_value(self, is: Term<Any>) -> Self {
        Self {
            query: self.query.with_value(is),
            ranking: self.ranking,
        }
    }

    /// Return a copy with the `is` term's type narrowed to `kind`.
    /// See [`AttributeQueryAll::with_type`].
    pub(crate) fn with_type(self, kind: Kind) -> Self {
        Self {
            query: self.query.with_type(kind),
            ranking: self.ranking,
        }
    }

    /// See [`AttributeQueryAll::bound_is`].
    pub(crate) fn bound_is(&self) -> Term<Any> {
        self.query.bound_is()
    }

    /// See [`AttributeQueryAll::holding_stored`].
    pub(crate) fn holding_stored(self) -> Self {
        Self {
            query: self.query.holding_stored(),
            ranking: self.ranking,
        }
    }

    /// See [`AttributeQueryAll::with_subject_kinds`].
    pub(crate) fn with_subject_kinds(self, the: Option<Kind>, of: Option<Kind>) -> Self {
        Self {
            query: self.query.with_subject_kinds(the, of),
            ranking: self.ranking,
        }
    }

    /// See [`AttributeQueryAll::of_entity`].
    pub(crate) fn of_entity(self, of: Term<Entity>) -> Self {
        Self {
            query: self.query.of_entity(of),
            ranking: self.ranking,
        }
    }

    /// This query choosing each cell's claim by `ranking` rather than
    /// the newest.
    pub(crate) fn ranked(self, ranking: Ranking) -> Self {
        Self {
            query: self.query,
            ranking: Some(ranking),
        }
    }

    /// The ranking the query elects by, when it is not the newest.
    pub fn ranking(&self) -> Option<&Ranking> {
        self.ranking.as_ref()
    }

    /// Get the 'cause' term.
    pub fn cause(&self) -> &Term<Vec<u8>> {
        self.query.cause()
    }

    /// The layer term (`in:`). See [`AttributeQueryAll::layer`].
    pub fn layer(&self) -> &Term<Entity> {
        self.query.layer()
    }

    /// This scan over `layer` (`in:`).
    pub fn with_layer(self, layer: Term<Entity>) -> Self {
        Self {
            query: self.query.with_layer(layer),
            ranking: self.ranking,
        }
    }

    /// This read asking whether its rows were deduced (`deduced:`). See
    /// [`AttributeQueryAll::with_deduced`].
    pub fn with_deduced(self, deduced: Term<bool>) -> Self {
        Self {
            query: self.query.with_deduced(deduced),
            ranking: self.ranking,
        }
    }

    /// The `deduced:` term. See [`AttributeQueryAll::deduced`].
    pub fn deduced(&self) -> &Term<bool> {
        self.query.deduced()
    }

    /// The read of every claim this read elects one of.
    pub(crate) fn every(&self) -> &AttributeQueryAll {
        &self.query
    }

    /// `query`, electing one claim of each cell: the newest, or by
    /// `ranking`.
    pub(crate) fn electing(query: AttributeQueryAll, ranking: Option<Ranking>) -> Self {
        Self { query, ranking }
    }

    /// Get the source term (internal claim handle).
    pub fn source(&self) -> &Term<Record> {
        self.query.source()
    }

    /// Map `Term<Relation>` to `Term<CorpusRelation>`.
    pub fn attribute(&self) -> Term<CorpusRelation> {
        self.query.attribute()
    }

    /// Returns the schema describing this application's parameters.
    pub fn schema(&self) -> Schema {
        self.query.schema()
    }

    /// Estimate cost for Cardinality::One semantics.
    ///
    /// The cost table in [`Cardinality::estimate`] already includes the
    /// VERIFY overhead for VAE-based lookups, so no additional adjustment
    /// is needed here.
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        let the = self.the().is_bound(env) || self.the().is_ranged();
        let of = self.of().is_bound(env);
        let is = self.is().is_bound(env);

        estimate_cost(Cardinality::One, the, of, is)
    }

    /// Returns the parameters for this query.
    pub fn parameters(&self) -> Parameters {
        self.query.parameters()
    }

    /// Evaluate with winner selection based on scan strategy.
    ///
    /// The strategy is chosen **per match** after resolving variables from
    /// the incoming selection, so that bindings produced by earlier premises
    /// are taken into account:
    ///
    /// - **Sliding window**: entity known (EAV), or attribute known without
    ///   value (AEV). Results are grouped by `(attribute, entity)` so we
    ///   pick the winner in a single pass.
    ///   Where the value is an entity and the attribute is not known, the
    ///   claims of the value are read beside them (see [`seek_member`]).
    /// - **Challenge**: value known without entity ({is}, {the, is}, {of, is}
    ///   without entity), or a range on the value with the entity free. Each
    ///   candidate is verified by a secondary `(attribute, entity)` lookup
    ///   because the scan is not grouped by entity or because blanking the
    ///   value would widen the scan. A range cannot elect by itself: the
    ///   winner of a cell can stand outside the range, so a claim inside it
    ///   only counts if it is the winner.
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate_as(env, selection, false)
    }

    /// The scan this read makes for `base`, to be asked for ahead of its turn.
    /// `None` where it makes none, or one not worth asking for.
    ///
    /// It mirrors the sliding-window path's blanked scan exactly, and of the
    /// challenge path the scan that finds its candidates: that path pipelines
    /// its secondary lookups itself, but only among the candidates of one
    /// row, and a value each row gives has few of them.
    pub(crate) fn probe(&self, base: &Match) -> Option<Selector<Constrained>> {
        Self::probe_electing(&self.query, base)
    }

    /// [`probe`](Self::probe) of a read that elects among what `query` scans.
    /// `query`'s own probe is another one: it asks for the value a row binds,
    /// and an election reads every value of the cell.
    fn probe_electing(query: &AttributeQueryAll, base: &Match) -> Option<Selector<Constrained>> {
        if query.absent_blocked(base) {
            return None;
        }
        let resolved = query.resolve(base);
        let entity_known = resolved.of().is_constant();
        let attribute_known = resolved.the().is_constant();
        let value_known = resolved.is().is_constant();
        let ranged = resolved.is_ranged() && !value_known;
        if entity_known || (attribute_known && !value_known && !ranged) {
            let scan = AttributeQueryAll::lookup(
                resolved.the().clone(),
                resolved.of().clone(),
                Term::blank(),
                resolved.cause().clone(),
            )
            .with_layer(resolved.layer().clone());
            (&scan).try_into().ok()
        } else if attribute_known && value_known {
            query.selecting(&resolved, base).ok()
        } else {
            None
        }
    }

    /// [`evaluate`](Self::evaluate), of rows that may be left before the last
    /// where they are `partial`
    /// ([`Descent::in_part`](crate::concept::query::nesting::Descent::in_part)).
    pub(crate) fn evaluate_as<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
        partial: bool,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let selector = self.query;
        let ranking = self.ranking;
        // Pipeline the probes: while this loop awaits one row's scan, the
        // scans the next rows will issue are offered as preload hints, so
        // a cold replica replicates them concurrently instead of paying
        // one round trip per row (see `super::pipelined`).
        let hinted = selector.clone();
        let mut selection = Pipelined::new(selection, env, move |base: &Match| {
            Self::probe_electing(&hinted, base)
        });
        // The stream is boxed where it is built, and so is its input:
        // the generator holds its input and the pinned copy it iterates,
        // so an unboxed input sat in its state twice, and returning the
        // generator unboxed copied the whole state again at every layer
        // that wrapped or boxed it (several KiB per scan step, per row).
        // Decided on the first row, not per invocation: a scan probed once
        // per row of the step before it often yields nothing at all.
        let mut placement: Option<Placement> = None;
        Box::pin(try_stream! {
            while let Some(mut base) = selection.next().await? {
                // Every row this one extends into shares its bindings.
                base.share();

                // An Absent-bound parameter matches nothing at the
                // scalar layer: filter the row without scanning.
                if selector.absent_blocked(&base) || selector.refuses_written(&base) {
                    continue;
                }

                // Resolve variables from the incoming match so that bindings
                // from earlier premises are visible to the strategy decision.
                let resolved = selector.resolve(&base);
                if resolved.matches_none() {
                    continue;
                }

                let entity_known = resolved.of().is_constant();
                let attribute_known = resolved.the().is_constant();
                let value_known = resolved.is().is_constant();
                // A read binding each row's layer elects within the layer, in a
                // stream of its own, and reads no range.
                let ranged = resolved.is_ranged()
                    && !value_known
                    && !resolved.binds_layer();

                // The rows of a cell lie together where the scan holds the
                // entity, or the attribute and no part of its values. A
                // range of attributes that holds one alone is such a scan.
                let windowed = entity_known
                    || (!value_known && !ranged && (attribute_known || resolved.reads_one_attribute()));

                if windowed {
                    let scan = AttributeQueryAll::lookup(
                        resolved.the().clone(),
                        resolved.of().clone(),
                        Term::blank(),
                        resolved.cause().clone(),
                    )
                    .with_layer(resolved.layer().clone());
                    // Asked for with a selector of its own: one held over this
                    // wait would be room in every scan that asks for nothing.
                    let mut asked = Ends::default();
                    if resolved.reads_one_attribute() {
                        asked = ends(env, (&scan).try_into()?, partial).await;
                    }
                    let input: Selector<Constrained> = (&scan).try_into()?;
                    // Sliding window path.
                    let electing = selector.reading(&resolved, &base);

                    // A read still binding each row's layer, `in` a
                    // variable the row leaves unbound, reads each row
                    // with where it came from and elects within the
                    // layer, in a stream of its own (see
                    // `elect_layered`). Any other read elects across
                    // the layers as one cell, and reads its rows bare:
                    // with `in` a constant the selector reads that
                    // layer alone.
                    if resolved.finds_a_member() && !scan.binds_layer() {
                        let mut found = Box::pin(seek_member(
                            env,
                            &selector,
                            &resolved,
                            &base,
                            input,
                            ranking.as_ref(),
                            &mut placement,
                        ));
                        while let Some(extension) = selection.during(found.next()).await {
                            yield extension?;
                        }
                    } else if scan.binds_layer() {
                        let mut layered = Box::pin(elect_layered(
                            env,
                            &selector,
                            &resolved,
                            &base,
                            input,
                            ranking.as_ref(),
                        ));
                        while let Some(extension) = selection.during(asked.beside(layered.next())).await {
                            yield extension?;
                        }
                    } else {
                        let pinned = scan.pinned_layer();
                        let opening = Provider::<Select<'_>>::execute(env, input);
                        let mut stream = selection.during(asked.beside(opening)).await?;
                        let mut window: Option<FactView> = None;
                        while let Some(fact) = selection.during(asked.beside(stream.next())).await {
                            let Some(winner) = slide(&mut window, fact?, ranking.as_ref(), selector.is())? else {
                                continue;
                            };
                            if let Some(extension) = elected(&selector, &resolved, electing, &mut placement, &base, winner, pinned)? {
                                yield extension;
                            }
                        }
                        let last = window
                            .take()
                            .map(|winner| elected(&selector, &resolved, electing, &mut placement, &base, winner, pinned))
                            .transpose()?
                            .flatten();
                        if let Some(extension) = last {
                            yield extension;
                        }
                    }
                } else {
                    // A value the scan's type reads several numbers as is
                    // found by the range of them, each read and met as this
                    // scan binds it, and the cell's winner is checked the same.
                    let ranged = ranged || selector.reads_range(&resolved, &base);
                    // Secondary lookup path (Box::pin to avoid stack overflow).
                    let candidates = seek(env, &selector, resolved, &base);
                    // Pipeline the challenges as the probes are: each
                    // candidate's `(attribute, entity)` lookup is offered
                    // as a hint while an earlier candidate's is awaited.
                    // Without it a value-pinned scan admits one
                    // candidate's run per round trip: the scan's leaves
                    // arrive ahead, but every challenge lands in an
                    // entity leaf nobody has asked for yet, and a later
                    // premise probing the same entities only ever hints
                    // into the leaf the challenge is already fetching.
                    let source = selector.source().clone();
                    let elected_layer = selector.elected_layer().cloned();
                    let mut candidates = Pipelined::new(candidates, env, move |candidate: &Match| {
                        challenged(&source, candidate, elected_layer.as_ref()).ok()
                    });
                    // Each cell gives one row, and a range can find a cell twice.
                    let mut answered: HashSet<(Relation, Entity, Option<Box<Value>>)> = HashSet::new();
                    loop {
                        let found = {
                            let next = pin!(candidates.next());
                            selection.during(next).await?
                        };
                        let Some(candidate) = found else {
                            break;
                        };
                        if ranged {
                            let claim = candidate.prove(selector.source())?;
                            // A read binding each row's layer has a cell in each.
                            let layer = selector
                                .bound_layer()
                                .and_then(Term::name)
                                .and_then(|name| candidate.value_of(name).cloned().map(Box::new));
                            let cell = (claim.the().clone(), claim.of().clone(), layer);
                            if answered.contains(&cell) {
                                continue;
                            }
                            let mut verified = Box::pin(challenge_range(
                                env,
                                selector.clone(),
                                ranking.clone(),
                                base.clone(),
                                candidate,
                            ));
                            while let Some(row) =
                                selection.during(candidates.during(verified.next())).await
                            {
                                answered.insert(cell.clone());
                                yield row?;
                            }
                            continue;
                        }
                        let mut verified = Box::pin(challenge(env, selector.clone(), ranking.clone(), candidate));
                        while let Some(v) =
                            selection.during(candidates.during(verified.next())).await
                        {
                            yield v?;
                        }
                    }
                }
            }
        })
    }

    /// Execute this query, returning a stream of claims.
    pub fn perform<'a, Env>(self, env: &'a Env) -> impl Output<Claim> + 'a
    where
        Env: crate::Scope<'a>,
        Self: Sized,
    {
        Application::perform(self, env)
    }
}

impl Application for AttributeQueryOnly {
    type Conclusion = Claim;

    fn evaluate<'a, Env, M: Selection + 'a>(self, selection: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate(env, selection)
    }

    fn realize(&self, input: Match) -> Result<Claim, EvaluationError> {
        input.prove(self.query.source())
    }

    fn bindings(&self, claim: &Claim) -> Option<Match> {
        self.query.bindings(claim)
    }

    fn binds(&self) -> Option<Vec<&str>> {
        self.query.binds()
    }
}

impl TryFrom<&AttributeQueryOnly> for Selector<Constrained> {
    type Error = EvaluationError;

    fn try_from(from: &AttributeQueryOnly) -> Result<Self, Self::Error> {
        Selector::try_from(&from.query)
    }
}

impl Display for AttributeQueryOnly {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(&self.query, f)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::AttributeStatement;
    use crate::query::Output;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::{Value, the};
    use dialog_peer::helpers::{test_repo, test_session_with_peer};

    /// A row of `the` on `of` holding `value` as a tree in the number
    /// band keys it.
    fn stored(the: &CorpusRelation, of: &Entity, value: &Value) -> FactView {
        FactView::scanned(
            the,
            of,
            value.data_type().band(dialog_corpus::NUMBER_BAND),
            dialog_corpus::encode_key_value_owned(value, dialog_corpus::NUMBER_BAND),
        )
    }

    /// A row of `the` on `of` a tree may hold but no reader can decode:
    /// a text whose bytes are not UTF-8. A number's key cannot hold one:
    /// whatever bytes delimit as a number decode as one.
    fn undecodable(the: &CorpusRelation, of: &Entity) -> FactView {
        let row = FactView::scanned(
            the,
            of,
            ValueDataType::String,
            dialog_corpus::encode_key_value_owned(
                &Value::Bytes(vec![0xff, 0xfe]),
                dialog_corpus::NUMBER_BAND,
            ),
        );
        assert!(row.value().is_err(), "the row's value does not decode");
        row
    }

    /// What a cardinality-one read answers of one cell holding `rows`,
    /// in scan order, through a value term of `kind`, picking by
    /// `aggregate` when there is one: the rows slide through the window
    /// the scan folds them through, and the cell's winner is admitted
    /// as the scan admits it.
    fn answers(
        rows: Vec<FactView>,
        kind: ValueDataType,
        aggregate: Option<Selective>,
    ) -> Result<Option<Value>, EvaluationError> {
        let is = Term::<Any>::var("is").with_kind(Kind::from(kind));
        let selector = AttributeQueryAll::new(
            Term::var("the"),
            Term::var("of"),
            is.clone(),
            Term::var("cause"),
        );
        let ranking = aggregate.map(|aggregate| Ranking::new(aggregate, vec![]));
        let mut window: Option<FactView> = None;
        for row in rows {
            slide(&mut window, row, ranking.as_ref(), selector.is())?;
        }
        let Some(winner) = window else {
            return Ok(None);
        };
        let Some(extension) = admitted(&selector, &mut None, &Match::new(), winner, None)? else {
            return Ok(None);
        };
        Ok(Some(extension.lookup(&is)?.content()?))
    }

    /// A cell holding a claim that does not decode beside a readable one
    /// answers the readable one, whatever the read's type, with or without
    /// a pick, in either scan order: a claim this replica cannot read yet
    /// takes no part in the election, so the cell answers as if it were
    /// absent. (The two claims stand equal; when claims stood apart by a
    /// per-fact cause, this was checked with the unreadable claim the
    /// newer and with it the older.)
    #[dialog_common::test]
    fn a_cell_with_a_claim_that_does_not_decode_answers_the_readable_one() -> anyhow::Result<()> {
        let the: CorpusRelation = "item/size".parse()?;
        let of = Entity::new()?;
        let cases = [
            (ValueDataType::UnsignedInt, Value::UnsignedInt(3)),
            (ValueDataType::String, Value::String("hello".into())),
        ];
        for (kind, value) in cases {
            for aggregate in [None, Some(Selective::Max)] {
                let readable = || stored(&the, &of, &value);
                let corrupt = || undecodable(&the, &of);
                for rows in [vec![readable(), corrupt()], vec![corrupt(), readable()]] {
                    let answer = answers(rows, kind, aggregate);
                    assert!(
                        matches!(&answer, Ok(Some(answered)) if *answered == value),
                        "{kind:?} {aggregate:?}: expected {value:?}, got {answer:?}"
                    );
                }
            }
        }
        Ok(())
    }

    /// A cell holding only a claim that does not decode answers nothing,
    /// with or without a pick, and the read does not fail.
    #[dialog_common::test]
    fn a_cell_whose_only_claim_does_not_decode_answers_nothing() -> anyhow::Result<()> {
        let the: CorpusRelation = "item/size".parse()?;
        let of = Entity::new()?;
        for aggregate in [None, Some(Selective::Max)] {
            let answer = answers(
                vec![undecodable(&the, &of)],
                ValueDataType::String,
                aggregate,
            );
            assert!(
                matches!(answer, Ok(None)),
                "{aggregate:?}: expected no answer, got {answer:?}"
            );
        }
        Ok(())
    }

    macro_rules! assert_relation {
        ($branch:expr, $operator:expr, $the:expr, $of:expr, $is:expr) => {{
            $branch
                .transaction()
                .assert($the.clone().of($of.clone()).is($is))
                .commit()
                .publish()
                .perform($operator)
                .await
                .unwrap();
        }};
    }

    #[dialog_common::test]
    async fn it_selects_winner_with_constant_entity() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());

        let query = AttributeQueryOnly::new(
            Term::var("the"),
            Term::from(alice.clone()),
            Term::var("value"),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(
            results.len(),
            1,
            "EAV path should yield one winner per (attribute, entity)"
        );
        assert_eq!(results[0].of(), &alice);

        Ok(())
    }

    /// After a merge of two concurrent installs of a seed (one revision
    /// each, one value per name), every name follows the same revision:
    /// the election compares versions, not facts, so a batch resolves
    /// whole in both scan shapes, and the direction follows causal depth,
    /// not which branch pulled.
    #[dialog_common::test]
    async fn it_follows_one_revision_for_every_name_after_a_merge() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let main = repo.branch("main").open().perform(&operator).await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        let filler = the!("seed/filler");
        let definition = the!("seed/definition");

        macro_rules! install {
            ($branch:expr, $names:expr, $side:expr) => {{
                let mut transaction = $branch.transaction();
                for (index, name) in $names.iter().enumerate() {
                    transaction = transaction.assert(
                        definition
                            .clone()
                            .of(name.clone())
                            .is(format!("{}:{index}", $side)),
                    );
                }
                transaction.commit().publish().perform(&operator).await?;
            }};
        }

        // Which revision every name of a seed resolved to, per scan shape.
        macro_rules! winners {
            ($branch:expr, $names:expr) => {{
                let source = TestEnv::new(&$branch, &operator, RuleRegistry::new());
                let mut by_entity = Vec::new();
                for name in $names.iter() {
                    let query = AttributeQueryOnly::new(
                        Term::from(definition.clone()),
                        Term::from(name.clone()),
                        Term::var("value"),
                        Term::var("cause"),
                    );
                    let results = query.perform(&source).try_vec().await?;
                    assert_eq!(results.len(), 1, "one winner per name");
                    by_entity.push(side_of(results[0].is()));
                }
                let query = AttributeQueryOnly::new(
                    Term::from(definition.clone()),
                    Term::var("name"),
                    Term::var("value"),
                    Term::var("cause"),
                );
                let by_attribute: Vec<_> = query
                    .perform(&source)
                    .try_vec()
                    .await?
                    .iter()
                    .filter(|result| $names.contains(result.of()))
                    .map(|result| side_of(result.is()))
                    .collect();
                assert_eq!(by_attribute.len(), $names.len(), "one winner per name");
                (by_entity, by_attribute)
            }};
        }

        fn side_of(value: &Value) -> String {
            let Value::String(value) = value else {
                panic!("seed values are strings, got {value:?}");
            };
            value.split(':').next().expect("side:index").to_string()
        }

        // A shared base, so the pulls below are merges.
        assert_relation!(main, &operator, filler, Entity::new()?, "base".to_string());
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // main goes one revision deeper before installing its seed;
        // feature installs its own straight away.
        let first: Vec<Entity> = (0..6).map(|_| Entity::new()).collect::<Result<_, _>>()?;
        assert_relation!(
            main,
            &operator,
            filler,
            Entity::new()?,
            "deeper".to_string()
        );
        install!(main, first, "main");
        install!(feature, first, "feature");
        feature
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let (by_entity, by_attribute) = winners!(feature, first);
        assert_eq!(
            by_entity,
            vec!["main"; 6],
            "the deeper revision wins every name"
        );
        assert_eq!(by_attribute, by_entity, "both scan shapes agree");

        // Now feature is the deeper writer of a second seed.
        let second: Vec<Entity> = (0..6).map(|_| Entity::new()).collect::<Result<_, _>>()?;
        assert_relation!(
            feature,
            &operator,
            filler,
            Entity::new()?,
            "deeper".to_string()
        );
        install!(feature, second, "feature");
        install!(main, second, "main");
        feature
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let (by_entity, by_attribute) = winners!(feature, second);
        assert_eq!(
            by_entity,
            vec!["feature"; 6],
            "depth decides, not the branch"
        );
        assert_eq!(by_attribute, by_entity, "both scan shapes agree");

        // A winner stays won: main, which beat feature's install of the
        // first seed, revises half of that seed without ever seeing
        // feature's rows. Feature's rows for those names are still live
        // on feature, so they contest the revision as they contested the
        // install, and lose to it the same way. The untouched half keeps
        // the outcome it had, so no name of the seed changes sides.
        let mut revision = main.transaction();
        for (index, name) in first.iter().take(3).enumerate() {
            revision = revision
                .retract(
                    definition
                        .clone()
                        .of(name.clone())
                        .is(format!("main:{index}")),
                )
                .assert(
                    definition
                        .clone()
                        .of(name.clone())
                        .is(format!("main:{}", index + 10)),
                );
        }
        revision.commit().publish().perform(&operator).await?;
        feature
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let (by_entity, by_attribute) = winners!(feature, first);
        assert_eq!(
            by_entity,
            vec!["main"; 6],
            "a revision built on the winner beats what the winner beat"
        );
        assert_eq!(by_attribute, by_entity, "both scan shapes agree");
        let source = TestEnv::new(&feature, &operator, RuleRegistry::new());
        let revised = AttributeQueryOnly::new(
            Term::from(definition.clone()),
            Term::from(first[0].clone()),
            Term::var("value"),
            Term::var("cause"),
        )
        .perform(&source)
        .try_vec()
        .await?;
        assert_eq!(
            revised[0].is(),
            &Value::String("main:10".into()),
            "the revised names carry the revision's value"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_selects_winner_with_constant_attribute() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let name_attr = the!("person/name");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());
        assert_relation!(branch, &operator, name_attr, bob, "Bob".to_string());
        assert_relation!(branch, &operator, name_attr, bob, "Robert".to_string());

        let query = AttributeQueryOnly::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(
            results.len(),
            2,
            "AEV path should yield one winner per entity"
        );

        let alice_results: Vec<_> = results.iter().filter(|f| f.of() == &alice).collect();
        let bob_results: Vec<_> = results.iter().filter(|f| f.of() == &bob).collect();

        assert_eq!(alice_results.len(), 1);
        assert_eq!(bob_results.len(), 1);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_selects_winner_via_vae_path() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());

        // First find the winner via AEV to know which value wins.
        let aev_query = AttributeQueryOnly::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let aev_results = aev_query.perform(&source).try_vec().await?;
        assert_eq!(aev_results.len(), 1);
        let winner_value = aev_results[0].is().clone();

        // VAE path: only value known, both the and of are variables.
        let vae_query = AttributeQueryOnly::new(
            Term::var("the"),
            Term::var("person"),
            Term::Constant(winner_value.clone()),
            Term::var("cause"),
        );

        let vae_results = vae_query.perform(&source).try_vec().await?;

        assert_eq!(
            vae_results.len(),
            1,
            "VAE path should verify and return the winner"
        );
        assert_eq!(vae_results[0].is(), &winner_value);

        Ok(())
    }

    /// When both attribute and value are known ({the, is}) but entity is
    /// unknown, the VAE scan only sees facts matching that exact value.
    /// If another value is the actual winner for an entity, the scan won't
    /// see it. The challenge/verification path must detect this and filter
    /// out non-winners.
    #[dialog_common::test]
    async fn it_verifies_winner_for_attribute_and_value_known() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let entity = Entity::new()?;

        // Assert two competing values for the same (attribute, entity) pair.
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(entity.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await
            .unwrap();
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(entity.clone())
                    .is("Alicia".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await
            .unwrap();

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        // First, determine which value is the actual winner via an
        // unconstrained Cardinality::One query (entity known -> EAV path).
        let race = the!("person/name")
            .of(Term::from(entity.clone()))
            .is(Term::<String>::var("name"))
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;
        assert_eq!(race.len(), 1);
        let winner_value = race[0].is().clone();
        let (winner, looser) = if winner_value == Value::String("Alice".into()) {
            ("Alice".to_string(), "Alicia".to_string())
        } else {
            ("Alicia".to_string(), "Alice".to_string())
        };

        // Query with {the, is} for the LOSER value.
        // The VAE scan finds it, but verification must reject it.
        let results = the!("person/name")
            .of(Term::var("person"))
            .is(looser.clone())
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;

        assert_eq!(
            results.len(),
            0,
            "The loser value '{}' should be filtered out by winner verification",
            looser,
        );

        // Query with {the, is} for the WINNER value.
        // Verification confirms it is the winner.
        let results = the!("person/name")
            .of(Term::var("person"))
            .is(winner.clone())
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;

        assert_eq!(results.len(), 1, "The winner value should be returned");
        assert_eq!(results[0].of(), &entity);

        Ok(())
    }

    /// {of, is}: entity + value known, attribute unknown.
    /// The challenge path must reject the loser and accept the winner.
    #[dialog_common::test]
    async fn it_verifies_winner_for_entity_and_value_known() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let entity = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(entity.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await
            .unwrap();
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(entity.clone())
                    .is("Alicia".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await
            .unwrap();

        // Determine the winner via EAV (entity known, value unknown).
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let race = the!("person/name")
            .of(Term::from(entity.clone()))
            .is(Term::<String>::var("name"))
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;
        assert_eq!(race.len(), 1);
        let winner_value = race[0].is().clone();
        let (winner, looser) = if winner_value == Value::String("Alice".into()) {
            ("Alice".to_string(), "Alicia".to_string())
        } else {
            ("Alicia".to_string(), "Alice".to_string())
        };

        // {of, is} with the LOSER value -- should return nothing.
        let results = Term::<Relation>::var("relation")
            .of(entity.clone())
            .is(looser.clone())
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;

        assert_eq!(
            results.len(),
            0,
            "{{of, is}} with loser value '{}' should be filtered out",
            looser,
        );

        // {of, is} with the WINNER value -- should return the winner.
        let results = Term::<Relation>::var("relation")
            .of(entity.clone())
            .is(winner.clone())
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;

        assert_eq!(
            results.len(),
            1,
            "{{of, is}} with winner value '{}' should be returned",
            winner,
        );
        assert_eq!(results[0].of(), &entity);

        Ok(())
    }

    /// {is}: only value known.
    /// The challenge path must reject the loser and accept the winner.
    #[dialog_common::test]
    async fn it_verifies_winner_for_value_only_known() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let entity = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(entity.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await
            .unwrap();
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(entity.clone())
                    .is("Alicia".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await
            .unwrap();

        // Determine the winner via EAV.
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let race = the!("person/name")
            .of(Term::from(entity.clone()))
            .is(Term::<String>::var("name"))
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;
        assert_eq!(race.len(), 1);
        let winner_value = race[0].is().clone();
        let (winner, looser) = if winner_value == Value::String("Alice".into()) {
            ("Alice".to_string(), "Alicia".to_string())
        } else {
            ("Alicia".to_string(), "Alice".to_string())
        };

        // {is} with the LOSER value -- should return nothing.
        let results = Term::<Relation>::var("relation")
            .of(Term::var("person"))
            .is(looser.clone())
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;

        assert_eq!(
            results.len(),
            0,
            "{{is}} with loser value '{}' should be filtered out",
            looser,
        );

        // {is} with the WINNER value -- should return the winner.
        let results = Term::<Relation>::var("relation")
            .of(Term::var("person"))
            .is(winner.clone())
            .cardinality(Cardinality::One)
            .perform(&source)
            .try_vec()
            .await?;

        assert_eq!(
            results.len(),
            1,
            "{{is}} with winner value '{}' should be returned",
            winner,
        );
        assert_eq!(results[0].of(), &entity);

        Ok(())
    }

    /// An *optional* `is` whose variable an earlier premise bound to
    /// a value the entity does NOT have must NOT emit an Absent
    /// fallback. The fact exists (the entity has the attribute with a
    /// different value); the miss is a value mismatch, not absence.
    /// "Absent" means "no fact for this attribute," so a Required
    /// field in the same situation yields zero rows; the optional
    /// field must agree on the row count (zero), never assert the
    /// attribute is missing when it is merely different.
    ///
    /// Before the fix, the sliding-window winner failed the resolved
    /// value constraint, `produced` stayed false, and the fallback
    /// fired on `is_optional()` alone, binding the already-Present
    /// `is` variable to Absent, which errors and aborts the whole
    /// stream.
    #[dialog_common::test]
    async fn it_does_not_emit_absent_on_optional_value_mismatch() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let bob = Entity::new()?;
        let nickname_attr = the!("person/nickname");

        // Bob HAS a nickname, but it is "Bobby".
        assert_relation!(branch, &operator, nickname_attr, bob, "Bobby".to_string());

        // Optional `is` (set-widened): a missing fact would normally
        // yield one Absent fallback row.
        let optional_is: Term<Any> = Term::<Option<String>>::var("nickname").into();
        let query = AttributeQueryOnly::new(
            Term::from(the!("person/nickname")),
            Term::from(bob.clone()),
            optional_is.clone(),
            Term::var("cause"),
        );

        // An earlier premise constrained ?nickname to "Ali": a value
        // Bob does not have.
        let mut seed = Match::new();
        seed.bind(&optional_is, Value::from("Ali".to_string()))?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results =
            Selection::try_vec(Application::evaluate(query, seed.seed(), &source)).await?;

        assert_eq!(
            results.len(),
            0,
            "a value mismatch on an optional field is NOT absence: \
             the attribute exists with a different value, so no row \
             (and certainly no Absent fallback) should be produced"
        );

        Ok(())
    }

    /// Asked under which attributes an entity holds another, the answer is
    /// that of a read of all the entity's claims, whichever way ends first:
    /// over entities of few claims and of many, members that few hold and
    /// that many do, and cells where the member lost to another claim.
    #[dialog_common::test]
    async fn it_finds_a_member_as_a_read_of_every_claim_does() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut random = 0x9e37_79b9_u64;
        let mut below = |bound: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % bound
        };
        let few = FEW as u64;
        let sizes = [1, few - 1, few, few + 1, 2 * few + 5, 5 * few];
        let holder = |at: usize| format!("list:{at}").parse::<Entity>();
        let member = |at: u64| format!("item:{at}").parse::<Entity>();
        // Two commits, each a claim of its own in the cells that both name,
        // of which the read elects one, and a third that takes some back.
        let mut told = Vec::new();
        for round in 0..2 {
            let mut transaction = branch.transaction();
            for (at, size) in sizes.into_iter().enumerate() {
                for key in 0..size {
                    if round == 1 && below(4) != 0 {
                        continue;
                    }
                    // Item 0 is all over the lists, and most others are rare.
                    let item = [0, 1 + below(3), 4 + below(400)][below(3) as usize];
                    let entry = AttributeStatement {
                        the: format!("list.entry/k{key:04}").parse()?,
                        of: holder(at)?,
                        is: Value::Entity(member(item)?),
                        cardinality: Some(Cardinality::Many),
                    };
                    told.push(entry.clone());
                    transaction = transaction.assert(entry);
                }
            }
            transaction.commit().publish().perform(&operator).await?;
        }
        let mut transaction = branch.transaction();
        for entry in told.drain(..).filter(|_| below(5) == 0) {
            transaction = transaction.retract(entry);
        }
        transaction.commit().publish().perform(&operator).await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let read = |of: Entity, is: Term<Any>| {
            AttributeQueryOnly::new(Term::var("the"), Term::from(of), is, Term::blank())
                .perform(&source)
                .try_vec()
        };
        let (mut found, mut lost) = (0, 0);
        for (at, size) in sizes.into_iter().enumerate() {
            let every = read(holder(at)?, Term::var("is")).await?;
            let left = every.len() as u64;
            assert!(left <= size && left >= size / 2, "{left} of {size}");
            for item in (0..12).chain([4 + below(400), 4 + below(400), 999]) {
                let item = Value::Entity(member(item)?);
                let expected: Vec<_> = every
                    .iter()
                    .filter(|claim| *claim.is() == item)
                    .map(|claim| claim.the().clone())
                    .collect();
                let answered: Vec<_> = read(holder(at)?, Term::Constant(item.clone()))
                    .await?
                    .iter()
                    .map(|claim| claim.the().clone())
                    .collect();
                assert_eq!(answered, expected, "{item:?} in list {at}");
                let claims = AttributeQueryAll::new(
                    Term::var("the"),
                    Term::from(holder(at)?),
                    Term::Constant(item),
                    Term::blank(),
                )
                .perform(&source)
                .try_vec()
                .await?;
                found += answered.len();
                lost += claims.len() - answered.len();
            }
        }
        assert!(found > 100 && lost > 20, "{found} found, {lost} lost");
        Ok(())
    }

    /// When entity is a variable that gets bound by an earlier premise in
    /// the selection, the per-match dispatch should resolve it and use the
    /// sliding window path rather than the challenge path.
    #[dialog_common::test]
    async fn it_uses_sliding_window_when_entity_bound_at_eval_time() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());

        // Query with entity as a variable.
        let query = AttributeQueryOnly::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
        );

        // Pre-bind the entity variable in the incoming selection,
        // simulating what would happen when a prior premise binds it.
        let mut seed = Match::new();
        seed.bind(&Term::<Any>::var("person"), Value::Entity(alice.clone()))
            .unwrap();

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = Application::evaluate(query, seed.seed(), &source);
        let results = Selection::try_vec(results).await?;

        assert_eq!(
            results.len(),
            1,
            "Should use sliding window and yield one winner when entity is pre-bound"
        );

        Ok(())
    }

    /// A key records that a value is a composite, not whether it is a map, a
    /// tuple or a list. A read typed by one of them finds that one alone:
    /// every value of it for `many`, and the newest among those for `one`,
    /// though a newer value of another kind stands in the same cell.
    #[dialog_common::test]
    async fn it_reads_one_kind_of_composite_by_the_type_of_its_term() -> anyhow::Result<()> {
        use crate::attribute::query::AttributeQuery;
        use crate::corpus::{Composite, Type as ValueType};
        use crate::planner::Planner;
        use crate::{AttributeStatement, Cardinality, Environment, Premise, Proposition};
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let doc = Entity::new()?;
        let items = || [Value::UnsignedInt(1), Value::UnsignedInt(2)];
        let map = Value::Composite(Composite::map([(
            Value::String("a".into()),
            Value::UnsignedInt(1),
        )])?);
        let tuple = Value::Composite(Composite::tuple(items())?);
        let list = Value::Composite(Composite::list(items())?);
        for value in [&map, &tuple, &list] {
            branch
                .transaction()
                .assert(AttributeStatement {
                    the: the!("doc/body"),
                    of: doc.clone(),
                    is: value.clone(),
                    cardinality: Some(Cardinality::Many),
                })
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        let any = Kind::from(ValueType::Composite);
        let cases = [
            (Kind::from(ValueType::Map), vec![&map], &map),
            (Kind::from(ValueType::Tuple), vec![&tuple], &tuple),
            (Kind::from(ValueType::List), vec![&list], &list),
            (any, vec![&map, &tuple, &list], &list),
        ];
        for (kind, held, newest) in cases {
            for (cardinality, expected) in
                [(Cardinality::Many, held), (Cardinality::One, vec![newest])]
            {
                for of in [Term::from(doc.clone()), Term::var("doc")] {
                    let label = format!("{kind} {cardinality:?} {of:?}");
                    let query = AttributeQuery::new(
                        Term::from(the!("doc/body")),
                        of,
                        Term::<Any>::typed_var("body", kind.clone()),
                        Term::blank(),
                        Some(cardinality),
                    );
                    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
                    let plan = Planner::from(vec![Premise::Assert(Proposition::Attribute(
                        Box::new(query),
                    ))])
                    .plan(&Environment::new())?;
                    let rows =
                        Selection::try_vec(plan.evaluate(Match::new().seed(), &source)).await?;
                    let mut found = Vec::new();
                    for row in &rows {
                        found.push(row.lookup(&Term::<Any>::var("body"))?.content()?);
                    }
                    assert_eq!(found.len(), expected.len(), "{label}: {found:?}");
                    for value in &expected {
                        assert!(found.contains(value), "{label}: {found:?}");
                    }
                }
            }
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_keeps_a_fact_with_no_cause_under_a_named_cause_and_a_range() -> anyhow::Result<()> {
        use crate::attribute::query::AttributeQuery;
        use crate::planner::Planner;
        use crate::{Cardinality, Environment, Premise, Proposition};
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_relation!(branch, &operator, the!("person/age"), Entity::new()?, 30u64);
        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the!("person/age")),
                Term::var("person"),
                Term::var("age"),
                Term::var("cause"),
                Some(Cardinality::One),
            )))),
            Term::<Any>::var("age").at_least(Term::<Any>::Constant(Value::UnsignedInt(10))),
        ])
        .plan(&Environment::new())?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let rows = Selection::try_vec(plan.evaluate(Match::new().seed(), &source)).await?;
        assert_eq!(rows.len(), 1);
        Ok(())
    }

    /// A scan that states an interval of its own in its term, beside a comparison in
    /// the same rule. The stated interval filters nothing by itself, so it must not
    /// narrow the scan that the comparison proves a range for.
    #[dialog_common::test]
    async fn it_does_not_narrow_a_scan_by_an_interval_that_it_states() -> anyhow::Result<()> {
        use crate::attribute::query::AttributeQuery;
        use crate::corpus::Type as ValueType;
        use crate::planner::Planner;
        use crate::{Cardinality, Environment, Premise, Proposition};
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_relation!(branch, &operator, the!("person/age"), Entity::new()?, 50u64);
        assert_relation!(
            branch,
            &operator,
            the!("person/age"),
            Entity::new()?,
            150u64
        );
        let kind = Kind::from(ValueType::UnsignedInt)
            .with_interval(&Value::UnsignedInt(100), true, true)
            .expect("a natural takes a bound");
        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the!("person/age")),
                Term::var("person"),
                Term::<Any>::typed_var("age", kind),
                Term::blank(),
                Some(Cardinality::One),
            )))),
            Term::<Any>::var("age").at_least(Term::<Any>::Constant(Value::UnsignedInt(10))),
        ])
        .plan(&Environment::new())?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let rows = Selection::try_vec(plan.evaluate(Match::new().seed(), &source)).await?;
        assert_eq!(rows.len(), 2);
        Ok(())
    }
}
