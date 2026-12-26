//! How the rows of a range of a one-valued relation are found.

use dialog_capability::Provider;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    AtHand, Estimate, Extent, FactView, Likelihood, Measure, Measuring, Preload, PreloadRequest,
    Select, Selector,
};
use futures_util::StreamExt as _;
use futures_util::future::join;

/// How a read of the values in a range, or of one value, finds its rows, their
/// entities unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Way {
    /// By the value index, in the order of the values, each row's cell then
    /// looked up for its winner.
    Range {
        /// How many rows there are, where some of them had to be fetched:
        /// that many cells are asked for at once.
        rows: Option<usize>,
        /// Whether the cells are looked up beside those of the relation's
        /// other entities ([`Selector::by_attribute`]), and not each beside
        /// what else its entity has.
        beside: bool,
    },
    /// By the whole relation, each cell with all its facts, and the winners
    /// outside the range passed over.
    Whole,
}

impl Way {
    /// The way of a read that waits for nothing: it reads the least.
    pub(super) const LOCAL: Self = Way::Range {
        rows: None,
        beside: false,
    };
}

/// A relation of no more leaves than this is read whole whatever the range
/// holds: that many blocks asked for together come sooner than two or three
/// that wait for one another.
const FEW: u64 = 8;

/// How many of the relation's index nodes are read before its cells are
/// looked up. With all of them the cells are one round trip away, and a node
/// is over some two hundred leaves.
const NODES: usize = 8;

/// How many rows of a range are read to see whether their cells are at hand. A
/// range of more is not judged by them: rows of one value go by entity, so the
/// first may all have their cells in one block, which was read for another
/// reason.
const READ: usize = 256;

/// How many of those rows, spread over them, have their cells looked for.
const LOOKED_AT: usize = 8;

/// The most cells asked for at once, as many as an evaluation has under way.
const TOGETHER: u64 = 1024;

/// How the rows of `range` are found, `relation` being every fact of the same
/// relation, so that the read waits for no more round trips than it has to.
/// `cell` is what looks up the cell of one of the range's rows. `relation` is
/// `None` where the evaluation reads more of each entity the range finds
/// ([`AttributeQueryAll::followed`]): a cell is then looked up beside what else
/// its entity has, which are the leaves that are read next anyway, and the
/// range is read that way however wide it is.
///
/// [`AttributeQueryAll::followed`]: super::super::all::AttributeQueryAll
///
/// - Where nothing can be fetched, and where the range is at hand with the
///   cells of its rows, there is nothing to wait for. That is seen by some of
///   the cells of a short range, and of a longer one by the whole relation.
/// - Else the index over the range and the index over the relation are read,
///   side by side. The first is what a read of the range begins with, and the
///   second what a read of the relation does. It also leads to every cell: a
///   cell looked up beside the relation's others is one round trip away, and
///   the cells of all rows touch no more leaves than the relation has.
/// - Once the leaves that the range covers hold as many rows as the relation
///   has leaves, the relation is read whole, which spares the range's own
///   leaves and the round trip they take. So is a relation of a [`FEW`]
///   leaves, and one at hand, which waits for nothing.
///
/// So what is held of either read serves the next, whichever it is, and a
/// relation that grows past the point where the choice turns fetches what is
/// new and nothing again.
///
/// The two give the rows in different orders. A merge takes neither for
/// ordered, but where the value is pinned, and there both go by entity
/// (`DynamicAttributeQuery::answers_unsorted`).
pub(super) async fn choose<'a, Env>(
    env: &'a Env,
    range: Selector<Constrained>,
    relation: Option<Selector<Constrained>>,
    cell: impl Fn(&FactView) -> Option<Selector<Constrained>>,
) -> Way
where
    Env: crate::Scope<'a>,
{
    // An error is the read's own to report: it meets it again.
    let measure = async |selector: &Selector<Constrained>, nodes| -> Option<Extent> {
        let selector = selector.clone();
        let measured = Provider::<Measure>::execute(env, Measuring { selector, nodes }).await;
        measured.ok().flatten()
    };
    let (within, whole) = match &relation {
        Some(relation) => join(measure(&range, 0), measure(relation, NODES)).await,
        None => (measure(&range, 0).await, None),
    };
    let Some(within) = within else {
        return Way::LOCAL;
    };
    if Provider::<AtHand>::execute(env, range.clone()).await
        && let Some(beside) = cells_at_hand(env, range.clone(), relation.as_ref(), cell).await
    {
        return Way::Range { rows: None, beside };
    }
    if let (Some(whole), Some(relation)) = (whole, relation)
        && (whole.leaves <= within.within.max(FEW)
            || Provider::<AtHand>::execute(env, relation).await)
    {
        return Way::Whole;
    }
    if within.leaves > 1 {
        // All of it is read, and the index over it is held: its leaves are
        // asked for together, and not each once the one before it is read.
        let whole = PreloadRequest {
            selector: range.clone(),
            likelihood: Likelihood::Needed,
        };
        Provider::<Preload>::execute(env, whole).await;
    }
    let counted = Provider::<Estimate>::execute(env, range).await;
    let rows = counted.ok().flatten().unwrap_or(within.entries);
    Way::Range {
        rows: usize::try_from(rows.min(TOGETHER)).ok(),
        beside: whole.is_some(),
    }
}

/// Whether the cells of the rows of `range`, itself at hand, are at hand
/// beside what else their entities have (`Some(false)`), beside the others of
/// `relation` (`Some(true)`), or neither. Without a `relation` only the first
/// is asked, as the evaluation reads the rest of each entity too.
async fn cells_at_hand<'a, Env>(
    env: &'a Env,
    range: Selector<Constrained>,
    relation: Option<&Selector<Constrained>>,
    cell: impl Fn(&FactView) -> Option<Selector<Constrained>>,
) -> Option<bool>
where
    Env: crate::Scope<'a>,
{
    let rows = Provider::<Select<'_>>::execute(env, range).await.ok()?;
    let rows: Vec<_> = rows.take(READ).collect().await;
    if rows.len() == READ {
        let relation = relation?.clone();
        let held = Provider::<AtHand>::execute(env, relation).await;
        return held.then_some(true);
    }
    let step = rows.len().div_ceil(LOOKED_AT).max(1);
    let cells: Vec<_> = rows
        .into_iter()
        .rev()
        .step_by(step)
        .filter_map(|row| cell(&row.ok()?))
        .collect();
    let ways = [false, true]
        .into_iter()
        .take(1 + usize::from(relation.is_some()));
    'ways: for beside in ways {
        for cell in &cells {
            let cell = match beside {
                true => cell.clone().by_attribute(),
                false => cell.clone(),
            };
            if !Provider::<AtHand>::execute(env, cell).await {
                continue 'ways;
            }
        }
        return Some(beside);
    }
    None
}

#[cfg(test)]
#[path = "way_tests.rs"]
mod tests;
