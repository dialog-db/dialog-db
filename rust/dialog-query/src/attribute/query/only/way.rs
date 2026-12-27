//! How the rows of a range of a one-valued relation are found.

use std::future::poll_fn;
use std::pin::Pin;
use std::task::Poll;

use dialog_capability::Provider;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    AtHand, Estimate, Extent, Likelihood, Measure, Measuring, Preload, PreloadRequest, Selector,
};
use futures_util::future::join;
use futures_util::{StreamExt as _, stream};

use crate::selection::{Match, Selection};

/// The rows a range finds, whose cells' winners are then looked up.
pub(super) type Rows<'a> = Pin<Box<dyn Selection + 'a>>;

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
        /// Whether the leaves of the range after its first are still to be
        /// asked for, once the reader has taken a row.
        rest: bool,
    },
    /// By the whole relation, each cell with all its facts, and the winners
    /// outside the range passed over.
    Whole {
        /// Whether the relation's leaves after its first are still to be
        /// asked for, once the reader has taken a row.
        rest: bool,
    },
}

impl Way {
    /// The way of a read that waits for nothing: it reads the least.
    pub(super) const LOCAL: Self = Way::Range {
        rows: None,
        beside: false,
        rest: false,
    };
}

/// A relation of no more leaves than this is read whole whatever the range
/// holds: that many blocks asked for together come sooner than two or three
/// that wait for one another. So many of a range are asked for together
/// before the reader has taken a row, and more only then.
const FEW: u64 = 8;

/// The relation is read whole where the range covers one in this many of its
/// leaves. A smaller range is read by itself, however many rows it has: where
/// their cells lie side by side they are in few leaves, which the index does
/// not tell.
const SHARE: u64 = 4;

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
/// `rows` reads the range, and is asked to only where it is at hand: what it
/// gives is then returned, for the read to go on with.
/// `cell` is what looks up the cell of one of them. `relation` is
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
///   With the range's own leaves, rows that lie scattered over the relation
///   can so fetch up to one and a quarter times what the relation is, just
///   below the share at which it is read whole. A smaller share would read it
///   whole for rows that lie side by side, at many times their own leaves.
/// - Once the range covers one in [`SHARE`] of the relation's leaves, the
///   relation is read whole, which spares the range's own leaves and the
///   round trip they take. So is a relation of a [`FEW`]
///   leaves, and one at hand, which waits for nothing.
/// - More than a [`FEW`] leaves are asked for together only once the reader has
///   taken a row, as it may stop there.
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
    rows: impl FnOnce() -> Rows<'a>,
    cell: impl Fn(&Match) -> Option<Selector<Constrained>>,
) -> (Way, Option<Rows<'a>>)
where
    Env: crate::Scope<'a>,
{
    // An error is the read's own to report: it meets it again.
    let measure = async |selector: &Selector<Constrained>, nodes| -> Option<Extent> {
        let selector = selector.clone();
        let measured = Provider::<Measure>::execute(env, Measuring { selector, nodes }).await;
        measured.ok().flatten()
    };
    let (mut rows, mut found) = (Some(rows), None);
    if Provider::<AtHand>::execute(env, range.clone()).await
        && let Some(rows) = rows.take()
    {
        let (beside, rows) = cells_at_hand(env, rows(), relation.as_ref(), cell).await;
        found = Some(rows);
        if let Some(beside) = beside {
            let way = Way::Range {
                rows: None,
                beside,
                rest: false,
            };
            return (way, found);
        }
    }
    let (within, whole) = match &relation {
        Some(relation) => join(measure(&range, 0), measure(relation, NODES)).await,
        None => (measure(&range, 0).await, None),
    };
    let Some(within) = within else {
        return (Way::LOCAL, found);
    };
    let ahead = async |selector: &Selector<Constrained>| {
        let request = PreloadRequest {
            selector: selector.clone(),
            likelihood: Likelihood::Needed,
        };
        Provider::<Preload>::execute(env, request).await;
    };
    if let (Some(whole), Some(relation)) = (whole, relation)
        && (whole.leaves <= within.leaves.saturating_mul(SHARE).max(FEW)
            || Provider::<AtHand>::execute(env, relation.clone()).await)
    {
        // Every leaf of it is read, and the index over them is held: they
        // are asked for together, and not each once the one before it is
        // read.
        let rest = whole.leaves > FEW;
        if !rest {
            ahead(&relation).await;
        }
        return (Way::Whole { rest }, None);
    }
    let rest = within.leaves > FEW;
    // The leaves at both ends say how many rows there are. Those of a wide
    // range hold more than are asked for at once. Where the first rows are at
    // hand they are not kept waiting for the others to be counted: their cells
    // are looked up while the other leaves are fetched.
    let mut at_hand = false;
    if !rest && within.leaves > 1 {
        ahead(&range).await;
        if let Some(rows) = rows.take() {
            let (first, rows) = begun(rows()).await;
            (at_hand, found) = (first, Some(rows));
        }
    }
    let rows = match rest || at_hand {
        true => within.entries,
        false => {
            let counted = Provider::<Estimate>::execute(env, range).await;
            counted.ok().flatten().unwrap_or(within.entries)
        }
    };
    let way = Way::Range {
        rows: usize::try_from(rows.min(TOGETHER)).ok(),
        beside: whole.is_some(),
        rest,
    };
    (way, found)
}

/// Whether the first of `rows` is there without waiting for it, and the rows
/// whole.
async fn begun(mut rows: Rows<'_>) -> (bool, Rows<'_>) {
    match poll_fn(|context| Poll::Ready(rows.poll_next_unpin(context))).await {
        Poll::Pending => (false, rows),
        Poll::Ready(None) => (true, Box::pin(stream::empty())),
        Poll::Ready(Some(first)) => (true, Box::pin(stream::iter([first]).chain(rows))),
    }
}

/// Whether the cells of `rows`, a range that is at hand, are at hand
/// beside what else their entities have (`Some(false)`), beside the others of
/// `relation` (`Some(true)`), or neither. Without a `relation` only the first
/// is asked, as the evaluation reads the rest of each entity too. The rows are
/// handed back whole, those looked at among them.
async fn cells_at_hand<'a, Env>(
    env: &'a Env,
    mut rows: Rows<'a>,
    relation: Option<&Selector<Constrained>>,
    cell: impl Fn(&Match) -> Option<Selector<Constrained>>,
) -> (Option<bool>, Rows<'a>)
where
    Env: crate::Scope<'a>,
{
    let mut first = Vec::with_capacity(READ);
    while first.len() < READ
        && let Some(row) = rows.next().await
    {
        first.push(row);
    }
    let read = first.len();
    let step = read.div_ceil(LOOKED_AT).max(1);
    let looked_at = first.iter().rev().step_by(step);
    let cells: Vec<_> = looked_at
        .filter_map(|row| cell(row.as_ref().ok()?))
        .collect();
    let rows: Rows<'a> = Box::pin(stream::iter(first).chain(rows));
    if read == READ {
        let held = match relation {
            Some(relation) => Provider::<AtHand>::execute(env, relation.clone()).await,
            None => false,
        };
        return (held.then_some(true), rows);
    }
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
        return (Some(beside), rows);
    }
    (None, rows)
}

#[cfg(test)]
#[path = "way_tests.rs"]
mod tests;
