use dialog_capability::Command;

use crate::selector::Constrained;
use crate::{DialogCorpusError, Selector};

/// Command for estimating how many facts a selector's key range spans,
/// without scanning them.
///
/// Answered from the range's two edge paths: children the range covers
/// whole contribute their [`Scale`](dialog_search_tree::Scale) unread, the
/// edge children are descended (at most two blocks per level, the blocks a
/// scan reads first and last anyway), and a leaf is counted exactly. The
/// result is an advisory upper bound on the entry count, suitable for a
/// planner choosing between join strategies, not an exact count.
///
/// A planner uses it to compare the range sizes of independent scans: a merge
/// that reads every range in full only wins over a nested loop when the ranges
/// are comparably broad, which this lets the evaluator check with real
/// tree-derived numbers instead of the cost model's fixed constants.
pub struct Estimate;

impl Command for Estimate {
    type Input = Selector<Constrained>;
    /// An advisory upper-bound entry count for the selector's range. `None`
    /// when the tree is empty or the estimate is unavailable, in which case a
    /// caller should treat the range as unknown (maximally broad).
    type Output = Result<Option<u64>, DialogCorpusError>;
}

/// Command for asking at most how many facts a selector's key range spans, by
/// what is held locally and without fetching anything.
///
/// It is told as an [`Estimate`] is, a block on an edge of the range that is
/// not held counting whole.
///
/// A planner uses it to begin on a small range while an estimate that has to
/// fetch is under way.
pub struct AtMost;

impl Command for AtMost {
    type Input = Selector<Constrained>;
    /// `None` where it cannot be told.
    type Output = Option<u64>;
}

/// Command for asking whether what a selector reads is held locally, without
/// fetching anything: `false` where a scan of it would have to ask a remote
/// for a block first.
///
/// The range's edge paths are what is looked at, as by [`Estimate`]. For the
/// few facts of one entity that is all a scan of them reads.
///
/// A planner uses it where one plan is the faster over what is held and the
/// other fetches fewer blocks.
pub struct AtHand;

impl Command for AtHand {
    type Input = Selector<Constrained>;
    type Output = bool;
}

/// Command for asking whether all that each of several selectors reads is
/// held locally, without fetching anything: `false` where a scan of one of
/// them would have to ask a remote for a block first.
///
/// The selectors' ranges are looked at in one walk, which reads a node once
/// however many of them it serves: many lookups that lie in few leaves cost
/// few reads. The whole of each range is looked at, so it is for selectors
/// that select little each, as the facts of one entity.
pub struct EachAtHand;

impl Command for EachAtHand {
    type Input = Vec<Selector<Constrained>>;
    type Output = bool;
}
