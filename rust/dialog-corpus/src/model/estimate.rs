use dialog_capability::Command;
pub use dialog_search_tree::Extent;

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

/// Command for asking how many facts a selector's key range spans and how
/// many leaves hold them, read from the index alone: no leaf is read.
///
/// A scan of the range reads those index nodes before its first leaf, so
/// asking first adds nothing to what it reads or waits for, where
/// [`Estimate`] reads the leaves at the range's edges too. For a reader with
/// two ranges to choose between, by the blocks each would fetch.
pub struct Measure;

/// What a [`Measure`] is asked of.
#[derive(Debug, Clone)]
pub struct Measuring {
    /// The facts whose range is measured.
    pub selector: Selector<Constrained>,
    /// How many index nodes the range covers whole may be read as well, where
    /// there are no more: 0 to read only those a scan begins with. A reader
    /// that goes on to look up facts anywhere in the range reads them anyway,
    /// and here they are read side by side.
    pub nodes: usize,
}

impl Command for Measure {
    type Input = Measuring;
    /// `None` when the tree is empty, when nothing is known of the range, and
    /// where nothing can be fetched, so that one read waits for no more than
    /// the other.
    type Output = Result<Option<Extent>, DialogCorpusError>;
}

/// Command for asking whether what a selector reads is held locally, without
/// fetching anything: `false` where a scan of it would have to ask a remote
/// for a block first.
///
/// Every block of the range is looked at, until one is missing. So that asking
/// costs little beside the read, a range of many leaves is not looked through
/// and is said not to be held, whether it is or not.
///
/// A planner uses it where one plan is the faster over what is held and the
/// other fetches fewer blocks.
pub struct AtHand;

impl Command for AtHand {
    type Input = Selector<Constrained>;
    type Output = bool;
}

/// Command for asking whether anything that is read can be missing here and
/// be fetched. Where nothing can, a reader has no wait to spare and takes the
/// read that does the least work, with nothing asked of [`AtHand`] or
/// [`Measure`] first.
pub struct Fetches;

impl Command for Fetches {
    type Input = ();
    type Output = bool;
}

/// Command for asking which of several reads to begin with, by how many facts
/// each finds: its place among them, or `None` where nothing is known of them.
/// The first is the read that would be made if nobody asked. It is left for
/// another only where that finds nothing, or where the first finds more than
/// [`TOGETHER`](Self::TOGETHER) and the other clearly fewer.
///
/// Answered from the nodes a scan of each reads first, over every line that
/// is read. Whoever asks begins with the first meanwhile and goes on with it
/// where that is answered before this is, so that nothing waits longer than
/// if nobody had asked
/// ([`Extents::narrowest`](dialog_search_tree::Extents::narrowest)), where
/// [`Estimate`] reads the leaves at both ends of a range before a scan would
/// ask for those between them.
///
/// A planner asks where several reads may begin a query and what each costs
/// follows from how many facts there are.
pub struct Narrowest;

impl Narrowest {
    /// How many facts a join looks up at once: that many take the round
    /// trips one takes, so finding fewer would save none.
    pub const TOGETHER: u64 = 256;
}

impl Command for Narrowest {
    type Input = Vec<Selector<Constrained>>;
    type Output = Result<Option<usize>, DialogCorpusError>;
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
