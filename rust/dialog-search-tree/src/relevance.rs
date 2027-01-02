//! Which subtrees of a key range a walk may pass over.

use dialog_common::{ConditionalSend, ConditionalSync};

/// Says of a span of keys whether it may hold one a walk is after.
///
/// A walk of a key range reads every node the range touches. Where the keys
/// it is after are only some of those in the range, the separators of an
/// index node can show that a child holds none, and the walk passes over it
/// without reading it.
///
/// An answer of `false` is a proof: no key from `from` up to, not including,
/// `to` is one the walk is after. Either end is `None` where the node does
/// not tell it, and a separator is the shortest byte string that tells two
/// children apart, so it need not be a whole key. Where in doubt, `true`.
pub trait Relevance: ConditionalSend + ConditionalSync {
    /// Whether a key from `from` up to, not including, `to` may be one the
    /// walk is after.
    fn may_hold(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> bool;

    /// Whether this ever answers `false`. A walk that is after every key in
    /// its range rebuilds no separator to ask.
    fn selects(&self) -> bool {
        true
    }

    /// Whether the walk's range is one its reader reads to the end, so that
    /// everything in it is asked for at once. Otherwise the first leaf is
    /// asked for alone, and a reader that stops in it has fetched no more.
    fn reads_whole(&self) -> bool {
        false
    }
}

/// Every key in the range is one the walk is after.
impl Relevance for () {
    fn may_hold(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> bool {
        true
    }

    fn selects(&self) -> bool {
        false
    }
}
