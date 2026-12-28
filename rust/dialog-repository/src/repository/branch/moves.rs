//! What changed between two heads of a branch, found once for every live
//! query that asks.
//!
//! A live query walks the difference of two trees within its own cover. With
//! a hundred open, a commit that touches none of them cost a hundred walks to
//! find that out. So where [`SHARERS`] are open, the second query to ask about
//! a pair of heads walks the difference for all and leaves the keys that changed
//! here, and each after it tests those against its cover. One that none falls
//! in is done. One that is touched walks its own cover, as a query alone does.
//!
//! The shared walk goes over what the open queries read, taken as one span in
//! each order of the index ([`Reads`]). It reads only what this replica holds,
//! and of a large change only the nodes that say it is large ([`Most`]). Then
//! no keys are kept, and every query walks its own cover: nothing is fetched
//! that no query asked for, and a large pull is held by nobody.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use dialog_capability::{Provider, Resume};
use dialog_corpus::Key;
use dialog_corpus::tree::CorpusNode;
use dialog_search_tree::{
    Change, DialogSearchTreeError, KeyRanges, Prefetch, TreeDifference, nodes,
};
use dialog_storage::Blake3Hash;
use futures_util::TryStreamExt as _;

use crate::Index;
use crate::repository::archive::TreeEnv;

/// The fewest open queries that share. The whole difference costs what two or
/// three walks within a cover do, and the first to ask walks its own.
const SHARERS: usize = 4;

/// The most that the shared walk of one pair of heads reads and keeps. It is
/// so much for each query that is open, about a quarter of what a query's own
/// walk costs, so a walk that stops there has cost little beside the walks
/// that follow it.
#[derive(Clone, Copy)]
struct Most {
    /// The nodes read above the leaves, to learn how many leaves differ.
    index: usize,
    /// The leaves that differ, of both sides together.
    leaves: usize,
    /// The keys that changed: a fact has one in each order of the index, and
    /// its revision a few more.
    keys: usize,
}

impl Most {
    /// At the least enough for a commit of some facts, which changes the path
    /// to a leaf in each order of the index, on both sides.
    fn of(open: usize) -> Self {
        Self {
            index: (4 * open).clamp(32, 512),
            leaves: (8 * open).clamp(16, 1024),
            keys: (16 * open).clamp(256, 4096),
        }
    }
}

/// How many pairs of heads are kept: the queries of one branch are mostly
/// polled between the same two, and one that was not polled for a while asks
/// about a pair of its own.
const PAIRS: usize = 4;

/// The trees of two heads, `None` for a branch with no commit yet.
type Heads = (Option<Blake3Hash>, Option<Blake3Hash>);

/// What is known of the difference between two heads.
#[derive(Clone, Debug)]
enum Known {
    /// One query asked, and walked its own cover.
    Asked,
    /// The keys that changed among what was read then; `None` where the walk
    /// was not finished.
    Walked(Reads, Option<Arc<[Key]>>),
}

/// What the queries read: a span in each order of the index, from the first
/// key one of them reads there to the last.
#[derive(Clone, Debug, Default)]
struct Reads(Arc<KeyRanges<Key>>);

impl Reads {
    fn hold(&self, cover: &KeyRanges<Key>) -> bool {
        let mut spans = cover.spans(Key::tag);
        spans.all(|(start, end)| self.0.contains_span(start, end))
    }

    fn take_in(&mut self, cover: &KeyRanges<Key>) {
        if self.hold(cover) {
            return;
        }
        let mut both = (*self.0).clone();
        for (start, end) in cover.spans(Key::tag) {
            both.insert(start.clone()..=end.clone());
        }
        let mut spans = KeyRanges::new();
        for (start, end) in both.spans(Key::tag) {
            spans.insert(start.clone()..=end.clone());
        }
        self.0 = Arc::new(spans);
    }
}

/// What changed between the heads a branch moved between last. Each live query
/// of the branch holds it, so it goes with the last of them.
#[derive(Debug, Default)]
pub(crate) struct Moves(Mutex<Held>);

#[derive(Debug, Default)]
struct Held {
    /// What the queries read whose answers stand.
    reads: Reads,
    pairs: VecDeque<(Heads, Known)>,
}

/// Where the live queries of one branch find the [`Moves`] they share, through
/// whichever handle or stack each was opened.
#[derive(Clone, Debug, Default)]
pub(crate) struct MovesSlot(Arc<Mutex<Weak<Moves>>>);

impl MovesSlot {
    /// What the queries now open share, or what the first of them will.
    pub(super) fn shared(&self) -> Arc<Moves> {
        let mut held = self.0.lock().expect("moves lock");
        held.upgrade().unwrap_or_else(|| {
            let moves = Arc::default();
            *held = Arc::downgrade(&moves);
            moves
        })
    }
}

impl Moves {
    /// Take in what a query reads, once its answer stands: the walks after it
    /// go over that too.
    pub(super) fn read(&self, cover: &KeyRanges<Key>) {
        self.0.lock().expect("moves lock").reads.take_in(cover);
    }

    /// The keys that differ between `previous` and `next`, the trees of
    /// `heads`, with every one in `cover` among them. `None` where the caller
    /// has to walk its own cover: few are open, it is the first to ask, it
    /// reads what was not walked, or the difference is not to be had cheaply.
    pub(super) async fn between(
        self: &Arc<Self>,
        heads: Heads,
        cover: &KeyRanges<Key>,
        previous: Index,
        next: Index,
        env: &dyn TreeEnv,
    ) -> Option<Arc<[Key]>> {
        let open = Arc::strong_count(self);
        if open < SHARERS {
            return None;
        }
        let (known, reads) = {
            let held = self.0.lock().expect("moves lock");
            let known = held.pairs.iter().find(|(pair, _)| *pair == heads);
            (known.map(|(_, known)| known.clone()), held.reads.clone())
        };
        match known {
            None => {
                self.keep(heads, Known::Asked);
                None
            }
            Some(Known::Asked) => {
                let keys = differing(previous, next, &reads.0, Most::of(open), env).await;
                self.keep(heads, Known::Walked(reads, keys.clone()));
                keys
            }
            Some(Known::Walked(reads, keys)) => keys.filter(|_| reads.hold(cover)),
        }
    }

    fn keep(&self, heads: Heads, known: Known) {
        let pairs = &mut self.0.lock().expect("moves lock").pairs;
        pairs.retain(|(pair, _)| *pair != heads);
        pairs.push_front((heads, known));
        pairs.truncate(PAIRS);
    }
}

/// Every key of `reads` that differs between two trees, where this replica holds what
/// tells them and they are not more than `most`.
async fn differing(
    previous: Index,
    next: Index,
    reads: &KeyRanges<Key>,
    most: Most,
    env: &dyn TreeEnv,
) -> Option<Arc<[Key]>> {
    let (previous, next) = (previous.locally(), next.locally());
    let env = AtMost {
        env,
        left: AtomicUsize::new(most.index),
    };
    let reads = [reads];
    let lazy = Prefetch::Lazy;
    let differ = TreeDifference::compute_covered(&previous, &next, &env, &env, &reads, lazy);
    let differ = Box::pin(differ).await.ok()?;
    let leaves = differ.divergent_bounds().len();
    if leaves > most.leaves {
        return None;
    }
    env.left.store(leaves, Ordering::Relaxed);
    let mut changes = Box::pin(differ.changes_covered(&reads));
    let mut keys = Vec::new();
    // A node that is not held, or is past the most, fails the walk.
    while let Some(change) = changes.try_next().await.ok()? {
        let (Change::Add(entry) | Change::Remove(entry)) = change;
        let key: &[u8] = entry.key.as_ref();
        keys.push(Key::from(key.to_vec()));
        if keys.len() > most.keys {
            return None;
        }
    }
    Some(keys.into())
}

/// An environment that answers `left` reads, and has nothing after them.
struct AtMost<'a> {
    env: &'a dyn TreeEnv,
    left: AtomicUsize,
}

impl Provider<nodes::Read<CorpusNode>> for AtMost<'_> {
    fn execute(
        &self,
        read: nodes::Read<CorpusNode>,
    ) -> Resume<'_, Result<Option<CorpusNode>, DialogSearchTreeError>> {
        let left = self.left.load(Ordering::Relaxed);
        if left == 0 {
            return Resume::now(Ok(None));
        }
        self.left.store(left - 1, Ordering::Relaxed);
        read.perform(self.env)
    }
}

impl Provider<nodes::Preload<CorpusNode>> for AtMost<'_> {
    fn execute(&self, _: nodes::Preload<CorpusNode>) -> Resume<'_, ()> {
        Resume::now(())
    }
}
