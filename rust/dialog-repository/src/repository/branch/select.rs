use dialog_capability::Provider;
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::{ConditionalSend, ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::CorpusExt;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::tree::selector_range;
use dialog_corpus::{DialogCorpusError, Extent, Fact, FactStream, FactView, Measuring, Selector};
use dialog_effects::archive::Get;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_search_tree::nodes;
use dialog_search_tree::{
    DialogSearchTreeError, Manifest, NodeBody, RangeExtent, Traversable as _, Visit,
};
use dialog_storage::Blake3Hash;
use futures_util::{Stream, StreamExt as _, TryStreamExt as _, pin_mut};
use std::ops::{Bound, RangeInclusive};

use dialog_effects::archive::prelude::CatalogScope;

use crate::repository::archive::erased;
use crate::repository::source::{Live, View};
use crate::{Branch, Index};

/// The most leaves of a range that are looked through to say that it is held
/// whole ([`Select::at_hand`]). To a reader that takes one row, each is a leaf
/// read from the disk for nothing.
const HELD_LEAVES: usize = 64;

/// Command struct for selecting artifacts from a branch or a snapshot.
///
/// A select reads one revision: the one its line stood at when the
/// select was made (see [`View`]). A commit that lands on the branch
/// afterwards is read by the next select, not by this one.
pub struct Select<'a> {
    view: View<'a>,
    selector: Selector<Constrained>,
}

impl<'a> Select<'a> {
    /// Create a select command for the given branch and artifact
    /// selector, over the branch as it stands now.
    pub fn new(branch: &'a Branch, selector: Selector<Constrained>) -> Self {
        Self::from_view(Live::from(branch).pin(), selector)
    }

    /// Create a select command for the given pinned line (branch or
    /// snapshot) and artifact selector.
    pub(crate) fn from_view(view: View<'a>, selector: Selector<Constrained>) -> Self {
        Self { view, selector }
    }

    fn tree_hash(&self) -> Option<Blake3Hash> {
        self.view.root()
    }

    /// The catalog (archive index) scoped to this line's subject.
    pub fn catalog(&self) -> CatalogScope {
        self.view.catalog()
    }
}

/// The format [`Manifest`] of a line's tree: the manifest its root node
/// carries, or, for a line with no tree yet, the one its empty tree holds
/// (the format its first commit creates the tree under). Rows scanned from
/// the line are keyed under it, so anything compared against them — an
/// overlay row, a retracted fact, a demanded range — is keyed under it too.
pub(crate) async fn line_manifest<Env>(
    view: &View<'_>,
    env: &Env,
) -> Result<Manifest, DialogCorpusError>
where
    Env: Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Holds
        + ConditionalSync
        + ?Sized,
{
    Ok(view.tree().manifest(&env).await?)
}

impl<'a> Select<'a> {
    /// Materialize every row: the select's streams yield owned
    /// [`Fact`]s instead of borrowed-access [`FactView`]s.
    ///
    /// `select(..).to_owned().perform(..)` is the drop-in spelling for
    /// consumers of the pre-view API; prefer reading fields off the views
    /// where the rows never leave the caller's scope.
    // to_owned takes `self` because the select statement is a builder the
    // terminal perform/execute consumes; there is no `&self` version to
    // convert from.
    #[allow(clippy::wrong_self_convention)]
    pub fn to_owned(self) -> SelectOwned<'a> {
        SelectOwned(self)
    }
}

impl Select<'_> {
    /// Execute the select, using fallback to remote if the line is a
    /// branch with a remote upstream.
    ///
    /// Rows stream as borrowed-access [`FactView`]s; chain
    /// [`to_owned`](Self::to_owned) before this call for owned
    /// [`Fact`]s. The per-item error type remains
    /// [`DialogCorpusError`] because stream items surface
    /// fact-decoding errors that the caller may want to inspect
    /// directly.
    pub async fn perform<Env>(
        self,
        env: &Env,
    ) -> Result<impl Stream<Item = Result<FactView, DialogCorpusError>>, DialogSearchTreeError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        // A block missing locally hydrates through the env, from the
        // remotes the subject's open branches track. A remote that failed
        // to load fails such a read with the load failure as its cause
        // instead of a bare not-found, while what the local archive holds
        // still reads.
        self.execute(erased(env)).await
    }

    /// The tree this select scans, with its root block probed eagerly.
    async fn probed_tree<S>(&self, store: &S) -> Result<Index, DialogSearchTreeError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Holds
            + ConditionalSync,
    {
        // Tree hydration is lazy (nodes load on demand during the scan),
        // but unreachable branches should fail here rather than midway
        // through the stream, so probe the root block eagerly. The load
        // hydrates a root the replica lacks from where the subject's blocks
        // live, replicating it locally.
        //
        // The probe reads like every tree read: the root is the single
        // most-reused block, and a multi-premise query re-selects the same
        // branch once per outer binding, so the first select keeps it in
        // the node cache the env holds and the rest (and the scan's own
        // root read) are answered from there, while a genuine miss still
        // fetches and a truly absent root fails fast.
        let subject = self.view.subject();
        Ok(match self.tree_hash() {
            Some(tree_hash) => {
                let root = NodeHash::from(tree_hash);
                let tree = Index::at(subject, root.clone());
                // The root a tree links to: absent is an error.
                tree.reading().node::<CorpusNode, _>(store, &root).await?;
                tree
            }
            // No revision means no tree to probe or scan: the select runs
            // over the empty index and yields nothing.
            None => Index::empty_in(subject),
        })
    }

    /// Execute the select against the given content-addressed store.
    ///
    /// Unlike [`perform`](Self::perform) this reads through the given
    /// environment as it is, by value: a borrowed environment (`&env`) or
    /// the trait object a query session reads through.
    pub async fn execute<'s, S>(
        self,
        store: S,
    ) -> Result<
        impl Stream<Item = Result<FactView, DialogCorpusError>> + 's + use<'s, S>,
        DialogSearchTreeError,
    >
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSend
            + ConditionalSync
            + Clone
            + 's,
    {
        let tree = self.probed_tree(&store).await?;
        // EAV/AEV/VAE dispatch + per-entry filtering lives in the shared
        // `CorpusExt::scan` so branch scans and Changes-overlay
        // scans agree on key order — that adjacency invariant is what
        // the cardinality-one sliding window relies on.
        Ok(tree.scan(store, self.view.spill_cache(), self.selector))
    }

    /// [`execute`](Self::execute), with the scan stream built directly in
    /// its box. The stream is several KiB of state; returned by value it
    /// was copied through each future and result it passed on the way to
    /// the box a query environment keeps it in.
    pub(crate) async fn execute_boxed<'s, S>(
        self,
        store: S,
    ) -> Result<FactStream<'s>, DialogSearchTreeError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSend
            + ConditionalSync
            + Clone
            + 's,
    {
        let tree = self.probed_tree(&store).await?;
        Ok(Box::pin(tree.scan(
            store,
            self.view.spill_cache(),
            self.selector,
        )))
    }

    /// [`execute_boxed`](Self::execute_boxed) in reverse: the same rows,
    /// the greatest key first (see
    /// [`CorpusExt::scan_reverse`](dialog_corpus::tree::CorpusExt::scan_reverse)).
    pub(crate) async fn execute_reverse_boxed<'s, S>(
        self,
        store: S,
    ) -> Result<FactStream<'s>, DialogSearchTreeError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSend
            + ConditionalSync
            + Clone
            + 's,
    {
        let tree = self.probed_tree(&store).await?;
        Ok(Box::pin(tree.scan_reverse(
            store,
            self.view.spill_cache(),
            self.selector,
        )))
    }

    /// Estimate this selector's range size, picking a store the same way
    /// [`perform`](Self::perform) does. See [`estimate`](Self::estimate).
    pub async fn estimate_perform<Env>(self, env: &Env) -> Result<Option<u64>, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        self.estimate(erased(env)).await
    }

    /// The extent of this selector's range, picking a store the same way
    /// [`perform`](Self::perform) does. See [`measure`](Self::measure).
    pub async fn measure_perform<Env>(
        self,
        nodes: usize,
        env: &Env,
    ) -> Result<Option<Extent>, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        self.measure(nodes, erased(env)).await
    }

    /// An advisory upper-bound estimate of how many facts this selector's
    /// range spans, read from the range's edge paths (see
    /// [`CorpusExt::estimate`](dialog_corpus::tree::CorpusExt::estimate)).
    ///
    /// A couple of blocks per level rather than a scan, for a planner
    /// comparing scan sizes.
    /// This estimates against the line's tree only; it ignores any pending
    /// `Changes` overlay, whose in-memory edits are small relative to the tree
    /// and do not change the order-of-magnitude answer a strategy choice
    /// needs. Returns `None` for an empty tree.
    pub async fn estimate<S>(self, store: S) -> Result<Option<u64>, DialogCorpusError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSend
            + ConditionalSync
            + Clone,
    {
        let Some(tree_hash) = self.tree_hash() else {
            return Ok(None);
        };
        let tree = Index::at(self.view.subject(), NodeHash::from(tree_hash));
        tree.estimate(store, self.selector).await
    }

    /// How many facts and leaves this selector's range spans, no leaf being
    /// read (see [`CorpusExt::measure`](dialog_corpus::tree::CorpusExt::measure)).
    /// Of the line's tree only, as [`estimate`](Self::estimate) is.
    pub async fn measure<S>(
        self,
        nodes: usize,
        store: S,
    ) -> Result<Option<Extent>, DialogCorpusError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSend
            + ConditionalSync
            + Clone,
    {
        let Some(tree_hash) = self.tree_hash() else {
            return Ok(None);
        };
        let tree = Index::at(self.view.subject(), NodeHash::from(tree_hash));
        let selector = self.selector;
        tree.measure(store, Measuring { selector, nodes }).await
    }

    /// This selector's range as it is compared with those of other reads of
    /// this line, or `None` for a line with no tree.
    pub(crate) async fn extent<S>(self, store: S) -> Result<Option<RangeExtent>, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSend
            + ConditionalSync
            + Clone,
    {
        let Some(tree_hash) = self.tree_hash() else {
            return Ok(None);
        };
        let tree = Index::at(self.view.subject(), NodeHash::from(tree_hash));
        tree.extent(store, self.selector).await.map(Some)
    }

    /// Whether this replica holds every block a scan of this selector's range
    /// reads, the range being no wider than [`HELD_LEAVES`]. Nothing is
    /// fetched.
    pub(crate) async fn at_hand<S>(self, store: S) -> bool
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSend
            + ConditionalSync
            + Clone,
    {
        let Some(tree_hash) = self.tree_hash() else {
            return true;
        };
        let tree = Index::at(self.view.subject(), NodeHash::from(tree_hash)).locally();
        // A node the replica lacks is an error to a local read, and one it
        // cannot read is no more at hand.
        CorpusExt::holds(tree, store, self.selector, HELD_LEAVES).await
    }

    /// Whether this replica holds every node on the way to the range of each
    /// of `selectors` in `view`, and in it. One walk looks at them all, and
    /// nothing is fetched.
    pub(crate) async fn each_at_hand<S>(
        view: View<'_>,
        selectors: &[Selector<Constrained>],
        store: &S,
    ) -> bool
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        let Some(tree_hash) = view.root() else {
            return true;
        };
        let tree = Index::at(view.subject(), NodeHash::from(tree_hash)).locally();
        let Ok(manifest) = tree.manifest(store).await else {
            return false;
        };
        let scope: Vec<RangeInclusive<Vec<u8>>> = selectors
            .iter()
            .map(|selector| {
                let selector = selector.clone().for_manifest(&manifest);
                let (first, last) = selector_range(&selector, &manifest).into_inner();
                first.as_ref().to_vec()..=last.as_ref().to_vec()
            })
            .collect();
        let visits = tree.traverse_available_within(store, &scope);
        pin_mut!(visits);
        while let Some(visit) = visits.next().await {
            if !matches!(visit, Ok(Visit::Present(_))) {
                return false;
            }
        }
        true
    }

    /// Reads every node on the way to this select's range and in it, where
    /// the range spreads over `limit` leaves or fewer. Each level is asked
    /// for at once. Where an index node shows that it spreads over more, no
    /// leaf is read.
    pub(crate) async fn read_few<S>(
        self,
        limit: usize,
        store: &S,
    ) -> Result<(), DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        let Some(tree_hash) = self.tree_hash() else {
            return Ok(());
        };
        let tree = Index::at(self.view.subject(), NodeHash::from(tree_hash));
        let (first, last) =
            selector_range(&self.selector, &tree.manifest(store).await?).into_inner();
        let scope = [first.as_ref().to_vec()..=last.as_ref().to_vec()];
        let visits = tree.traverse_available_within(store, &scope);
        pin_mut!(visits);
        // How many subtrees the range is known to spread over. The walk
        // gives a node before it asks for what is beneath it.
        let mut spread = 1;
        while let Some(visit) = visits.try_next().await? {
            let Visit::Present(node) = visit else {
                return Ok(());
            };
            if let NodeBody::Index(index) = node.body() {
                let start = index.route(scope[0].start())?;
                let end = index.children_within(Bound::Included(scope[0].end().as_slice()))?;
                spread += end.saturating_sub(start + 1);
                if spread > limit {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Read the nodes that this select and one of `other` both begin with,
    /// so that the two can then run at once and find them in the node cache
    /// (see [`CorpusExt::read_shared_route`]).
    pub(crate) async fn read_shared_route<S>(
        self,
        other: Selector<Constrained>,
        store: S,
    ) -> Result<(), DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSend
            + ConditionalSync
            + Clone,
    {
        let Some(tree_hash) = self.tree_hash() else {
            return Ok(());
        };
        let tree = Index::at(self.view.subject(), NodeHash::from(tree_hash));
        CorpusExt::read_shared_route(tree, store, self.selector, other).await
    }

    /// [`execute`](Self::execute) materializing every row from the scan's
    /// own key parse — the fast path behind [`SelectOwned`], which by
    /// definition materializes everything and would otherwise pay a second
    /// key walk per row through the view's `to_owned`.
    async fn execute_owned<'s, S>(
        self,
        store: S,
    ) -> Result<impl Stream<Item = Result<Fact, DialogCorpusError>> + 's, DialogSearchTreeError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSend
            + ConditionalSync
            + Clone
            + 's,
    {
        let tree = self.probed_tree(&store).await?;
        Ok(tree.scan_owned(store, self.view.spill_cache(), self.selector))
    }
}

/// A [`Select`] whose streams materialize every row into an owned
/// [`Fact`] — the explicit opt-in produced by [`Select::to_owned`].
///
/// The query pipeline itself traffics in borrowed-access views
/// (`FactStream` yields [`FactView`]s; the k-way merge and the
/// `Changes` overlay operate on them, and the engine materializes only the
/// rows its filters admit). This form is for CONSUMERS that want every row
/// owned — a collect-everything read, an export — where materializing from
/// the scan's own key parse beats a per-row view + `to_owned` round trip.
pub struct SelectOwned<'a>(Select<'a>);

impl SelectOwned<'_> {
    /// The catalog (archive index) scoped to this line's subject.
    pub fn catalog(&self) -> CatalogScope {
        self.0.catalog()
    }

    /// [`Select::perform`], with every row materialized from the scan's
    /// own key parse (see [`Select::execute_owned`]).
    pub async fn perform<Env>(
        self,
        env: &Env,
    ) -> Result<impl Stream<Item = Result<Fact, DialogCorpusError>>, DialogSearchTreeError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        self.execute(erased(env)).await
    }

    /// [`Select::execute`], with every row materialized from the scan's
    /// own key parse (see [`Select::execute_owned`]).
    pub async fn execute<'s, S>(
        self,
        store: S,
    ) -> Result<impl Stream<Item = Result<Fact, DialogCorpusError>> + 's, DialogSearchTreeError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSend
            + ConditionalSync
            + Clone
            + 's,
    {
        self.0.execute_owned(store).await
    }
}

#[cfg(test)]
mod composite_tests;
#[cfg(test)]
mod number_tests;
#[cfg(test)]
mod tests;
