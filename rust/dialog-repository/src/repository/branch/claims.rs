use crate::{Branch, Select};
use dialog_capability::Provider;
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{DialogCorpusError, Narrowest, Selector, selector::Constrained};
use dialog_search_tree::{Extents, nodes};

/// The branch's fact index with remote fallback.
///
/// Created by [`Branch::index`]. Queries will replicate blocks
/// from the remote on demand if the branch has a remote upstream.
pub struct BranchClaims<'a> {
    branch: &'a Branch,
}

impl<'a> BranchClaims<'a> {
    /// Select facts matching the selector.
    pub fn select(self, selector: Selector<Constrained>) -> Select<'a> {
        Select::new(self.branch, selector)
    }

    /// Which of `selectors` to begin a join with, by how many facts of this
    /// branch each finds ([`Narrowest`]).
    pub async fn narrowest<S>(
        self,
        selectors: Vec<Selector<Constrained>>,
        store: S,
    ) -> Result<Option<usize>, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSend
            + ConditionalSync
            + Clone,
    {
        let mut reads = Vec::with_capacity(selectors.len());
        for selector in selectors {
            let extent = Select::new(self.branch, selector).extent(store.clone());
            reads.push(extent.await?.into_iter().collect());
        }
        Ok(Extents::new(reads)
            .narrowest(Narrowest::TOGETHER, &store)
            .await?)
    }
}

impl Branch {
    /// The branch's fact index.
    ///
    /// Use `.select(selector).perform(&env)` to query facts.
    /// If the branch has a remote upstream, missing blocks are
    /// replicated on demand.
    pub fn claims(&self) -> BranchClaims<'_> {
        BranchClaims { branch: self }
    }
}
