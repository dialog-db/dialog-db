//! A tree subscription uses independent standing queries for the
//! levels of a projection. Only changed rows go through the projection.

use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_query::{Application, Conclusion, EvaluationError};
use thiserror::Error;

use super::{Delta, Subscription};
use crate::{Branch, OpenStackEnv, ProjectedNode, Stack, TreeEdit, TreeEditError, TreeProjection};

/// How one answer contributes nodes: a function of the answer, shareable
/// across threads where the target has them.
pub trait Projector<C, V>:
    Fn(&C, &mut Vec<ProjectedNode<V>>) -> Result<(), EvaluationError>
    + ConditionalSend
    + ConditionalSync
{
}

impl<C, V, F> Projector<C, V> for F where
    F: Fn(&C, &mut Vec<ProjectedNode<V>>) -> Result<(), EvaluationError>
        + ConditionalSend
        + ConditionalSync
{
}

type Project<Q, V> = Box<dyn Projector<<Q as Application>::Conclusion, V>>;

/// A standing query and the nodes one answer contributes. A projector
/// must describe a node the same way when a row arrives and leaves.
pub struct TreeSource<Q: Application, V> {
    query: Q,
    project: Project<Q, V>,
}

impl<Q: Application, V> TreeSource<Q, V> {
    /// Define how each changed row contributes local nodes to the tree.
    /// A node is published under every path its parent is published at.
    pub fn new(query: Q, project: impl Projector<Q::Conclusion, V> + 'static) -> Self {
        Self {
            query,
            project: Box::new(project),
        }
    }
}

/// Failure to obtain one consistent batch of edits.
#[derive(Debug, Error)]
pub enum TreeSubscriptionError {
    /// Reading or projecting a changed row failed.
    #[error(transparent)]
    Query(#[from] EvaluationError),
    /// A fresh evaluation still made the tree invalid. The next poll
    /// evaluates afresh again.
    #[error(transparent)]
    Projection(#[from] TreeEditError),
    /// The branch or stack advanced throughout this poll. Retry to catch
    /// up. Changes already read are retained.
    #[error("tree subscription could not catch a stable snapshot")]
    Busy,
}

type Feed<Q, V> = (Subscription<Q>, Project<Q, V>);
type Pending<Q> = (usize, Delta<<Q as Application>::Conclusion>);

/// A standing projection which emits ordered tree edits.
pub struct TreeSubscription<Q: Application, V> {
    feeds: Vec<Feed<Q, V>>,
    pending: Vec<Pending<Q>>,
    projection: TreeProjection<V>,
    /// Whether the receiver's tree is to be replaced on the next poll:
    /// a batch failed, and the feeds are evaluated afresh.
    reseed: bool,
    /// Whole evaluations of the feeds replaced by a reseed.
    replaced: usize,
}

impl Branch {
    /// Subscribe to a projection built from queries over this branch.
    /// A node whose parent is not published is kept until it is.
    pub fn subscribe_tree<Q: Application, V>(
        &self,
        sources: impl IntoIterator<Item = TreeSource<Q, V>>,
    ) -> TreeSubscription<Q, V> {
        TreeSubscription::new(sources, |query| self.subscribe(query))
    }
}

impl Stack {
    /// Subscribe to a projection built from queries over this stack.
    pub fn tree_subscription<Q: Application, V>(
        &self,
        sources: impl IntoIterator<Item = TreeSource<Q, V>>,
    ) -> TreeSubscription<Q, V> {
        TreeSubscription::new(sources, |query| self.subscription(query))
    }
}

impl<Q: Application, V> TreeSubscription<Q, V> {
    fn new(
        sources: impl IntoIterator<Item = TreeSource<Q, V>>,
        subscribe: impl Fn(Q) -> Subscription<Q>,
    ) -> Self {
        Self {
            feeds: sources
                .into_iter()
                .map(|source| (subscribe(source.query), source.project))
                .collect(),
            pending: Vec::new(),
            projection: TreeProjection::default(),
            reseed: false,
            replaced: 0,
        }
    }
}

impl<Q, V> TreeSubscription<Q, V>
where
    Q: Application + Clone + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    V: Clone + Eq,
{
    /// Whole evaluations performed by the source subscriptions, including
    /// their initial reads, any fallbacks from incremental maintenance,
    /// and the evaluations a reseed started over.
    pub fn recomputes(&self) -> usize {
        self.replaced
            + self
                .feeds
                .iter()
                .map(|(query, _)| query.recomputes())
                .sum::<usize>()
    }

    /// The first poll seeds an empty receiver. Later polls emit only
    /// edits since the last successful poll. The queries must all read
    /// one stable stack stamp before any edits are published.
    ///
    /// A batch the projection refuses is not retried: the feeds are
    /// evaluated afresh, and the poll answers [`TreeEdit::Reset`]
    /// followed by the fresh tree.
    pub async fn poll<Env: OpenStackEnv>(
        &mut self,
        env: &Env,
    ) -> Result<Vec<TreeEdit<V>>, TreeSubscriptionError> {
        if !self.reseed {
            match self.batch(env).await {
                Ok(edits) => return Ok(edits),
                Err(Failure::Read(error)) => return Err(error),
                Err(Failure::Batch(_)) => self.reseed = true,
            }
        }
        self.replaced += self
            .feeds
            .iter()
            .map(|(query, _)| query.recomputes())
            .sum::<usize>();
        for (subscription, _) in &mut self.feeds {
            *subscription = subscription.fresh();
        }
        self.pending.clear();
        self.projection = TreeProjection::default();
        let mut edits = vec![TreeEdit::Reset];
        edits.extend(self.batch(env).await.map_err(Failure::into_error)?);
        self.reseed = false;
        Ok(edits)
    }

    async fn batch<Env: OpenStackEnv>(&mut self, env: &Env) -> Result<Vec<TreeEdit<V>>, Failure> {
        const ROUNDS: usize = 8;
        for _ in 0..ROUNDS {
            let Some((first, _)) = self.feeds.first() else {
                return Ok(Vec::new());
            };
            let stamp = first.stamp();
            for (feed, (subscription, _)) in self.feeds.iter_mut().enumerate() {
                if let Some(delta) = subscription
                    .poll(env)
                    .await
                    .map_err(|error| Failure::Read(error.into()))?
                    && !delta.is_empty()
                {
                    self.pending.push((feed, delta));
                }
            }
            if self
                .feeds
                .first()
                .is_some_and(|(first, _)| first.stamp() == stamp)
            {
                let mut rows = Vec::new();
                let mut changes = Vec::new();
                for (feed, delta) in &self.pending {
                    let Some((_, project)) = self.feeds.get(*feed) else {
                        continue;
                    };
                    for (row, diff) in delta
                        .retracted
                        .iter()
                        .map(|row| (row, -1))
                        .chain(delta.asserted.iter().map(|row| (row, 1)))
                    {
                        project(row, &mut rows).map_err(|error| Failure::Batch(error.into()))?;
                        changes.extend(rows.drain(..).map(|node| (node, diff)));
                    }
                }
                let edits = self
                    .projection
                    .apply_changes(changes)
                    .map_err(|error| Failure::Batch(error.into()))?;
                self.pending.clear();
                return Ok(edits);
            }
        }
        Err(Failure::Read(TreeSubscriptionError::Busy))
    }
}

/// Why a batch was not published: reading it, which a later poll
/// retries, or the batch itself, which a reseed replaces.
enum Failure {
    Read(TreeSubscriptionError),
    Batch(TreeSubscriptionError),
}

impl Failure {
    fn into_error(self) -> TreeSubscriptionError {
        match self {
            Self::Read(error) | Self::Batch(error) => error,
        }
    }
}
