//! Speculative replication for evaluations: the env's ambient
//! [`PreloadQueue`] of ranges worth fetching ahead of demand, driven by
//! whatever evaluation is currently polling.
//!
//! Design: `notes/fetch-scheduler.md` (beads dialog-db-75/82). The
//! load-bearing constraints, restated:
//!
//! - **The env is never owned.** The queue holds descriptions only —
//!   selectors and ranks, no futures, no env. Work materializes into
//!   fetch futures exclusively inside a [`Driven`] stream, borrowing the
//!   same env the wrapped evaluation already borrows, and lives exactly
//!   as long as that stream.
//! - **Demand is never behind speculation.** Demand reads keep their
//!   existing path untouched; when a preload's fetch for the same object
//!   is in flight, the env's `Hydrate` flight joins them. A queued-but-
//!   unstarted item is simply ignored by demand, and hydration makes it a
//!   local no-op when the driver later reaches it.
//! - **The driver is the evaluation.** Progress happens whenever a
//!   consumer polls a driven stream — on any executor, wasm included,
//!   with nothing detached. A queue nobody drives holds no resources.
//!   The queue being ambient (an operator field, reached by the
//!   [`Speculation`](dialog_corpus::Speculation) command) is what
//!   lets one evaluation's polling execute another's hints: queries,
//!   subscriptions, and transaction queries all enqueue and all drive.
//! - **A hint outlives the driver that took it.** A driver that ends
//!   with walks unfinished (its evaluation's stream ended or was dropped)
//!   hands their descriptions back to the queue, so the next driver
//!   resumes them. What moves back is the selector and its rank, never
//!   the walk: the queue still holds only descriptions.

use std::future::poll_fn;
use std::mem;
use std::ops::{Bound, RangeInclusive};
use std::pin::{Pin, pin};
use std::sync::Arc;

use std::task::{Context, Poll};

use dialog_corpus::{Extent, FetchBudget, Likelihood, PreloadQueue, PreloadRequest};
use futures_util::future::{join, join_all};
use futures_util::stream::FuturesUnordered;
use futures_util::{Stream, StreamExt as _};

use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::tree::selector_range;
use dialog_search_tree::{DialogSearchTreeError, NodeBody, Traversable as _, Visit};

use crate::repository::archive::TreeEnv;
use crate::repository::branch::Erased;
use crate::repository::branch::session::Ahead;
use crate::repository::source::Source;
use crate::{Index, Routes};

#[cfg(not(target_arch = "wasm32"))]
type FetchFuture<'a> = Pin<Box<dyn Future<Output = Likelihood> + Send + 'a>>;
#[cfg(target_arch = "wasm32")]
type FetchFuture<'a> = Pin<Box<dyn Future<Output = Likelihood> + 'a>>;

/// What `main` answers, and where it has to wait for a store or a remote,
/// `ahead` run beside it and finished too: reads something after it makes
/// anyway, so that both take the round trips of the longer one. Where
/// `main` waits for nothing, `ahead` is not made.
pub(crate) async fn alongside<T, Ahead: Future<Output = ()>>(
    main: impl Future<Output = T>,
    ahead: impl FnOnce() -> Ahead,
) -> T {
    let mut main = pin!(main);
    match poll_fn(|context| Poll::Ready(main.as_mut().poll(context))).await {
        Poll::Ready(answer) => answer,
        Poll::Pending => join(main, ahead()).await.0,
    }
}

/// One taken hint: the walk, and the description it was started from,
/// kept beside it so a driver that ends before the walk does can hand
/// the description back to the queue.
struct Job<'a> {
    request: Arc<PreloadRequest>,
    walk: FetchFuture<'a>,
}

impl Future for Job<'_> {
    type Output = Likelihood;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Likelihood> {
        self.walk.as_mut().poll(context)
    }
}

/// How many lookups of rows an evaluation holds ([`Likelihood::Needed`])
/// are walked at once.
const NEEDED_LIMIT: usize = 256;

/// A stream that also drives the env's [`PreloadQueue`]: polling it
/// executes queued preload hints, borrowing `env` for exactly the
/// stream's lifetime. Hints it took and did not finish go back to the
/// queue when it drops (see the [`Drop`] impl).
///
/// Each job replicates its selector against every source in `sources`:
/// every block the walk touches lands in the node cache the env holds and,
/// through the env's hydrating load, the local archive — so the later demand
/// read is local. Job errors surface as nothing (a preload that fails
/// must stay invisible; the demand read owns the error).
///
/// A source is warmed only while its misses hydrate from somewhere, as
/// the env's routes say (see [`Routes`]): read once per driver, and asked
/// per job.
pub(crate) struct Driven<'a, S> {
    inner: S,
    queue: Arc<PreloadQueue>,
    sources: Vec<Source>,
    /// The env's routes, read when the first job starts.
    routes: Option<Routes>,
    env: &'a Erased,
    budget: FetchBudget,
    /// The lookups of rows the stream's own evaluation holds. Whatever the
    /// budget, they are made, up to [`NEEDED_LIMIT`] at once: the
    /// evaluation makes each itself once its reader asks for the row.
    /// What is left of them ends with the stream.
    ahead: Arc<Ahead>,
    needed_inflight: usize,
    likely_inflight: usize,
    maybe_inflight: usize,
    inflight: FuturesUnordered<Job<'a>>,
}

impl<'a, S> Driven<'a, S>
where
    S: Stream + Unpin + 'a,
{
    /// Wrap `stream` so that polling it also drives the env's queue.
    /// The budget is read once: a per-driver cap, so concurrent driven
    /// streams each bound their own in-flight work.
    pub(crate) fn new(
        stream: S,
        sources: Vec<Source>,
        env: &'a Erased,
        queue: Arc<PreloadQueue>,
        ahead: Arc<Ahead>,
    ) -> Self {
        ahead.drive(queue.clone());
        Self {
            ahead,
            needed_inflight: 0,
            routes: None,
            inner: stream,
            budget: queue.budget(),
            queue,
            sources,
            env,
            likely_inflight: 0,
            maybe_inflight: 0,
            inflight: FuturesUnordered::new(),
        }
    }

    /// Start pending jobs up to the budget. Returns whether any started.
    ///
    /// The lookups of rows the evaluation holds are started where it is
    /// `parked`, waiting for something: until then it finds what it reads
    /// at hand, and walking a lookup ahead of it is work for nothing.
    fn start_jobs(&mut self, parked: bool) -> bool {
        let mut started = false;
        loop {
            let likely_spare = self.likely_inflight < self.budget.likely;
            let maybe_spare = self.maybe_inflight < self.budget.maybe;
            let needed = parked && self.needed_inflight < NEEDED_LIMIT;
            let needed = needed.then(|| self.ahead.needed()).flatten();
            let next = match needed {
                None if likely_spare || maybe_spare => self.queue.next(likely_spare, maybe_spare),
                needed => needed,
            };
            let Some(request) = next else {
                return started;
            };
            let likelihood = request.likelihood;
            match likelihood {
                Likelihood::Needed => self.needed_inflight += 1,
                Likelihood::Likely => self.likely_inflight += 1,
                Likelihood::Maybe => self.maybe_inflight += 1,
            }
            let sources = self.sources.clone();
            let routes = self
                .routes
                .get_or_insert_with(|| Routes::of(self.env))
                .clone();
            let env = self.env;
            let request = Arc::new(request);
            let walked = request.clone();
            let future = async move {
                // Warming is advisory: an error ends its source's walk
                // silently, and the demand read that actually needs the
                // data owns the failure.
                let walk = |source| warm_source(source, &routes, env, &walked);
                if sources.len() > 1 {
                    // Every line is walked at once: a read needs the first
                    // row of each before it answers any.
                    join_all(sources.into_iter().map(walk)).await;
                } else {
                    // Most reads have one line, and hint often.
                    for only in sources {
                        let _ = walk(only).await;
                    }
                }
                likelihood
            };
            self.inflight.push(Job {
                request,
                walk: Box::pin(future),
            });
            started = true;
        }
    }

    /// Whether nothing is queued for this driver and none of its jobs is
    /// in flight: every hint it took has been walked to the end.
    #[cfg(test)]
    fn is_idle(&self) -> bool {
        self.inflight.is_empty() && self.queue.pending() == 0
    }

    /// Reap completed jobs without blocking, freeing budget capacity.
    fn reap(&mut self, context: &mut Context<'_>) {
        while let Poll::Ready(Some(likelihood)) = self.inflight.poll_next_unpin(context) {
            match likelihood {
                Likelihood::Needed => self.needed_inflight -= 1,
                Likelihood::Likely => self.likely_inflight -= 1,
                Likelihood::Maybe => self.maybe_inflight -= 1,
            }
        }
    }
}

/// A driver that ends with walks unfinished hands their hints back to
/// the queue, so whichever evaluation drives next resumes them:
/// speculation belongs to whoever is running, not to the evaluation that
/// happened to pop it. Each goes through [`PreloadQueue::preload`], the
/// path a [`Preload`](dialog_corpus::Preload) hint takes, so it obeys
/// what that path does: with a zero budget it is refused (speculation was
/// turned off, so it is dropped), a selector already pending in its rank
/// is not enqueued twice, and it queues behind fresher hints, under the
/// same drop-oldest bound. A lookup of a row the evaluation held is
/// refused too: no other evaluation needs it.
///
/// A walk that ended, completed or failed, has left `inflight` and is
/// not handed back: an error ends a walk normally (the `break` in
/// [`warm_source`]), and the demand read that hits it owns the failure.
///
/// Why resuming terminates: a resumed walk restarts from the root, but
/// every block an earlier attempt fetched was hydrated into the local
/// archive inside its fetch, so the next attempt reads it locally and
/// gets further whenever an attempt lasted long enough for one fetch to
/// land. An attempt shorter than that (its reads were still waiting in
/// the site's lane behind demand, or were cancelled with it) makes no
/// progress, but costs no more than the requests the lane had admitted
/// for it (a read still waiting for a slot leaves for free), and leaves
/// one queue entry, not a growing pile: the hint is one pending selector
/// however many drivers hand it back. Its next attempt reaches the same
/// point no later, so the first driver that lasts one round trip moves it.
/// So no resumption cap: a cap would drop exactly the hints of a slow
/// remote, where queries end before walks do.
///
/// Concurrent drivers need nothing more than the queue's own lock: a hint
/// handed back here is popped by another driver's next `start_jobs`.
impl<S> Drop for Driven<'_, S> {
    fn drop(&mut self) {
        for job in mem::take(&mut self.inflight) {
            let Job { request, walk } = job;
            // The walk holds the other reference to the request.
            drop(walk);
            self.queue.preload(Arc::unwrap_or_clone(request));
        }
    }
}

impl<'a, S> Stream for Driven<'a, S>
where
    S: Stream + Unpin + 'a,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.start_jobs(false);
        this.reap(context);
        let polled = this.inner.poll_next_unpin(context);
        // The inner poll may have enqueued new work (an evaluator hook
        // firing mid-evaluation): start it now so it overlaps with the
        // very fetch the inner stream is parked on, instead of waiting
        // for the next wake. A walk that finds its range local ends as it
        // is polled and leaves room for the next.
        while this.start_jobs(polled.is_pending()) {
            this.reap(context);
        }
        polled
    }
}

/// Replicate every block `selector`'s range can touch on `source`, level
/// by level: each depth's whole frontier fetches concurrently, so a cold
/// range costs tree-depth round trips instead of block-count round trips
/// (the level-parallel walk `traverse_available_within` already gives
/// downloads). This is the range-granular job executor of bead
/// dialog-db-76, replacing the select-and-drain executor, which paid row
/// parsing and spilled-value fetches for rows nobody read and fetched
/// leaf by leaf.
///
/// Reads load through the env, which keeps what they read in the node
/// cache it holds (so a later demand read is free) and hydrates the local
/// archive with every fetched block; in-flight hydrations are shared by the env's own
/// [`Hydrate`] scheduler with every concurrent reader anywhere in the
/// process, and ranked at the hint's likelihood there, so warming never
/// takes a site's slot from a demand read. The scope is the selector's exact key range; a subtree the
/// range cannot touch is never fetched, and warming a conservative
/// superset at the edges is harmless.
async fn warm_source(
    source: Source,
    routes: &Routes,
    env: &Erased,
    request: &PreloadRequest,
) -> Result<(), DialogSearchTreeError> {
    let view = source.as_view();
    let Some(root) = view.root() else {
        return Ok(());
    };
    // Warming exists to fetch ahead of demand. With nowhere to fetch
    // from, every block is local already and a demand read finds it; a
    // walk here would only re-read, and re-hash, what is already there.
    if !routes.fetches(view.subject().did()) {
        return Ok(());
    }
    // Counted by whoever subscribes (the perf harness counts spans by
    // name): a walk started, and below, each node it visited.
    drop(tracing::trace_span!("warm_walk"));
    let storage: &dyn TreeEnv = env;
    // Every load the walk performs is ranked at the hint's likelihood.
    let tree = Index::at(view.subject(), NodeHash::from(root)).ranked(request.likelihood.into());

    let manifest = tree.manifest(&storage).await?;
    let range = selector_range(&request.selector, &manifest);
    let (first, last) = (
        range.start().as_ref().to_vec(),
        range.end().as_ref().to_vec(),
    );
    let (whole, edges);
    let scope: &[RangeInclusive<Vec<u8>>] = match request.extent {
        Extent::Whole | Extent::Together => {
            whole = [first..=last];
            &whole
        }
        Extent::Edges => {
            edges = [first.clone()..=first, last.clone()..=last];
            &edges
        }
    };

    let visits = tree.traverse_available_within(&storage, scope);
    futures_util::pin_mut!(visits);
    if request.extent == Extent::Together {
        // The walk hands out a node before it asks for anything beneath it,
        // and then for all of that at once. The root is what every read
        // starts from, so it is not counted.
        let (mut asked, mut left) = (1, Extent::TOGETHER);
        while asked > 0 {
            let Some(Ok(Visit::Present(node))) = visits.next().await else {
                return Ok(());
            };
            asked -= 1;
            if let NodeBody::Index(index) = node.body() {
                let within = index.children_within(Bound::Included(scope[0].end().as_slice()))?;
                let beneath = within.saturating_sub(index.route(scope[0].start())?);
                // Of several nodes that have more beneath them nothing more
                // is asked for: the range is no short one.
                if asked > 0 || beneath > left {
                    return Ok(());
                }
                (asked, left) = (beneath, left - beneath);
            }
        }
        return Ok(());
    }
    while let Some(visit) = visits.next().await {
        // A present node has landed in the caches, which is the whole
        // point; an absent block is a partial region (nothing to warm);
        // an error ends the walk, owned by whichever demand read hits it.
        if visit.is_err() {
            break;
        }
        drop(tracing::trace_span!("warm_node"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use anyhow::Result;
    use dialog_effects::archive::ArchiveError;
    use dialog_effects::archive::Load as ArchiveLoad;
    use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
    use dialog_peer::{Peer, Session};
    use dialog_query::rule::DeduceDescriptor;
    use dialog_query::{AttributeQuery, DeductiveRule, Term, the};
    use dialog_search_tree::nodes;
    use dialog_storage::provider::storage::VolatileSpace;

    use super::*;
    use crate::Download;
    use crate::RepositoryExt as _;
    use crate::helpers::{Counting, connect};
    use dialog_capability::Provider;
    use dialog_capability::{Capability, Subject};
    use dialog_common::{Held, Holdings, Holds};
    use dialog_corpus::Selector;
    use dialog_corpus::selector::Constrained;
    use dialog_corpus::tree::CorpusCache;
    use dialog_corpus::tree::CorpusExt as _;
    use dialog_corpus::{
        ArchiveDelta, Datum, Entity, Fact, Instruction, Key, Preload, PreloadRequest, Speculation,
        State, Value,
    };
    use dialog_effects::archive::Get;
    use dialog_effects::archive::prelude::ArchiveScope;
    use dialog_query::query::Output as _;
    use dialog_search_tree::helpers::{Blocks, buffer_decodes};
    use dialog_storage::DialogStorageError;
    use dialog_varsig::did;
    use futures_util::future::poll_fn;
    use futures_util::{TryStreamExt as _, stream};
    use std::pin::pin;
    use std::task::Poll;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// An archive that answers every read with the same block, whatever
    /// was asked for, and holds nothing to hydrate; it holds the line's
    /// node cache.
    struct Impostor(Vec<u8>, Holdings);

    impl Holds for Impostor {
        fn held(&self, key: &str) -> Option<Held> {
            self.1.held(key)
        }

        fn hold(&self, key: String, handle: Held) {
            self.1.hold(key, handle)
        }

        fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
            self.1.held_or(key, make)
        }
    }

    #[dialog_capability::provider]
    impl Provider<Get> for Impostor {
        async fn execute(&self, _: Capability<Get>) -> Result<Option<Vec<u8>>, ArchiveError> {
            Ok(Some(self.0.clone()))
        }
    }

    #[dialog_capability::provider]
    impl Provider<ArchiveLoad> for Impostor {
        async fn execute(
            &self,
            _: ArchiveLoad,
        ) -> Result<Option<dialog_common::Buffer>, ArchiveError> {
            Ok(Some(dialog_common::Buffer::from(self.0.clone())))
        }
    }

    dialog_search_tree::reads_nodes_through_blocks!(Impostor);

    /// Persists a one-fact tree into `blocks` and returns its root.
    async fn persist(blocks: &Blocks, name: &str) -> Result<NodeHash> {
        let mut tree = Index::empty_in(blocks.subject());
        let mut delta = ArchiveDelta::zero();
        tree.apply(
            blocks,
            &mut delta,
            stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "profile/name".parse()?,
                    of: Entity::new()?,
                    is: Value::String(name.into()),
                },
                dialog_corpus::Cardinality::Many,
            )]),
        )
        .await?;
        delta.flush_into(blocks);
        Ok(tree.root().clone())
    }

    /// A well-formed node the archive returns for some other hash is
    /// refused and never enters the line's node cache, so a later read of
    /// that hash cannot be served the wrong node from memory.
    #[dialog_common::test]
    async fn it_keeps_a_node_that_is_not_the_one_asked_for_out_of_the_cache() -> Result<()> {
        let catalog =
            ArchiveScope::new(Subject::from(did!("key:zImpostorArchiveTest"))).catalog("index");
        let blocks = Blocks::in_catalog(catalog.clone());
        let asked = persist(&blocks, "Alice").await?;
        let other = persist(&blocks, "Bob").await?;
        let archive = Impostor(
            blocks
                .get(&other)
                .expect("the other tree's root is stored")
                .into_vec(),
            Holdings::default(),
        );
        let cache = CorpusCache::new();
        cache.hold(&archive);

        let loaded: Result<Option<dialog_search_tree::PersistentNode<Key, State<Datum>>>, _> =
            nodes::Read::new(blocks.subject(), asked.clone())
                .perform(&archive)
                .await;

        assert!(
            matches!(
                loaded,
                Err(DialogSearchTreeError::Storage(
                    DialogStorageError::Verification(_)
                ))
            ),
            "a node that does not hash to the one asked for must be refused, got {loaded:?}"
        );
        let held = CorpusCache::of(&archive, catalog.subject())
            .expect("the archive holds the line's node cache");
        assert!(
            held.get_cached(&asked).is_none(),
            "the impostor must not be cached under the hash asked for"
        );
        Ok(())
    }

    fn selector(attribute: &str) -> Selector<Constrained> {
        Selector::new().the(attribute.parse().expect("a valid attribute"))
    }

    /// A zero budget turns speculation off without touching demand:
    /// hints are refused (so evaluators stop composing them, keeping
    /// the deterministic soak profile's demand shape exact) and the
    /// query's rows flow as if the machinery did not exist.
    #[dialog_common::test]
    async fn it_refuses_hints_and_flows_demand_with_a_zero_budget() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("preload-off"))
            .create()
            .perform(&env)
            .await?;
        let branch = repo.branch("main").open().perform(&env).await?;
        branch
            .transaction()
            .assert(
                the!("left/name")
                    .of("id:only".parse()?)
                    .is("left".to_string()),
            )
            .commit()
            .publish()
            .perform(&env)
            .await?;
        let branch = repo.branch("main").open().perform(&env).await?;

        let queue = Provider::<Speculation>::execute(&env, ()).await;
        queue.set_budget(dialog_corpus::FetchBudget::ZERO);

        let listening = Provider::<Preload>::execute(
            &env,
            PreloadRequest {
                extent: Extent::Whole,
                selector: selector("right/name"),
                likelihood: Likelihood::Likely,
            },
        )
        .await;
        assert!(!listening, "a zero budget refuses hints");
        assert_eq!(queue.pending(), 0, "a refused hint enqueues nothing");

        let rows = branch
            .query()
            .select(AttributeQuery::new(
                Term::from(the!("left/name")),
                Term::blank(),
                Term::blank(),
                Term::blank(),
                None,
            ))
            .perform(&env)
            .try_vec()
            .await?;
        assert_eq!(rows.len(), 1, "demand rows flow with speculation off");
        Ok(())
    }

    /// A hint enqueued through the env's ambient queue is executed by
    /// whatever evaluation polls next — here a query that never asked
    /// for it — and the hinted range is local afterwards: its own
    /// select then reads nothing from the backend. This is the
    /// cross-evaluation sharing the ambient design exists for.
    #[dialog_common::test]
    async fn it_replicates_hinted_ranges_while_any_query_runs() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("preload"))
            .create()
            .perform(&env)
            .await?;
        let branch = repo.branch("main").open().perform(&env).await?;

        let mut transaction = branch.transaction();
        for index in 0..40 {
            let entity: dialog_corpus::Entity = format!("id:{index}").parse()?;
            transaction = transaction
                .assert(
                    the!("left/name")
                        .of(entity.clone())
                        .is(format!("left {index}")),
                )
                .assert(the!("right/name").of(entity).is(format!("right {index}")));
        }
        transaction.commit().publish().perform(&env).await?;
        // Reopen so the durable layer reads the published head.
        let branch = repo.branch("main").open().perform(&env).await?;

        let listening = Provider::<Preload>::execute(
            &env,
            PreloadRequest {
                extent: Extent::Whole,
                selector: selector("right/name"),
                likelihood: Likelihood::Likely,
            },
        )
        .await;
        assert!(listening, "the default budget accepts hints");

        let left = AttributeQuery::new(
            Term::from(the!("left/name")),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        );
        let rows = branch.query().select(left).perform(&env).try_vec().await?;
        assert_eq!(rows.len(), 40, "the demand query yields its rows");

        let queue = Provider::<Speculation>::execute(&env, ()).await;
        assert_eq!(queue.pending(), 0, "the driven stream executed the hint");

        // The hinted range is now local: reading it touches the
        // backend not at all (every node is in the line's shared cache).
        let before = env.count("archive::Get");
        let right = AttributeQuery::new(
            Term::from(the!("right/name")),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        );
        let rows = branch.query().select(right).perform(&env).try_vec().await?;
        assert_eq!(rows.len(), 40);
        assert_eq!(
            env.count("archive::Get") - before,
            0,
            "a hinted range reads nothing from the backend"
        );
        Ok(())
    }

    /// Every warm-up job asks whether the source's misses hydrate from
    /// somewhere. It is answered from the routes the branch registered on
    /// the env, with no store read, and a driver reads them once for
    /// every job: four hints in flight add no memory reads to the query.
    #[dialog_common::test]
    async fn it_loads_a_sources_remote_fallback_once_per_driver() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("fallback-once"))
            .create()
            .perform(&env)
            .await?;
        let branch = repo.branch("main").open().perform(&env).await?;

        let mut transaction = branch.transaction();
        for index in 0..10 {
            let entity: dialog_corpus::Entity = format!("id:{index}").parse()?;
            transaction = transaction
                .assert(the!("a/name").of(entity.clone()).is(format!("a {index}")))
                .assert(the!("b/name").of(entity.clone()).is(format!("b {index}")))
                .assert(the!("c/name").of(entity.clone()).is(format!("c {index}")))
                .assert(the!("d/name").of(entity.clone()).is(format!("d {index}")))
                .assert(the!("e/name").of(entity).is(format!("e {index}")));
        }
        transaction.commit().publish().perform(&env).await?;

        // Track a remote, so a warm-up has a fallback to load. Nothing
        // here reaches the network: every block the query and the
        // warm-ups read is local.
        let site = dialog_remote_s3::Address::builder("https://s3.us-east-1.amazonaws.com")
            .region("us-east-1")
            .bucket("bucket")
            .build()?;
        let origin = connect("origin", site, repo.did(), &env).await?;
        let remote_branch = origin.branch("main").open().perform(&env).await?;
        branch.set_upstream(remote_branch).perform(&env).await?;
        let branch = repo.branch("main").open().perform(&env).await?;

        let query = || {
            AttributeQuery::new(
                Term::from(the!("a/name")),
                Term::blank(),
                Term::blank(),
                Term::blank(),
                None,
            )
        };

        // The routes are the branch's own tracking: asking them reads no
        // memory. What the query costs with nothing to warm:
        let before = env.count("memory::Resolve");
        assert!(
            branch.routes().fetches(branch.of()),
            "a branch tracking a remote hydrates from it"
        );
        assert_eq!(env.count("memory::Resolve"), before);
        let before = env.count("memory::Resolve");
        branch
            .query()
            .select(query())
            .perform(&env)
            .try_vec()
            .await?;
        let bare = env.count("memory::Resolve") - before;

        for attribute in ["b/name", "c/name", "d/name", "e/name"] {
            let listening = Provider::<Preload>::execute(
                &env,
                PreloadRequest {
                    extent: Extent::Whole,
                    selector: selector(attribute),
                    likelihood: Likelihood::Likely,
                },
            )
            .await;
            assert!(listening, "the default budget accepts hints");
        }
        let before = env.count("memory::Resolve");
        branch
            .query()
            .select(query())
            .perform(&env)
            .try_vec()
            .await?;
        let warmed = env.count("memory::Resolve") - before;
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        assert_eq!(queue.pending(), 0, "the driven query executed every hint");

        assert_eq!(
            warmed,
            bare,
            "four warm-ups add no fallback loads: {:?}",
            env.snapshot()
        );
        Ok(())
    }

    /// `rounds` batches of `per` entities' `a/name` and `b/name`. Each
    /// committed on its own leaves the index nodes above the leaves
    /// holding ops in their links' buffers.
    fn rounds(rounds: usize, per: usize) -> Result<Vec<dialog_corpus::Changes>> {
        use dialog_corpus::Statement as _;
        let mut batches = Vec::with_capacity(rounds);
        for round in 0..rounds {
            let mut changes = dialog_corpus::Changes::new();
            for index in 0..per {
                let entity: dialog_corpus::Entity = format!("id:{round}-{index}").parse()?;
                the!("a/name")
                    .of(entity.clone())
                    .is(format!("a {round} {index}"))
                    .assert(&mut changes);
                the!("b/name")
                    .of(entity)
                    .is(format!("b {round} {index}"))
                    .assert(&mut changes);
            }
            batches.push(changes);
        }
        Ok(batches)
    }

    fn attribute_query(attribute: &str) -> AttributeQuery {
        AttributeQuery::new(
            Term::from(
                attribute
                    .parse::<dialog_query::Relation>()
                    .expect("an attribute"),
            ),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        )
    }

    /// A member that tracks a remote and holds every block warms a hinted
    /// range without reading a block, fetching one, or decoding a buffer:
    /// the walk picks the children a read of the range descends into from
    /// the separators alone, and finds each of them in the line's cache.
    ///
    /// "Reads no block" holds because the read before it left every node
    /// of both ranges in the node cache, and the cache keeps them: its
    /// budget is `NODE_CACHE_BUDGET` (128 MiB) on every target and profile,
    /// against a tree of a few hundred kilobytes here. A cache small enough
    /// to evict them would make the walk read them back from the local
    /// archive, which is still no fetch and no decode.
    #[dialog_common::test]
    async fn it_warms_a_local_member_without_reading_fetching_or_decoding() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("local-member"))
            .create()
            .perform(&env)
            .await?;
        let branch = repo.branch("main").open().perform(&env).await?;
        for batch in rounds(24, 12)? {
            branch
                .transaction()
                .integrate(batch)
                .commit()
                .publish()
                .perform(&env)
                .await?;
        }

        // Track a remote nothing here reaches: every block is local.
        let site = dialog_remote_s3::Address::builder("https://s3.us-east-1.amazonaws.com")
            .region("us-east-1")
            .bucket("bucket")
            .build()?;
        let origin = connect("origin", site, repo.did(), &env).await?;
        let remote_branch = origin.branch("main").open().perform(&env).await?;
        branch.set_upstream(remote_branch).perform(&env).await?;
        let branch = repo.branch("main").open().perform(&env).await?;
        assert!(
            branch.routes().fetches(branch.of()),
            "a member tracking a remote has reads warm ahead"
        );

        // Both ranges read once: what a view's reads touch is cached.
        for attribute in ["a/name", "b/name"] {
            branch
                .query()
                .select(attribute_query(attribute))
                .perform(&env)
                .try_vec()
                .await?;
        }

        // The nodes a walk of `b/name` passes hold buffered links it could
        // decode: without them this pins nothing.
        let source = Source::from(branch.clone());
        let view = source.as_view();
        let root = view.root().expect("the branch has a head");
        let tree = Index::at(view.subject(), NodeHash::from(root));
        let manifest = tree.manifest(&env).await?;
        let range = selector_range(&selector("b/name"), &manifest);
        let scope = [range.start().as_ref().to_vec()..=range.end().as_ref().to_vec()];
        let mut buffered = 0usize;
        {
            let visits = tree.traverse_available_within(&env, &scope);
            futures_util::pin_mut!(visits);
            while let Some(visit) = visits.next().await {
                if let Some(node) = visit?.node()
                    && let dialog_search_tree::NodeBody::Index(index) = node.body()
                {
                    buffered += index.novelty_len();
                }
            }
        }
        assert!(
            buffered > 0,
            "fixture: the walk's nodes must hold buffered ops it could decode"
        );

        // What the read of `a/name` costs with nothing to warm.
        let decodes = buffer_decodes();
        let rows = branch
            .query()
            .select(attribute_query("a/name"))
            .perform(&env)
            .try_vec()
            .await?;
        let bare = buffer_decodes() - decodes;
        assert_eq!(rows.len(), 24 * 12);

        let listening = Provider::<Preload>::execute(
            &env,
            PreloadRequest {
                extent: Extent::Whole,
                selector: selector("b/name"),
                likelihood: Likelihood::Likely,
            },
        )
        .await;
        assert!(listening, "the default budget accepts hints");

        let gets = env.count("archive::Get");
        let hydrations = env.count("hydrate::Hydrate");
        let decodes = buffer_decodes();
        let rows = branch
            .query()
            .select(attribute_query("a/name"))
            .perform(&env)
            .try_vec()
            .await?;
        let warmed = buffer_decodes() - decodes;
        assert_eq!(rows.len(), 24 * 12);
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        assert_eq!(queue.pending(), 0, "the driven query executed the hint");

        assert_eq!(
            env.count("archive::Get") - gets,
            0,
            "the walk reads no block"
        );
        assert_eq!(
            env.count("hydrate::Hydrate") - hydrations,
            0,
            "the walk fetches nothing"
        );
        assert_eq!(
            warmed, bare,
            "the walk decodes no buffer: the query decoded what it decodes alone"
        );
        Ok(())
    }

    type Replica = Counting<Peer<VolatileSpace, Session>>;

    /// A replica that adopted, by reference, the head an origin pushed to
    /// a filesystem remote, so it holds none of the tree: 4 rounds of 40
    /// entities' `a/name` and `b/name`. Returns the replica's counting env
    /// and its branch, which holds what the `derives` index says of the
    /// relations the tests here read (that no rule derives them).
    ///
    /// A replica's first read of a relation looks up the relation's key
    /// and its collection's in the `derives` index, and on a partial
    /// replica their leaf may lie outside every range the tests here
    /// walk, wherever the tree's leaf boundaries fall. The walks and
    /// reads these tests pin are theirs alone, so the fixture reads the
    /// keys first; what they cost a cold replica is pinned by
    /// `it_pays_the_lookups_of_its_own_keys_on_a_cold_replica`.
    async fn partial_replica() -> Result<(Replica, crate::Branch)> {
        let origin = Origin::publish(None, &[]).await?;
        let (env, replica) = origin.replica().await?;
        learn_rules(&env, &replica).await?;
        Ok((env, replica))
    }

    /// Have `replica` hold what the `derives` index says of `a/name` and
    /// `b/name`: the keys a read of either looks up.
    async fn learn_rules(env: &Replica, replica: &crate::Branch) -> Result<()> {
        for relation in ["a/name", "b/name"] {
            look_up(env, replica, relation).await?;
        }
        Ok(())
    }

    /// Read the two keys of the `derives` index a read of `relation`
    /// looks up, its own and its collection's, and nothing else; the
    /// facts found there.
    async fn look_up(env: &Replica, replica: &crate::Branch, relation: &str) -> Result<Vec<Fact>> {
        let (domain, _) = relation.split_once('/').expect("a domain and a name");
        let mut found = Vec::new();
        for on in [format!("on:{relation}"), format!("on:{domain}/_symbol")] {
            let facts: Vec<Fact> = replica
                .claims()
                .select(selector("dialog.rule/derives").is(Value::Entity(on.parse()?)))
                .to_owned()
                .perform(env)
                .await?
                .try_collect()
                .await?;
            found.extend(facts);
        }
        Ok(found)
    }

    /// An origin that pushed 4 rounds of 40 entities' `a/name` and
    /// `b/name`, after `rule` when one is given, to a filesystem remote.
    struct Origin {
        operator: Peer<VolatileSpace, Session>,
        repository: crate::Repository<dialog_credentials::SignerCredential>,
        address: crate::SiteAddress,
    }

    impl Origin {
        /// Under `seed`, when one is given, every identity the origin
        /// mints is the seed's, so its tree is the same in every run.
        async fn publish(seed: Option<&Seed>, rules: &[DeductiveRule]) -> Result<Self> {
            Self::holding(seed, rules, 40).await
        }

        /// The same, with `per` entities a round.
        async fn holding(seed: Option<&Seed>, rules: &[DeductiveRule], per: usize) -> Result<Self> {
            use crate::SiteAddress;
            use dialog_effects::credential::prelude::*;
            use dialog_effects::storage::{Directory, Location};
            use dialog_remote_fs::FsAddress;
            use dialog_storage::provider::FileSystem;
            use dialog_storage::resource::Resource as _;

            // The origin: a repository that commits and pushes to a
            // directory a remote serves.
            let (operator, repository) = match seed {
                Some(seed) => {
                    let (operator, profile) = seed.session_with_peer().await;
                    let repository = profile
                        .space(seed.name("partial-source"))
                        .create()
                        .with_credential(seed.signer("space").await?)
                        .perform(&operator)
                        .await?;
                    (operator, repository)
                }
                None => {
                    let (operator, profile) = test_session_with_peer().await;
                    let repository = profile
                        .space(unique_name("partial-source"))
                        .create()
                        .perform(&operator)
                        .await?;
                    (operator, repository)
                }
            };
            let location = Location::new(Directory::Temp, unique_name("partial-remote"));
            let site = FileSystem::open(&location).await?;
            repository
                .did()
                .credential()
                .key("self")
                .save(dialog_credentials::Credential::Signer(
                    repository.credential().clone(),
                ))
                .perform(&site)
                .await?;
            let address = SiteAddress::Fs(FsAddress::new(location));
            let origin = connect("origin", address.clone(), repository.did(), &operator).await?;
            let source = repository.branch("main").open().perform(&operator).await?;
            let remote = origin.branch("main").open().perform(&operator).await?;
            source.set_upstream(remote).perform(&operator).await?;
            if !rules.is_empty() {
                let mut transaction = source.transaction();
                for rule in rules {
                    transaction = transaction.assert(rule);
                }
                transaction.commit().publish().perform(&operator).await?;
            }
            for batch in rounds(4, per)? {
                source
                    .transaction()
                    .integrate(batch)
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
            }
            assert!(source.push().perform(&operator).await?.is_some());
            Ok(Self {
                operator,
                repository,
                address,
            })
        }

        /// A replica on its own profile and storage, adopting the head by
        /// reference: it holds none of the tree.
        async fn replica(&self) -> Result<(Replica, crate::Branch)> {
            let (replica_operator, replica_profile) = test_session_with_peer().await;
            replica_profile
                .access()
                .save(
                    self.repository
                        .access()
                        .claim(&self.repository)
                        .delegate(replica_profile.did())
                        .perform(&self.operator)
                        .await?,
                )
                .perform(&replica_operator)
                .await?;
            let replica_repo = replica_profile
                .space(unique_name("partial-replica"))
                .open()
                .perform(&replica_operator)
                .await?;
            let origin = connect(
                "origin",
                self.address.clone(),
                self.repository.did(),
                &replica_operator,
            )
            .await?;
            let replica = replica_repo
                .branch("main")
                .open()
                .perform(&replica_operator)
                .await?;
            let remote = origin
                .branch("main")
                .open()
                .perform(&replica_operator)
                .await?;
            replica
                .set_upstream(remote)
                .perform(&replica_operator)
                .await?;
            replica
                .pull(Download::MinimalRanges)
                .perform(&replica_operator)
                .await?
                .expect("the replica adopts the upstream head");
            let replica = replica_repo
                .branch("main")
                .open()
                .perform(&replica_operator)
                .await?;

            Ok((Counting::new(replica_operator), replica))
        }
    }

    /// `c/name` for each `a/name`: a rule deriving a relation other than
    /// `b/name`.
    fn naming_rule() -> Result<DeductiveRule> {
        let descriptor: DeduceDescriptor = serde_json::from_value(serde_json::json!({
            "when": [{
                "assert": { "with": { "name": { "the": "a/name", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "name": { "?": { "name": "name" } }
                }
            }],
            "deduce": [{
                "attribute": { "the": "c/name", "as": "text:", "cardinality": "many" },
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "name" } }
            }]
        }))?;
        Ok(descriptor.compile()?)
    }

    /// What `read` costs on `replica`: its rows, the block reads (local
    /// and remote) and the fetches it makes, and the rule sets the
    /// branch's rule cache assembled and served while it ran.
    struct Cost {
        rows: usize,
        /// The looks for a block in the local archive. A block that two of a
        /// read's lookups want at once is looked for by each.
        gets: u64,
        /// The blocks fetched from the remote. A block asked for while a
        /// fetch of it is out is answered by that fetch.
        hydrations: u64,
        assembled: usize,
        reused: usize,
        looked_up: usize,
    }

    async fn cost_of(env: &Replica, replica: &crate::Branch, read: AttributeQuery) -> Result<Cost> {
        let cache = replica.rule_cache();
        let gets = env.count("archive::Get");
        let (hydrations, _) = env.fetched_blocks();
        let assembled = cache.assembled();
        let reused = cache.reused();
        let looked_up = cache.looked_up();
        let rows = replica.query().select(read).perform(env).try_vec().await?;
        Ok(Cost {
            rows: rows.len(),
            gets: env.count("archive::Get") - gets,
            hydrations: env.fetched_blocks().0 - hydrations,
            assembled: cache.assembled() - assembled,
            reused: cache.reused() - reused,
            looked_up: cache.looked_up() - looked_up,
        })
    }

    /// A read of a relation no rule derives costs what the read of its
    /// written facts alone costs, which is what it cost before a read saw
    /// deduced facts, while the head's rules derive another relation:
    /// once a replica holds what the `derives` index says of the
    /// relation, the read asks for no rules and reads nothing beyond its
    /// range.
    ///
    /// Two partial replicas of one origin hold the same tree and read
    /// alike, the first plainly and the second written facts alone, and
    /// both look the relation's keys up first, so each holds the blocks
    /// the other does. Then the first
    /// reads `b/name` plainly and the second reads its written facts
    /// alone: the block reads and the fetches are equal, and the plain
    /// read neither assembles nor is served a rule set.
    #[dialog_common::test]
    async fn it_reads_a_relation_no_rule_derives_at_the_cost_of_its_written_facts() -> Result<()> {
        let rule = naming_rule()?;
        let origin = Origin::publish(None, &[rule]).await?;
        let (plain_env, plain) = origin.replica().await?;
        let (written_env, written) = origin.replica().await?;

        look_up(&plain_env, &plain, "b/name").await?;
        look_up(&written_env, &written, "b/name").await?;

        let read = cost_of(&plain_env, &plain, attribute_query("b/name")).await?;
        let written_read = cost_of(
            &written_env,
            &written,
            attribute_query("b/name").with_deduced(Term::from(false)),
        )
        .await?;
        assert_eq!(read.rows, 4 * 40);
        assert_eq!(written_read.rows, 4 * 40);
        assert!(
            written_read.hydrations > 0,
            "fixture: `b/name` is not held before it is read"
        );
        assert_eq!(
            (read.gets, read.hydrations),
            (written_read.gets, written_read.hydrations),
            "the plain read reads and fetches what the read of written facts does"
        );
        assert_eq!(
            (read.assembled, read.reused),
            (0, 0),
            "the plain read asks for no rules"
        );
        let derived = cost_of(
            &plain_env,
            &plain,
            AttributeQuery::new(
                Term::from(
                    "c/name"
                        .parse::<dialog_query::Relation>()
                        .expect("an attribute"),
                ),
                Term::var("this"),
                Term::var("name"),
                Term::blank(),
                None,
            ),
        )
        .await?;
        assert_eq!(
            derived.rows,
            4 * 40,
            "the rule derives `c/name` on the replica"
        );
        Ok(())
    }

    /// The seed the cold-replica test's origin derives its identities
    /// from: one under which the `derives` index's leaf lies outside the
    /// path to `b/name`, so learning the rules costs a fetch to see. (Under
    /// most seeds the index shares the last leaf of `b/name`, and learning
    /// the rules costs no block the read does not already fetch.)
    const COLD_SEED: u64 = 17;

    /// What a cold partial replica's reads of `b/name` cost, while the
    /// head's rules derive `c/name`.
    ///
    /// - A read of written facts alone (`deduced: false`) is the base: it
    ///   asks nothing about rules, looks no key of theirs up and
    ///   assembles no rule set, cold or warm.
    /// - The first plain read costs the base and the lookups of two keys
    ///   of the `derives` index: it fetches exactly the blocks that a
    ///   replica that reads those two keys and then the base does. The base
    ///   is read beside the lookups, so one block both want is looked for in
    ///   the archive twice.
    /// - The second plain read costs nothing: that no rule is filed under
    ///   either key is kept for the head, and the range is held.
    ///
    /// The origin's identities are a fixed seed's, so its tree, and where
    /// its leaf boundaries fall, is the same in every run, and the counts
    /// are pinned.
    #[dialog_common::test]
    async fn it_pays_the_lookups_of_its_own_keys_on_a_cold_replica() -> Result<()> {
        let seed = Seed::new(COLD_SEED);
        let _entropy = seed.entropy();
        let rule = naming_rule()?;
        let origin = Origin::publish(Some(&seed), &[rule]).await?;
        let written_only = || attribute_query("b/name").with_deduced(Term::from(false));

        // The base, cold and then warm: no question about rules.
        let (base_env, base_replica) = origin.replica().await?;
        let base = cost_of(&base_env, &base_replica, written_only()).await?;
        let warm = cost_of(&base_env, &base_replica, written_only()).await?;
        assert_eq!(base.rows, 4 * 40);
        for (read, cost) in [("cold", &base), ("warm", &warm)] {
            assert_eq!(
                (cost.looked_up, cost.assembled, cost.reused),
                (0, 0, 0),
                "a {read} read of written facts asks nothing about rules"
            );
        }
        assert_eq!((warm.gets, warm.hydrations), (0, 0));

        // The two keys, then the base, on a replica of its own: what the
        // first plain read should cost.
        let (index_env, index_replica) = origin.replica().await?;
        let index = cost_of_lookup(&index_env, &index_replica, "b/name").await?;
        let after_index = cost_of(&index_env, &index_replica, written_only()).await?;

        let (plain_env, plain) = origin.replica().await?;
        let first = cost_of(&plain_env, &plain, attribute_query("b/name")).await?;
        let second = cost_of(&plain_env, &plain, attribute_query("b/name")).await?;
        assert_eq!(first.rows, 4 * 40);
        assert_eq!(second.rows, 4 * 40);
        assert_eq!(
            (first.looked_up, first.assembled),
            (2, 0),
            "the first read looks its two keys up and asks for no rules"
        );
        assert_eq!(
            first.hydrations,
            index.1 + after_index.hydrations,
            "the first read fetches the base and the lookups of its two keys"
        );
        assert_eq!(
            first.gets,
            index.0 + after_index.gets + 1,
            "and looks once more for the block its lookups and its scan, \
             which sets out beside them, both want"
        );
        assert_eq!(
            (base.gets, base.hydrations, first.gets, first.hydrations),
            COLD_COSTS,
            "the seed's tree moved: the base's and the first read's block reads and fetches"
        );
        assert!(
            first.hydrations > base.hydrations,
            "under this seed the index's leaf is a fetch of its own"
        );
        assert_eq!(
            (
                second.gets,
                second.hydrations,
                second.looked_up,
                second.assembled
            ),
            (0, 0, 0, 0),
            "the second read costs nothing"
        );
        Ok(())
    }

    /// A read dropped while it looks up a relation's rules leaves nothing
    /// kept that is not so: however far it got, the next read answers in
    /// full. Both keys are looked up at once and the first yes answers, so
    /// a lookup is dropped underway in the ordinary course too.
    #[dialog_common::test]
    async fn it_answers_after_a_read_dropped_at_any_point_of_its_lookups() -> Result<()> {
        let origin = Origin::publish(None, &[naming_rule()?]).await?;
        let (env, replica) = origin.replica().await?;
        let whole = cost_of(&env, &replica, attribute_query("c/name")).await?;
        assert_eq!(whole.rows, 4 * 40, "every row is a rule's");

        let mut dropped = 0;
        loop {
            let (env, replica) = origin.replica().await?;
            let mut left = dropped + 1;
            let finished = {
                let mut read = pin!(cost_of(&env, &replica, attribute_query("c/name")));
                poll_fn(|context| match read.as_mut().poll(context) {
                    Poll::Ready(read) => Poll::Ready(Some(read)),
                    Poll::Pending => {
                        left -= 1;
                        if left == 0 {
                            Poll::Ready(None)
                        } else {
                            Poll::Pending
                        }
                    }
                })
                .await
            };
            if let Some(read) = finished {
                assert_eq!(read?.rows, whole.rows);
                break;
            }
            dropped += 1;
            let after = cost_of(&env, &replica, attribute_query("c/name")).await?;
            assert_eq!(
                after.rows, whole.rows,
                "after a read dropped at poll {dropped}"
            );
        }
        assert!(
            dropped > 1,
            "a cold read waits, so there is a point to drop it at"
        );
        Ok(())
    }

    /// The base's block reads and fetches and the first plain read's, on
    /// the tree [`COLD_SEED`] writes.
    const COLD_COSTS: (u64, u64, u64, u64) = (3, 3, 5, 4);

    /// The block reads and fetches of [`look_up`].
    async fn cost_of_lookup(
        env: &Replica,
        replica: &crate::Branch,
        relation: &str,
    ) -> Result<(u64, u64)> {
        let gets = env.count("archive::Get");
        let (hydrations, _) = env.fetched_blocks();
        look_up(env, replica, relation).await?;
        Ok((
            env.count("archive::Get") - gets,
            env.fetched_blocks().0 - hydrations,
        ))
    }

    /// Have `env` take no hints, so what it fetches is what a read asks
    /// for itself.
    async fn fetch_nothing_ahead(env: &Replica) {
        Provider::<Speculation>::execute(env, ())
            .await
            .set_budget(FetchBudget::ZERO);
    }

    /// Rules having nothing to do with `a`, `b` or `c`: `u<n>/name` from
    /// `v<n>/name`.
    fn unrelated_rules(count: usize) -> Result<Vec<DeductiveRule>> {
        (0..count)
            .map(|n| {
                let descriptor: DeduceDescriptor = serde_json::from_value(serde_json::json!({
                    "when": [{
                        "assert": { "with": { "name": { "the": format!("v{n}/name"), "as": "text:" } } },
                        "where": {
                            "this": { "?": { "name": "this" } },
                            "name": { "?": { "name": "name" } }
                        }
                    }],
                    "deduce": [{
                        "attribute": { "the": format!("u{n}/name"), "as": "text:", "cardinality": "many" },
                        "of": { "?": { "name": "this" } },
                        "is": { "?": { "name": "name" } }
                    }]
                }))?;
                Ok(descriptor.compile()?)
            })
            .collect()
    }

    /// The blocks a read of `c/name` that fetches ahead may fetch and not
    /// use, however many rules there are: the first and the last of each of
    /// the two relations it reaches.
    const ASIDE: u64 = 4;

    /// The rules a read has nothing to do with cost it nothing, however
    /// many the head holds: on a replica holding none of the tree, with
    /// 1,000 of them, a read of a relation no rule derives reads and
    /// fetches the blocks of the lookups of its own two keys and of its
    /// written facts, and a read of one a rule derives reads besides
    /// those only that rule's body, and what the body reads.
    ///
    /// Both are measured against a replica of the same head reading just
    /// those ranges, one by one. The second is pinned with nothing
    /// fetched ahead, and fetching ahead within [`ASIDE`] of it.
    #[dialog_common::test]
    async fn it_fetches_nothing_of_the_rules_a_read_has_nothing_to_do_with() -> Result<()> {
        let naming = naming_rule()?;
        let mut rules = unrelated_rules(1000)?;
        rules.push(naming.clone());
        let origin = Origin::publish(None, &rules).await?;
        let written = |the: &str| attribute_query(the).with_deduced(Term::from(false));

        // How much of the tree the index of every rule is: what a read
        // must stay far below for this fixture to say anything.
        let (env, replica) = origin.replica().await?;
        let whole = cost_of(&env, &replica, written("dialog.rule/derives")).await?;

        let (env, replica) = origin.replica().await?;
        let lookups = cost_of_lookup(&env, &replica, "b/name").await?;
        assert!(
            whole.hydrations > lookups.1 + 2,
            "fixture: the whole index is {} blocks and the lookups {}",
            whole.hydrations,
            lookups.1
        );
        let facts = cost_of(&env, &replica, written("b/name")).await?;
        // The same with nothing looked up before, the blocks it shares with
        // the lookups among those it looks for.
        let (env, replica) = origin.replica().await?;
        let alone = cost_of(&env, &replica, written("b/name")).await?;
        for ahead in [true, false] {
            let (env, replica) = origin.replica().await?;
            if !ahead {
                fetch_nothing_ahead(&env).await;
            }
            let read = cost_of(&env, &replica, attribute_query("b/name")).await?;
            assert_eq!(read.rows, 4 * 40);
            assert_eq!(
                read.hydrations,
                lookups.1 + facts.hydrations,
                "a relation no rule derives: its two lookups and its facts, \
                 fetching ahead: {ahead}"
            );
            // The scan sets out beside the lookups, and a block both want is
            // looked for in the replica by each, or by one where the other
            // has it already.
            assert!(
                read.gets <= lookups.0 + alone.gets,
                "{} looks for a block, fetching ahead: {ahead}",
                read.gets
            );
        }

        let (env, replica) = origin.replica().await?;
        let (hydrations, _) = env.fetched_blocks();
        for relation in ["c/name", "a/name"] {
            look_up(&env, &replica, relation).await?;
            cost_of(&env, &replica, written(relation)).await?;
        }
        let body: Vec<Fact> = replica
            .claims()
            .select(selector("dialog.rule/source").of(naming.this()))
            .to_owned()
            .perform(&env)
            .await?
            .try_collect()
            .await?;
        assert_eq!(body.len(), 1, "fixture: the rule's body");
        let concerned = env.fetched_blocks().0 - hydrations;
        let query = || {
            AttributeQuery::new(
                Term::from(
                    "c/name"
                        .parse::<dialog_query::Relation>()
                        .expect("an attribute"),
                ),
                Term::var("this"),
                Term::var("name"),
                Term::blank(),
                None,
            )
        };
        let (env, replica) = origin.replica().await?;
        fetch_nothing_ahead(&env).await;
        let derived = cost_of(&env, &replica, query()).await?;
        assert_eq!(derived.rows, 4 * 40);
        assert!(
            derived.hydrations <= concerned,
            "a relation a rule derives fetched {} blocks, and what concerns it is {concerned}",
            derived.hydrations
        );
        // Fetching ahead, the read may ask for a few blocks it turns out not
        // to use, a number that does not follow how many rules there are.
        let (env, replica) = origin.replica().await?;
        let ahead = cost_of(&env, &replica, query()).await?;
        assert_eq!(ahead.rows, 4 * 40);
        assert!(
            ahead.hydrations <= concerned + ASIDE,
            "a relation a rule derives fetched {} blocks ahead, and what concerns it is {concerned}",
            ahead.hydrations
        );
        Ok(())
    }

    /// Enqueue a `Likely` hint for `attribute` through the env.
    async fn hint(env: &Replica, attribute: &str) {
        let listening = Provider::<Preload>::execute(
            env,
            PreloadRequest {
                extent: Extent::Whole,
                selector: selector(attribute),
                likelihood: Likelihood::Likely,
            },
        )
        .await;
        assert!(listening, "the default budget accepts hints");
    }

    /// Poll `driver` until it is idle: every hint it took walked to the end.
    async fn drive_to_idle<'a, S: Stream + Unpin + 'a>(driver: &mut Driven<'a, S>) {
        poll_fn(|context| {
            let _ = driver.poll_next_unpin(context);
            if driver.is_idle() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    /// Read `attribute` on `replica` and assert it fetched nothing and read
    /// no block: the walk left the whole range local and in the line's cache.
    async fn assert_read_is_local(
        env: &Replica,
        replica: &crate::Branch,
        attribute: &str,
    ) -> Result<()> {
        let hydrations = env.count("hydrate::Hydrate");
        let gets = env.count("archive::Get");
        let rows = replica
            .query()
            .select(attribute_query(attribute))
            .perform(env)
            .try_vec()
            .await?;
        assert_eq!(rows.len(), 4 * 40);
        assert_eq!(
            env.count("hydrate::Hydrate") - hydrations,
            0,
            "the walk fetched the hinted range, so its own read fetches nothing"
        );
        assert_eq!(
            env.count("archive::Get") - gets,
            0,
            "and the walk left every node it fetched in the line's cache"
        );
        Ok(())
    }

    /// A replica that adopted a head by reference still warms ahead of
    /// demand: a walk of a hinted range the replica does not hold fetches
    /// the whole range, so the range's own read then fetches nothing. A
    /// driver that walked its hints to the end hands nothing back when it
    /// drops.
    ///
    /// This test drives the walk itself, with a driver over a stream that
    /// never yields, until the driver is idle, so it pins what a walk
    /// fetches rather than how long a query happens to last.
    ///
    /// The replica holds what the `derives` index says of the relation before
    /// the walk ([`partial_replica`]): the read the test pins then fetches
    /// its range alone. A cold replica's first read also looks its
    /// keys up in the `derives` index, which
    /// `it_pays_the_lookups_of_its_own_keys_on_a_cold_replica` pins.
    #[dialog_common::test]
    async fn it_fetches_a_hinted_range_a_partial_replica_lacks() -> Result<()> {
        let (env, replica) = partial_replica().await?;
        hint(&env, "b/name").await;

        let queue = Provider::<Speculation>::execute(&env, ()).await;
        let erased: &Erased = &env;
        let mut driver = Driven::new(
            stream::pending::<()>(),
            vec![Source::from(replica.clone())],
            erased,
            queue.clone(),
            Arc::default(),
        );
        drive_to_idle(&mut driver).await;
        assert_eq!(queue.pending(), 0, "the driver took the hint");
        assert!(
            env.count("hydrate::Hydrate") > 0,
            "the replica held none of the range, so the walk fetched it"
        );
        drop(driver);
        assert_eq!(
            queue.pending(),
            0,
            "a walk that ended is not handed back to the queue"
        );

        assert_read_is_local(&env, &replica, "b/name").await
    }

    /// How many blocks one hint for `extent` of `selector` fetches on a
    /// replica that holds nothing of the tree, its root among them.
    async fn fetched_by(
        origin: &Origin,
        selector: Selector<Constrained>,
        extent: Extent,
    ) -> Result<u64> {
        let (env, replica) = origin.replica().await?;
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        queue.preload(PreloadRequest {
            selector,
            extent,
            likelihood: Likelihood::Likely,
        });
        let erased: &Erased = &env;
        let mut driver = Driven::new(
            stream::pending::<()>(),
            vec![Source::from(replica)],
            erased,
            queue,
            Arc::default(),
        );
        drive_to_idle(&mut driver).await;
        drop(driver);
        Ok(env.count("hydrate::Hydrate"))
    }

    /// A hint for a range where it lies together fetches the one block that
    /// holds it, and none where the root shows that it lies in several: it
    /// costs the root and a block at most, however much the range holds. One
    /// for the edges fetches the blocks at the two ends alone.
    #[dialog_common::test]
    async fn it_fetches_no_more_of_a_range_than_a_hint_asks_for() -> Result<()> {
        let wide = || Selector::new().of_starting_with("");
        let narrow = || {
            Selector::new()
                .the(the!("b/name").into())
                .of("id:1".parse::<Entity>().expect("an entity"))
        };
        let origin = Origin::holding(Some(&Seed::new(COLD_SEED)), &[], 400).await?;
        let mut found = Vec::new();
        for extent in [Extent::Whole, Extent::Edges, Extent::Together] {
            found.push((
                extent,
                fetched_by(&origin, wide(), extent).await?,
                fetched_by(&origin, narrow(), extent).await?,
            ));
        }
        assert_eq!(
            found,
            [
                (Extent::Whole, 13, 2),
                (Extent::Edges, 3, 2),
                (Extent::Together, 1, 2),
            ],
            "the blocks fetched of a range that takes many leaves, and of one \
             that lies in one, the root counted"
        );
        Ok(())
    }

    /// A guess at a range takes all of it where [`Extent::TOGETHER`]
    /// blocks or fewer hold it, and nothing past the nodes above it where
    /// one more does.
    #[dialog_common::test]
    async fn it_takes_a_guess_whole_or_not_at_all() -> Result<()> {
        let root = 1;
        let mut met = BTreeSet::new();
        for entities in [60, 80, 100, 120, 400] {
            let seed = Seed::new(COLD_SEED);
            let origin = Origin::holding(Some(&seed), &[], entities).await?;
            for of in ["", "id:1", "id:2", "id:3", "id:4", "id:5"] {
                let range = || Selector::new().of_starting_with(of);
                let whole = fetched_by(&origin, range(), Extent::Whole).await? - root;
                let guessed = fetched_by(&origin, range(), Extent::Together).await? - root;
                let short = whole <= Extent::TOGETHER as u64;
                assert_eq!(
                    guessed,
                    if short { whole } else { 0 },
                    "of the {whole} blocks that hold what starts with {of:?}"
                );
                met.insert(whole);
            }
        }
        let most = Extent::TOGETHER as u64;
        assert!(
            met.contains(&most) && met.iter().any(|&whole| whole > most),
            "fixture: a range at the bound and one past it, of {met:?}"
        );
        Ok(())
    }

    /// A driver dropped while its walk waits on the remote hands the hint
    /// back to the queue, and the next driver, which never saw it hinted,
    /// finishes it: the range's own read then fetches nothing. This is the
    /// query that ends before the walk it took, as on a slow remote.
    #[dialog_common::test]
    async fn it_resumes_a_hint_a_dropped_driver_did_not_finish() -> Result<()> {
        let (env, replica) = partial_replica().await?;
        hint(&env, "b/name").await;

        let queue = Provider::<Speculation>::execute(&env, ()).await;
        let erased: &Erased = &env;
        let sources = vec![Source::from(replica.clone())];

        // One poll: the driver takes the hint and starts the walk, whose
        // first read is a fetch of the root from the remote.
        let mut first = Driven::new(
            stream::pending::<()>(),
            sources.clone(),
            erased,
            queue.clone(),
            Arc::default(),
        );
        poll_fn(|context| {
            let _ = first.poll_next_unpin(context);
            Poll::Ready(())
        })
        .await;
        assert_eq!(queue.pending(), 0, "the first driver took the hint");
        assert!(
            !first.is_idle(),
            "fixture: the walk must be waiting on the remote when its driver drops"
        );
        drop(first);
        assert_eq!(
            queue.pending(),
            1,
            "the dropped driver handed its unfinished hint back"
        );

        let mut second = Driven::new(
            stream::pending::<()>(),
            sources,
            erased,
            queue.clone(),
            Arc::default(),
        );
        drive_to_idle(&mut second).await;
        drop(second);
        assert_eq!(queue.pending(), 0, "the second driver finished the walk");

        assert_read_is_local(&env, &replica, "b/name").await
    }
}
