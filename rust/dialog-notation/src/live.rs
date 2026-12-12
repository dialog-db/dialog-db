//! A selection or a view kept current on a branch, or on a stack over
//! one: the driver that lays the rules the notation's queries read,
//! subscribes to each query, polls them, and hands back the answers or
//! the view's patches.
//!
//! Nothing here evaluates a query. Each query a [`Selection`] or a
//! [`Plan`] holds is a Dialog-DB subscription, the rows of its parts by
//! [`Branch::subscribe`] and every read Dialog-DB folds by
//! [`Branch::subscribe_fold`]; kept on a stack ([`Live::over`]), by
//! [`Stack::subscription`] and [`Stack::fold_subscription`], which read
//! the primary and every layer the stack holds, so a query that names a
//! layer reads that layer. Their rules are laid on the primary's
//! session overlay, where a subscription finds them and from which
//! nothing is committed. What is put together from the rows, a call
//! joined to the query it calls and a collection the lowering does not
//! fold, is put together by [`Selection::answer`] and the maintainer of a view's tree,
//! as when the rows are asked once.
//!
//! ```no_run
//! # use dialog_notation::live::{Live, Reader};
//! # use dialog_notation::Selection;
//! # use dialog_notation::view::shape::Subscription;
//! # async fn example<E: Reader>(
//! #     branch: dialog_repository::Branch,
//! #     selection: Selection,
//! #     subscription: Subscription,
//! #     env: &E,
//! # ) -> Result<(), dialog_notation::live::LiveError> {
//! let live = Live::new(branch);
//! // Asked once.
//! let answers = live.select(&selection, env).await?;
//! // Kept current: each poll gives the answers again when a row moved.
//! let mut standing = live.standing(selection)?;
//! let first = standing.poll(env).await?;
//! // A structured select: each poll gives the frame of what changed.
//! let mut leveled = live.watch(&subscription)?;
//! let frame = leveled.poll(env).await?;
//! # Ok(())
//! # }
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use dialog_capability::{Fork, Provider};
use dialog_common::{ConditionalSend, ConditionalSync, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Entity, Selector, Value};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Put};
use dialog_effects::authority::Identify;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::Resolve;
use dialog_query::error::EvaluationError;
use dialog_query::query::{Application, PremiseQuery, PremiseRow};
use dialog_query::{ConceptConclusion, ConceptQuery, DeductiveRule, Fold, FoldConclusion};
use dialog_repository::{
    Branch, Delta, Ephemeral, FoldSubscription, RemoteSite, Stack, Subscription,
};
use dialog_search_tree::nodes;

use crate::select::Selection;
use crate::store::{LeftOut, Read as _, Rows};
use crate::syntax::Syntax;
use crate::view::leveled::Leveled;
use crate::view::mount::{Chain, Frame};
use crate::view::plan::{FoldedCount, Plan};
use crate::view::tree::{Change, Counts, Maintainer, Patch, Rendered, Row};
use crate::{Error, Query};

/// What a subscription of a branch reads through: the env every poll is
/// given, as [`Subscription::poll`] takes it.
pub trait Reader:
    Provider<BlobRead>
    + Provider<Get>
    + Provider<Put>
    + Provider<Resolve>
    + Provider<Identify>
    + Provider<ArchiveLoad>
    + Provider<nodes::Write<CorpusNode>>
    + Provider<nodes::Read<CorpusNode>>
    + Provider<nodes::Preload<CorpusNode>>
    + Provider<BlobLoad>
    + Provider<dialog_corpus::Preload>
    + Provider<dialog_corpus::Speculation>
    + Provider<Fork<RemoteSite, Resolve>>
    + Holds
    + ConditionalSync
    + 'static
{
}

impl<T> Reader for T where
    T: Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<Identify>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<BlobLoad>
        + Provider<dialog_corpus::Preload>
        + Provider<dialog_corpus::Speculation>
        + Provider<Fork<RemoteSite, Resolve>>
        + Holds
        + ConditionalSync
        + 'static
{
}

/// Why a selection or a view could not be kept.
#[derive(Debug, thiserror::Error)]
pub enum LiveError {
    /// The notation refused what it was given.
    #[error("{}", crate::syntax::told(&.0.to_string()))]
    Notation(#[from] Error),
    /// Dialog-DB failed to evaluate a query. What it says is shown as
    /// it said it, and may name a derived attribute by the hash
    /// Dialog-DB knows it by: [`Standing::told`] and [`Watched::told`]
    /// say it in the author's terms, from the names of what they hold.
    #[error(transparent)]
    Evaluation(#[from] EvaluationError),
    /// A rule could not be laid on the branch's overlay.
    #[error("a rule could not be laid on the branch: {}", crate::syntax::told(.0))]
    Rule(String),
    /// A view's chains could not be placed in its markup.
    #[error(transparent)]
    Place(#[from] crate::view::places::PlaceError),
    /// A view could not be lowered to the engine's nested folds.
    #[error(transparent)]
    Lower(#[from] crate::view::lower::LowerError),
    /// A frame the mount did not take.
    #[error(transparent)]
    Mount(#[from] crate::view::mount::MountError),
    /// Edits a value host did not take.
    #[error(transparent)]
    Host(#[from] crate::view::shape::HostError),
}

/// A branch the notation's selections and views are kept on, read alone
/// ([`Live::new`]) or through a stack over it ([`Live::over`]). Through a
/// stack, every read and every subscription reads what the stack reads:
/// the primary and each layer it holds, so a query naming a layer reads
/// that layer, and a write into a layer is seen by what is kept. Read
/// alone, the branch has no layer but its own session overlay.
///
/// What a selection kept standing or a view watched needs of a rule is
/// laid on the branch's session overlay, and taken off when the last
/// selection or view that holds it is dropped, whichever `Live` made it.
/// Who holds a rule is written on the overlay itself, so every `Live` on
/// the branch sees one count. A rule that was on the overlay before the
/// notation laid it is used and never taken off.
///
/// A rule is one fact on the overlay, and the notation knows only
/// whether it laid it. An embedder that asserts on the overlay a rule
/// the notation has already laid, the same rule by its entity, asserts
/// nothing new, and the rule is taken off with the notation's last
/// holder. An embedder that needs a rule to stay asserts it before any
/// selection or view of this branch lays it, or keeps a selection or a
/// view that holds it standing for as long as it needs it.
///
/// Laying is all or nothing: a write to the overlay that fails part way
/// takes off again the rule and the marks this lay wrote.
#[derive(Clone)]
pub struct Live {
    /// The branch, the stack's primary when there is a stack.
    branch: Branch,
    /// The stack every read and subscription goes through, when there is
    /// one.
    stack: Option<Stack>,
}

/// The relation a selection or a view holding a rule on the overlay is
/// written in: the rule's entity, and the holder's own name.
const HOLDER: &str = crate::syntax::namespaced!("live/holder");

/// The relation that says the notation laid a rule on the overlay, and
/// may take it off: the rule's entity, and `true`.
const LAID: &str = crate::syntax::namespaced!("live/laid");

/// The relation that says which site a rule the notation laid derives a
/// report relation for: the rule's entity, and the relation and the site.
const DERIVES: &str = crate::syntax::namespaced!("live/derives");

/// The names of the holders in this process, each once. A session
/// overlay lives in one process and is never synced or shared with
/// another, so a name unique in the process is unique on the overlay.
static HOLDERS: AtomicU64 = AtomicU64::new(0);

/// What laying a rule and letting it go read and then write, one at a
/// time in this process: a read of the holders and a write that depends
/// on it. Both are synchronous calls on the in-memory overlay, so the
/// guard is held for microseconds and never across an `.await`. It is
/// process-wide and not per overlay because the overlay offers no lock of
/// its own and no read-then-write in one call; two branches' leases wait
/// on each other only for that long.
static LAYING: Mutex<()> = Mutex::new(());

#[cfg(feature = "inspect")]
thread_local! {
    /// For tests: after how many more writes laying a rule fails, on
    /// this thread. Only with the `inspect` feature.
    pub(crate) static FAIL_LAYING: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// A fact of the notation's own on the overlay.
struct Mark {
    the: &'static str,
    of: Entity,
    is: Value,
}

impl Mark {
    fn relation(&self) -> Option<dialog_corpus::Relation> {
        self.the.parse().ok()
    }
}

impl dialog_corpus::Statement for Mark {
    fn assert(self, update: &mut impl dialog_corpus::Update) {
        if let Some(the) = self.relation() {
            update.associate(the, self.of, self.is, dialog_corpus::Cardinality::Many);
        }
    }

    fn retract(self, update: &mut impl dialog_corpus::Update) {
        if let Some(the) = self.relation() {
            update.dissociate(the, self.of, self.is);
        }
    }
}

/// The facts of the overlay about `entity`, a rule's: whether the rule
/// itself is there, whether the notation laid it, and how many hold it.
fn standing(overlay: &Ephemeral, entity: &Entity) -> (bool, bool, usize) {
    let facts = overlay.scan(&Selector::new().of(entity.clone()));
    let rule = facts
        .iter()
        .any(|fact| ![HOLDER, LAID, DERIVES].contains(&fact.the.as_str()));
    let laid = facts.iter().any(|fact| fact.the.as_str() == LAID);
    let holders = facts
        .iter()
        .filter(|fact| fact.the.as_str() == HOLDER)
        .count();
    (rule, laid, holders)
}

/// The rules a selection kept standing or a view watched holds on the
/// overlay: its holds are let go when it is dropped, and a rule the
/// notation laid and no one holds is taken off.
struct Lease {
    overlay: Ephemeral,
    /// The holder's name, written beside each rule it holds.
    holder: Value,
    /// The rules held, by their entities, each once.
    held: Vec<Entity>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let _laying = LAYING.lock().unwrap_or_else(PoisonError::into_inner);
        let mut gone: Vec<Entity> = Vec::new();
        for entity in &self.held {
            // A holder is a fact the overlay holds, so retracting it
            // removes it and hides nothing. Drop has no one to tell of a
            // failure: the rule would stay laid, as it was before a count
            // was kept.
            let _ = self.overlay.retract(Mark {
                the: HOLDER,
                of: entity.clone(),
                is: self.holder.clone(),
            });
            if let (_, true, 0) = standing(&self.overlay, entity) {
                gone.push(entity.clone());
            }
        }
        if !gone.is_empty() {
            // Dropped outright, so nothing beneath the overlay is hidden.
            self.overlay
                .retain_entities(|entity| !gone.contains(entity));
        }
    }
}

impl Live {
    /// Keep selections and views on `branch`.
    pub fn new(branch: Branch) -> Live {
        Live {
            branch,
            stack: None,
        }
    }

    /// Keep selections and views on `stack`: each read and each
    /// subscription reads the primary and every layer the stack holds.
    pub fn over(stack: Stack) -> Live {
        Live {
            branch: stack.primary().clone(),
            stack: Some(stack),
        }
    }

    /// The branch: the stack's primary, when it is kept on a stack.
    pub fn branch(&self) -> &Branch {
        &self.branch
    }

    /// The stack it is kept on, if any.
    pub fn stack(&self) -> Option<&Stack> {
        self.stack.as_ref()
    }

    /// A subscription of `query`, through the stack when there is one.
    fn subscribe<Q: Application>(&self, query: Q) -> Subscription<Q> {
        match &self.stack {
            Some(stack) => stack.subscription(query),
            None => self.branch.subscribe(query),
        }
    }

    /// A standing fold of `fold`, through the stack when there is one.
    fn subscribe_fold<G: Application, Q: Application>(
        &self,
        fold: Fold<G, Q>,
    ) -> FoldSubscription<G, Q> {
        match &self.stack {
            Some(stack) => stack.fold_subscription(fold),
            None => self.branch.subscribe_fold(fold),
        }
    }

    /// The rows of `query` as the branch, or the stack, stands, each rule
    /// of `rules` laid over this read alone.
    async fn read<Q, E: Reader>(
        &self,
        query: Q,
        rules: &[DeductiveRule],
        env: &E,
    ) -> Result<Rows<Q::Conclusion>, EvaluationError>
    where
        Q: Application + ConditionalSend,
        Q::Conclusion: ConditionalSend,
    {
        match &self.stack {
            Some(stack) => stack.read(query, rules, env).await,
            None => self.branch.read(query, rules, env).await,
        }
    }

    /// Lay `rules` on the overlay, and hold them in `lease`: a rule that
    /// is not there is laid and marked as the notation's, and each is
    /// held by a fact beside it naming the lease.
    ///
    /// A rule that derives a report relation another site's rule on the
    /// overlay derives too, laid by another document, is refused: the two
    /// would answer as one.
    fn lay<'r>(
        &self,
        lease: &mut Lease,
        rules: impl IntoIterator<Item = &'r dialog_query::DeductiveRule>,
        derives: Option<&(String, String)>,
    ) -> Result<(), LiveError> {
        let overlay = self.branch.overlay();
        let _laying = LAYING.lock().unwrap_or_else(PoisonError::into_inner);
        let failed = |error: dialog_corpus::DialogCorpusError| LiveError::Rule(error.to_string());
        let claim = derives.map(|(relation, site)| format!("{relation} {site}"));
        if let (Some((relation, site)), Ok(the)) = (derives, DERIVES.parse()) {
            let other = overlay
                .scan(&Selector::new().the(the))
                .into_iter()
                .find_map(|fact| match fact.is {
                    Value::String(said) => said
                        .strip_prefix(&format!("{relation} "))
                        .filter(|other| *other != site)
                        .map(str::to_string),
                    _ => None,
                });
            // The other site was laid by another document, whose form
            // is not known here.
            if other.is_some() {
                return Err(LiveError::Notation(Error::Clash(
                    relation.clone(),
                    "a selection another document laid on this branch".into(),
                    "this one".into(),
                )));
            }
        }
        // A write that fails, as a test may make one.
        let tripped = || -> Result<(), LiveError> {
            #[cfg(feature = "inspect")]
            if let Some(left) = FAIL_LAYING.with(std::cell::Cell::get) {
                if left == 0 {
                    return Err(LiveError::Rule("a write failed, as a test asked".into()));
                }
                FAIL_LAYING.with(|held| held.set(Some(left - 1)));
            }
            Ok(())
        };
        for rule in rules {
            let entity = rule.this();
            if lease.held.contains(&entity) {
                continue;
            }
            let (there, _, _) = standing(overlay, &entity);
            // All or nothing: a rule laid here and a write after it that
            // fails takes the rule and its marks off again, so nothing is
            // left laid with no holder. A rule found there is only held,
            // and a holder not written holds nothing.
            let laid = (|| -> Result<(), LiveError> {
                if !there {
                    tripped()?;
                    overlay.assert(rule.clone()).map_err(failed)?;
                    tripped()?;
                    overlay
                        .assert(Mark {
                            the: LAID,
                            of: entity.clone(),
                            is: Value::Boolean(true),
                        })
                        .map_err(failed)?;
                    if let Some(claim) = &claim {
                        tripped()?;
                        overlay
                            .assert(Mark {
                                the: DERIVES,
                                of: entity.clone(),
                                is: Value::String(claim.clone()),
                            })
                            .map_err(failed)?;
                    }
                }
                tripped()?;
                overlay
                    .assert(Mark {
                        the: HOLDER,
                        of: entity.clone(),
                        is: lease.holder.clone(),
                    })
                    .map_err(failed)?;
                Ok(())
            })();
            if let Err(error) = laid {
                if !there {
                    overlay.retain_entities(|other| *other != entity);
                }
                return Err(error);
            }
            lease.held.push(entity);
        }
        Ok(())
    }

    /// A lease of nothing yet, on this branch's overlay.
    fn lease(&self) -> Lease {
        let holder = HOLDERS.fetch_add(1, Ordering::Relaxed);
        Lease {
            overlay: self.branch.overlay().clone(),
            holder: Value::String(format!("holder-{holder}")),
            held: Vec::new(),
        }
    }

    /// The answers of `selection` as the branch stands, asked once: each
    /// query with its rule laid over the branch for it alone, so nothing
    /// is left on the overlay.
    ///
    /// Plumbing for answering once: an embedder answers a document's selects
    /// with [`answer`](crate::answer), and should prefer it over this.
    pub async fn select<E: Reader>(
        &self,
        selection: &Selection,
        env: &E,
    ) -> Result<Vec<Syntax>, LiveError> {
        Ok(self.selected(selection, env).await?.rows)
    }

    /// [`select`](Self::select)'s answers, with what their reads left
    /// out, each rule once.
    pub(crate) async fn selected<E: Reader>(
        &self,
        selection: &Selection,
        env: &E,
    ) -> Result<Rows<Syntax>, LiveError> {
        let mut left_out = Vec::new();
        let mut results = Vec::new();
        for (query, read) in selection.queries.iter().zip(selection.read()) {
            if !read {
                results.push(Vec::new());
                continue;
            }
            let asked = self.asked(query, env).await?;
            gather(&mut left_out, asked.left_out);
            results.push(asked.rows);
        }
        let mut folded = Vec::new();
        for fold in &selection.folds {
            let read = self.read(fold.fold.clone(), &fold.rules, env).await?;
            gather(&mut left_out, read.left_out);
            folded.push(read.rows.iter().map(|row| fold.values(row)).collect());
        }
        Ok(Rows {
            rows: selection.answer(&results, &folded)?,
            left_out,
        })
    }

    /// The rows of `query` as the branch stands, asked once, with what
    /// the read left out.
    async fn asked<E: Reader>(
        &self,
        query: &Query,
        env: &E,
    ) -> Result<Rows<BTreeMap<String, Value>>, LiveError> {
        if let Some(asked) = &query.asked {
            let read: Rows<PremiseRow> = self.read(asked.query.clone(), &[], env).await?;
            return Ok(Rows {
                rows: read
                    .rows
                    .iter()
                    .map(|row| query.asked_values(row))
                    .collect::<Result<Vec<_>, _>>()?,
                left_out: read.left_out,
            });
        }
        let read = self.conclusions(query, env).await?;
        Ok(Rows {
            rows: read
                .rows
                .iter()
                .map(|row| query.values(row))
                .collect::<Result<Vec<_>, _>>()?,
            left_out: read.left_out,
        })
    }

    async fn conclusions<E: Reader>(
        &self,
        query: &Query,
        env: &E,
    ) -> Result<Rows<ConceptConclusion>, LiveError> {
        Ok(self
            .read(query.select.clone(), query.rule.as_slice(), env)
            .await?)
    }

    /// The view `plan` rendered once for `entity`, every layer asked as
    /// the branch stands: for the tests. An embedder answers a view with
    /// [`answer`](crate::answer), or keeps it with [`watch`](Self::watch).
    #[cfg(feature = "inspect")]
    pub async fn render<E: Reader>(
        &self,
        plan: &Plan,
        entity: Option<&Value>,
        env: &E,
    ) -> Result<Rendered, LiveError> {
        Ok(self.rendered(plan, entity, env).await?.0)
    }

    /// The view `plan` rendered once for `entity`, every layer asked as
    /// the branch stands, with what the layers' reads left out, each rule
    /// once.
    pub(crate) async fn rendered<E: Reader>(
        &self,
        plan: &Plan,
        entity: Option<&Value>,
        env: &E,
    ) -> Result<(Rendered, Vec<LeftOut>), LiveError> {
        let mut left_out = Vec::new();
        let mut rows = Vec::new();
        for layer in 0..plan.layers.len() {
            if plan.layers[layer].conditions.is_empty() {
                rows.push(Vec::new());
                continue;
            }
            let query = plan.query(layer, entity)?;
            let found = self.conclusions(&query, env).await?;
            gather(&mut left_out, found.left_out);
            rows.push(
                found
                    .rows
                    .iter()
                    .map(|row| plan.row(layer, &query, row, entity))
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        Ok((crate::view::tree::render(plan, entity, &rows), left_out))
    }

    /// The view `plan` once, for `entity` where it answers of one: its
    /// chains' places and the first frame of its chains' level
    /// subscriptions, every chain's snapshot. What a renderer draws a view
    /// from once, `dialog_html::render`, with the policy and the encoding
    /// a watched view gets. Nothing is laid on the branch, and nothing of
    /// it stands once it returns.
    pub async fn once<E: Reader>(
        &self,
        plan: &Plan,
        entity: Option<&Value>,
        env: &E,
    ) -> Result<(crate::view::places::Places, Frame), LiveError> {
        let places = crate::view::places::Places::of(plan)?;
        let mut leveled = Leveled::new(self, plan, entity)?;
        let frame = leveled.poll(env).await?;
        Ok((places, frame))
    }

    /// `selection` kept current: its rules laid, a subscription of each
    /// query whose rows [`Selection::answer`] reads, and a standing fold
    /// of each of `Selection::folds`.
    pub fn standing(&self, selection: Selection) -> Result<Standing, LiveError> {
        let read = selection.read();
        let mut lease = self.lease();
        let mut feeds = Vec::new();
        let mut asked = Vec::new();
        for (query, read) in selection.queries.iter().zip(read) {
            // A query asking a formula whose code is the notation's lays
            // no rule, and is kept by a subscription of its own kind.
            asked.push(match (&query.asked, read) {
                (Some(premises), true) => Some(self.subscribe(premises.query.clone())),
                _ => None,
            });
            feeds.push(if read && query.asked.is_none() {
                self.lay(&mut lease, &query.rule, query.derives.as_ref())?;
                Some(self.subscribe(query.select.clone()))
            } else {
                None
            });
        }
        let mut folds = Vec::new();
        for folded in &selection.folds {
            self.lay(&mut lease, &folded.rules, None)?;
            folds.push(self.subscribe_fold(folded.fold.clone()));
        }
        Ok(Standing {
            rows: vec![Vec::new(); feeds.len()],
            asked_rows: vec![Vec::new(); asked.len()],
            asked,
            folded: vec![Vec::new(); folds.len()],
            selection,
            feeds,
            folds,
            moved: true,
            #[cfg(feature = "inspect")]
            failing: false,
            _lease: lease,
        })
    }

    /// The select `subscription` kept current: the engine's level
    /// subscription of each of its chains, whose frames a
    /// [`Mount`](crate::view::mount::Mount) turns into edits and a host,
    /// a [`ValueHost`](crate::view::shape::ValueHost) or a page, folds.
    /// The one way a structured value is subscribed to.
    pub fn watch(
        &self,
        subscription: &crate::view::shape::Subscription,
    ) -> Result<Leveled, LiveError> {
        subscription.leveled(self)
    }

    /// The view `plan` kept current for `entity`, the entity it is
    /// rendered for where it answers of one: its layers' rules laid and a
    /// subscription of each layer's query, but for a count Dialog-DB
    /// keeps, [`Plan::folds`], whose layer is a standing fold instead.
    /// The tree's maintainer is given the fold's counts and no row of
    /// that layer. Deleted with the plan (stage 5).
    pub fn watch_plan(&self, plan: Plan, entity: Option<Value>) -> Result<Watched, LiveError> {
        let layers = plan.layers.len();
        Ok(Watched {
            delivered: vec![0; layers],
            taken: (0..layers).map(|_| Taken::default()).collect(),
            maintainer: Maintainer::new(plan.clone(), entity.clone()),
            plan,
            entity,
            layers: Vec::new(),
            polled: false,
            live: self.clone(),
            leveled: None,
            lease: None,
        })
    }

    /// What keeps each layer of a watched view for its patches: its rules
    /// laid and a subscription of each layer's query, or, for a count
    /// Dialog-DB keeps, [`Plan::folds`], a standing fold.
    fn layers(
        &self,
        plan: &Plan,
        entity: Option<&Value>,
        maintainer: &mut Maintainer,
    ) -> Result<(Vec<Option<Feed>>, Lease), LiveError> {
        let mut lease = self.lease();
        let mut folds: BTreeMap<usize, FoldedCount> = BTreeMap::new();
        for folded in plan.folds() {
            let layer = plan.elements[plan.counts[folded.count].place].layer;
            folds.insert(layer, folded);
        }
        let mut layers = Vec::new();
        for layer in 0..plan.layers.len() {
            if plan.layers[layer].conditions.is_empty() {
                layers.push(None);
                continue;
            }
            if let Some(folded) = folds.remove(&layer) {
                self.lay(&mut lease, &folded.folded.rules, None)?;
                let feed = self.subscribe_fold(folded.folded.fold.clone());
                maintainer.given(plan.counts[folded.count].place);
                layers.push(Some(Feed::Counted(Box::new((folded, feed)))));
                continue;
            }
            let query = plan.query(layer, entity)?;
            self.lay(&mut lease, &query.rule, query.derives.as_ref())?;
            let feed = self.subscribe(query.select.clone());
            layers.push(Some(Feed::Rows(Box::new((query, feed)))));
        }
        Ok((layers, lease))
    }
}

/// Apply what a subscription reported to the rows kept of it.
fn applied<C: PartialEq>(rows: &mut Vec<C>, delta: Delta<C>) {
    for gone in delta.retracted {
        if let Some(at) = rows.iter().position(|row| *row == gone) {
            rows.swap_remove(at);
        }
    }
    rows.extend(delta.asserted);
}

/// `later`, a delta taken after `into`, added to it: a row one brought
/// and the other took away is in neither.
fn merged<C: PartialEq>(into: &mut Delta<C>, later: Delta<C>) {
    for gone in later.retracted {
        match into.asserted.iter().position(|row| *row == gone) {
            Some(at) => {
                into.asserted.swap_remove(at);
            }
            None => into.retracted.push(gone),
        }
    }
    for come in later.asserted {
        match into.retracted.iter().position(|row| *row == come) {
            Some(at) => {
                into.retracted.swap_remove(at);
            }
            None => into.asserted.push(come),
        }
    }
}

/// `delta` kept in `slot` until it is applied, after what is kept there.
fn kept<C: PartialEq>(slot: &mut Option<Delta<C>>, delta: Delta<C>) {
    match slot {
        Some(into) => merged(into, delta),
        None => *slot = Some(delta),
    }
}

/// A selection kept current on a branch. Made by [`Live::standing`].
pub struct Standing {
    selection: Selection,
    /// A subscription of each query the answers read, by its index in
    /// [`Selection::queries`].
    feeds: Vec<Option<Subscription<ConceptQuery>>>,
    /// The rows each one has reported.
    rows: Vec<Vec<ConceptConclusion>>,
    /// A subscription of each query asking a formula whose code is the
    /// notation's, by its index in [`Selection::queries`]: such a query
    /// is in `feeds` as `None`.
    asked: Vec<Option<Subscription<PremiseQuery>>>,
    /// The rows each one has reported.
    asked_rows: Vec<Vec<PremiseRow>>,
    /// A standing fold of each of [`Selection::folds`].
    folds: Vec<FoldSubscription<ConceptQuery, ConceptQuery>>,
    /// The rows each one has reported.
    folded: Vec<Vec<FoldConclusion>>,
    /// Whether rows moved since the answers were last given: kept across
    /// a poll that failed, so the next one gives them.
    moved: bool,
    /// Whether the next poll's answers fail to be put together, for a
    /// test that a failure there loses nothing.
    #[cfg(feature = "inspect")]
    failing: bool,
    /// The rules it holds on the overlay.
    _lease: Lease,
}

impl Standing {
    /// `error` in the author's terms: a derived attribute it names by
    /// Dialog-DB's hash is named as it was written, by the names of what
    /// this holds, and the notation's variables are untagged. For an
    /// [`LiveError::Evaluation`], whose own text is Dialog-DB's.
    ///
    /// No document reaches an [`LiveError::Evaluation`] today: the
    /// notation refuses an unbound variable when it compiles
    /// (`rule_refused` in `compile.rs`), and Dialog-DB passes over a
    /// formula's conflict, absence or type mismatch rather than fail
    /// (`dialog-query`'s `formula.rs` and `formula/query.rs`). This is for
    /// the day either path fails instead; its tests make the error.
    pub fn told(&self, error: &LiveError) -> String {
        let names: std::collections::BTreeMap<String, String> = self.selection.names().clone();
        crate::syntax::told_with(&error.to_string(), &names)
    }

    /// The selection kept.
    pub fn selection(&self) -> &Selection {
        &self.selection
    }

    /// Make the next poll fail where its answers are put together, after
    /// the rows moved: what a test needs to show that nothing is lost.
    #[cfg(feature = "inspect")]
    pub fn fail_next_answer(&mut self) {
        self.failing = true;
    }

    /// The subscription of each query the answers read, by its index in
    /// [`Selection::queries`]; `None` for one only a fold reads.
    #[cfg(feature = "inspect")]
    pub fn feeds(&self) -> &[Option<Subscription<ConceptQuery>>] {
        &self.feeds
    }

    /// The standing fold of each of [`Selection::folds`].
    #[cfg(feature = "inspect")]
    pub fn folds(&self) -> &[FoldSubscription<ConceptQuery, ConceptQuery>] {
        &self.folds
    }

    /// Full evaluations of every query kept so far, the inner queries of
    /// each fold among them.
    #[cfg(feature = "inspect")]
    pub fn recomputes(&self) -> usize {
        self.feeds
            .iter()
            .flatten()
            .map(Subscription::recomputes)
            .sum::<usize>()
            + self
                .asked
                .iter()
                .flatten()
                .map(Subscription::recomputes)
                .sum::<usize>()
            + self
                .folds
                .iter()
                .map(FoldSubscription::recomputes)
                .sum::<usize>()
    }

    /// Poll every subscription. `Ok(None)` when none reported a change
    /// since the last poll; otherwise the answers, put together from the
    /// rows every subscription has reported. The first poll gives them.
    /// A poll that fails gives nothing, and the next that does not gives
    /// the answers, whatever moved since they were last given.
    pub async fn poll<E: Reader>(&mut self, env: &E) -> Result<Option<Vec<Syntax>>, LiveError> {
        // A subscription's rows are kept as it reports them, and whether
        // any moved is kept until the answers are given: a poll that
        // fails part way leaves both for the next. A subscription that
        // evaluated again and found the rows it had reports an empty
        // change, which moves nothing: a write into a layer the
        // selection does not read gives no answers again.
        for (feed, rows) in self.feeds.iter_mut().zip(&mut self.rows) {
            if let Some(feed) = feed
                && let Some(delta) = feed.poll(env).await?
                && !delta.is_empty()
            {
                self.moved = true;
                applied(rows, delta);
            }
        }
        for (feed, rows) in self.asked.iter_mut().zip(&mut self.asked_rows) {
            if let Some(feed) = feed
                && let Some(delta) = feed.poll(env).await?
                && !delta.is_empty()
            {
                self.moved = true;
                applied(rows, delta);
            }
        }
        for (fold, rows) in self.folds.iter_mut().zip(&mut self.folded) {
            if let Some(delta) = fold.poll(env).await?
                && !delta.is_empty()
            {
                self.moved = true;
                applied(rows, delta);
            }
        }
        if !self.moved {
            return Ok(None);
        }
        let results = self
            .selection
            .queries
            .iter()
            .zip(self.rows.iter().zip(&self.asked_rows))
            .map(|(query, (rows, asked))| match query.asked {
                Some(_) => asked
                    .iter()
                    .map(|row| query.asked_values(row))
                    .collect::<Result<Vec<_>, _>>(),
                None => rows
                    .iter()
                    .map(|row| query.values(row))
                    .collect::<Result<Vec<_>, _>>(),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let folded = self
            .selection
            .folds
            .iter()
            .zip(&self.folded)
            .map(|(fold, rows)| rows.iter().map(|row| fold.values(row)).collect())
            .collect::<Vec<Vec<BTreeMap<String, Value>>>>();
        #[cfg(feature = "inspect")]
        if std::mem::take(&mut self.failing) {
            return Err(LiveError::Notation(Error::Refused(
                "the answers were made to fail".into(),
            )));
        }
        let answers = self.selection.answer(&results, &folded)?;
        self.moved = false;
        Ok(Some(answers))
    }
}

/// What keeps a layer of a view.
enum Feed {
    /// The layer's query and its subscription.
    Rows(Box<(Query, Subscription<ConceptQuery>)>),
    /// A count Dialog-DB keeps, and its standing fold.
    Counted(Box<(FoldedCount, FoldSubscription<ConceptQuery, ConceptQuery>)>),
}

/// A view kept current on a branch. Made by [`Live::watch`].
pub struct Watched {
    plan: Plan,
    entity: Option<Value>,
    /// What keeps each layer; `None` for a layer with no condition.
    layers: Vec<Option<Feed>>,
    maintainer: Maintainer,
    /// The rows each layer delivered at the last poll, come and gone.
    delivered: Vec<usize>,
    /// What each layer's subscription reported and the tree has not
    /// been given yet: a poll that fails part way keeps what it took
    /// here, and the next gives it.
    taken: Vec<Taken>,
    polled: bool,
    /// The branch it is kept on.
    live: Live,
    /// The engine's level subscriptions of its chains, once its chains or
    /// a frame are asked for.
    leveled: Option<Leveled>,
    /// The rules its layers hold on the overlay, once
    /// [`poll`](Watched::poll) has opened them.
    lease: Option<Lease>,
}

/// What a layer's subscription reported, by its kind.
#[derive(Default)]
struct Taken {
    rows: Option<Delta<ConceptConclusion>>,
    counted: Option<Delta<FoldConclusion>>,
}

impl Watched {
    /// `error` in the author's terms: a derived attribute it names by
    /// Dialog-DB's hash is named as it was written, by the names of what
    /// this holds, and the notation's variables are untagged. For an
    /// [`LiveError::Evaluation`], whose own text is Dialog-DB's.
    ///
    /// No document reaches an [`LiveError::Evaluation`] today: the
    /// notation refuses an unbound variable when it compiles
    /// (`rule_refused` in `compile.rs`), and Dialog-DB passes over a
    /// formula's conflict, absence or type mismatch rather than fail
    /// (`dialog-query`'s `formula.rs` and `formula/query.rs`). This is for
    /// the day either path fails instead; its tests make the error.
    pub fn told(&self, error: &LiveError) -> String {
        let names: std::collections::BTreeMap<String, String> = self
            .plan
            .layers
            .iter()
            .flat_map(|layer| &layer.conditions)
            .flat_map(|condition| crate::syntax::derived_names(&condition.premise))
            .collect();
        crate::syntax::told_with(&error.to_string(), &names)
    }

    /// The plan watched.
    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    /// The tree as the patches so far leave it.
    pub fn tree(&self) -> Rendered {
        self.maintainer.tree()
    }

    /// The view's chains, as [`Mount::new`](crate::view::mount::Mount::new)
    /// takes them.
    pub fn chains(&mut self) -> Result<&[Chain], LiveError> {
        Ok(self.leveled()?.chains())
    }

    /// The view's per-level changes since the last frame, as one frame:
    /// every chain's snapshot the first time, then a batch of each chain
    /// that changed. Kept by the engine's level subscriptions, one of
    /// each chain's nested fold ([`leveled`](crate::view::leveled)),
    /// apart from what [`poll`](Self::poll) keeps for the patches. A
    /// frame needs no poll before it: it lays no rule and opens no
    /// layer's subscription, and a caller of frames alone never feeds
    /// the patch maintainer.
    pub async fn frame<E: Reader>(&mut self, env: &E) -> Result<Frame, LiveError> {
        self.leveled()?.poll(env).await
    }

    /// [`frame`](Self::frame), running `between` after each chain is
    /// polled, by its index in [`chains`](Self::chains): for the tests,
    /// to land a commit between two chains' polls.
    #[cfg(feature = "inspect")]
    pub async fn frame_between<E: Reader>(
        &mut self,
        env: &E,
        between: impl AsyncFnMut(usize),
    ) -> Result<Frame, LiveError> {
        self.leveled()?.poll_between(env, between).await
    }

    /// Every chain as the engine holds it, each a snapshot: what a
    /// receiver that holds nothing, or is out of date, is sent.
    pub fn snapshot(&mut self) -> Result<Frame, LiveError> {
        self.leveled()?.snapshot()
    }

    /// What each chain's levels have done so far, by chain in the order
    /// of [`chains`](Self::chains), outermost level first: groups folded
    /// and whole evaluations. Diagnostics, for what a change costs; empty
    /// before the chains or a frame are asked for.
    #[cfg(feature = "inspect")]
    pub fn level_counts(&self) -> Vec<Vec<dialog_repository::LevelCounts>> {
        self.leveled
            .as_ref()
            .map(Leveled::counts)
            .unwrap_or_default()
    }

    fn leveled(&mut self) -> Result<&mut Leveled, LiveError> {
        let leveled = match self.leveled.take() {
            Some(leveled) => leveled,
            None => Leveled::new(&self.live, &self.plan, self.entity.as_ref())?,
        };
        Ok(self.leveled.insert(leveled))
    }

    /// For each layer with a query, how many times its subscription
    /// evaluated it whole: a fold's, both of its queries.
    #[cfg(feature = "inspect")]
    pub fn recomputes(&self) -> Vec<usize> {
        self.layers
            .iter()
            .flatten()
            .map(|feed| match feed {
                Feed::Rows(rows) => rows.1.recomputes(),
                Feed::Counted(counted) => counted.1.recomputes(),
            })
            .collect()
    }

    /// The maintainer of the tree, which holds the rows each layer gave
    /// it.
    #[cfg(feature = "inspect")]
    pub fn maintainer(&self) -> &Maintainer {
        &self.maintainer
    }

    /// The layers whose count Dialog-DB keeps by a fold, by their index
    /// in [`Plan::layers`].
    #[cfg(feature = "inspect")]
    pub fn folded(&self) -> Vec<usize> {
        self.layers
            .iter()
            .enumerate()
            .filter(|(_, feed)| matches!(feed, Some(Feed::Counted(_))))
            .map(|(layer, _)| layer)
            .collect()
    }

    /// How many rows each layer delivered at the last poll, come and
    /// gone, by its index in [`Plan::layers`].
    #[cfg(feature = "inspect")]
    pub fn delivered(&self) -> &[usize] {
        &self.delivered
    }

    /// Poll every layer and give the patches what came and went makes.
    /// A patch's attribute values are filled unencoded: never write one
    /// into a DOM URL attribute (see [`Rendered`]); a
    /// page is drawn from [`frame`](Self::frame) by `dialog_html`.
    /// The first poll gives first what stands with no row, each root
    /// inserted.
    ///
    /// A poll that fails gives nothing and loses nothing: what the layers
    /// reported before it failed is given by the next poll that does not.
    /// A row the plan cannot read fails every poll after it, and the view
    /// is watched again.
    pub async fn poll<E: Reader>(&mut self, env: &E) -> Result<Vec<Patch>, LiveError> {
        // The layers' subscriptions are opened by the first poll: a view
        // drawn from frames alone never opens them.
        if self.lease.is_none() {
            let (layers, lease) =
                self.live
                    .layers(&self.plan, self.entity.as_ref(), &mut self.maintainer)?;
            self.layers = layers;
            self.lease = Some(lease);
        }
        // Take what every layer reports first, keeping it: a layer that
        // fails leaves what the others took for the next poll.
        for (at, taken) in self.layers.iter_mut().zip(&mut self.taken) {
            match at {
                None => {}
                Some(Feed::Counted(counted)) => {
                    if let Some(delta) = counted.1.poll(env).await? {
                        kept(&mut taken.counted, delta);
                    }
                }
                Some(Feed::Rows(rows)) => {
                    if let Some(delta) = rows.1.poll(env).await? {
                        kept(&mut taken.rows, delta);
                    }
                }
            }
        }
        // Then read it all as rows, and only once every row is read is
        // anything let go of.
        let mut changes = Vec::new();
        let mut counts = Vec::new();
        let mut delivered = vec![0; self.layers.len()];
        for (layer, (at, taken)) in self.layers.iter().zip(&self.taken).enumerate() {
            match (at, &taken.rows, &taken.counted) {
                (Some(Feed::Counted(counted)), _, Some(delta)) => {
                    let folded = &counted.0;
                    delivered[layer] = delta.asserted.len() + delta.retracted.len();
                    counts.push(Counts {
                        place: self.plan.counts[folded.count].place,
                        arrived: delta
                            .asserted
                            .iter()
                            .map(|row| tallied(folded, row))
                            .collect::<Result<_, _>>()?,
                        left: delta
                            .retracted
                            .iter()
                            .map(|row| tallied(folded, row))
                            .collect::<Result<_, _>>()?,
                    });
                }
                (Some(Feed::Rows(rows)), Some(delta), _) => {
                    let query = &rows.0;
                    delivered[layer] = delta.asserted.len() + delta.retracted.len();
                    let row = |row: &ConceptConclusion| {
                        self.plan.row(layer, query, row, self.entity.as_ref())
                    };
                    changes.push(Change {
                        layer,
                        arrived: delta.asserted.iter().map(row).collect::<Result<_, _>>()?,
                        left: delta.retracted.iter().map(row).collect::<Result<_, _>>()?,
                    });
                }
                _ => {}
            }
        }
        self.taken
            .iter_mut()
            .for_each(|taken| *taken = Taken::default());
        self.delivered = delivered;
        let mut patches = Vec::new();
        if !self.polled {
            for (index, instance) in self.maintainer.tree().roots.into_iter().enumerate() {
                patches.push(Patch::Insert {
                    parent: Vec::new(),
                    slot: 0,
                    index,
                    instance,
                });
            }
            self.polled = true;
        }
        patches.extend(self.maintainer.apply_counted(&changes, &counts));
        Ok(patches)
    }
}

/// A folded row of a count as the host instance it names and the count
/// there.
fn tallied(folded: &FoldedCount, row: &FoldConclusion) -> Result<(Row, u64), LiveError> {
    let values = folded.folded.values(row);
    let host: Row = folded
        .shared
        .iter()
        .filter_map(|name| Some((name.clone(), values.get(name)?.clone())))
        .collect();
    let number = match values.get(&folded.field) {
        Some(Value::UnsignedInt(number)) => u64::try_from(*number).map_err(|_| {
            LiveError::Notation(Error::Refused(format!("a count of {number} is too many")))
        })?,
        Some(other) => {
            return Err(LiveError::Notation(Error::Refused(format!(
                "a fold counted {other:?}, which is no count"
            ))));
        }
        None => 0,
    };
    Ok((host, number))
}

/// `more` added to `into`, each once.
pub(crate) fn gather(into: &mut Vec<LeftOut>, more: Vec<LeftOut>) {
    for left_out in more {
        if !into.contains(&left_out) {
            into.push(left_out);
        }
    }
}

impl From<&Branch> for Live {
    fn from(branch: &Branch) -> Live {
        Live::new(branch.clone())
    }
}

impl From<&Stack> for Live {
    fn from(stack: &Stack) -> Live {
        Live::over(stack.clone())
    }
}
