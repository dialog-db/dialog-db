//! Querying a transaction's uncommitted writes.
//!
//! [`Transaction::query`](crate::repository::branch::Transaction::query)
//! returns a [`TransactionQuery`] that surfaces the transaction's
//! pending writes against the underlying branch — "as-if committed"
//! semantics so a caller can run normal queries mid-transaction.
//!
//! # Pending asserts, retracts and replaces
//!
//! The transaction's writes are held in a [`Staged`] store, under the
//! tree's own index keys, and join the query as layers above the line:
//! each selector is a range read that comes out in tree order, with no
//! copy of the writes and no scan of them, however many there are.
//! Asserts surface as facts unioned with the line's stream; retracts
//! hide matching facts in the line's stream before the merge; a
//! cardinality-one replace hides every value the line holds at its
//! `(entity, attribute)` cell, so a read sees only what the commit will
//! leave there. Nothing touches the line's persistent tree.
//!
//! # Hiding scope: the line only
//!
//! Retracts and replaces hide facts in the line, not in the staged
//! layers. So `tx.retract(X).assert(X)` correctly shows `X`: the staged
//! layer holds `X`; the line's `X`, if any, is hidden, but the staged
//! `X` passes through unmodified.
//!
//! # Auto-injected schema metadata
//!
//! `Transaction::query` resolves the operator's identity at
//! `.perform(env)` time and folds in the same schema-metadata overlay
//! that [`Branch::query`](crate::Branch::query) does (see
//! [`QueryLayer::overlay`](crate::QueryLayer::overlay)). So
//! [`Session`](crate::schema::Session) /
//! [`SessionBranch`](crate::schema::SessionBranch) / per-branch
//! [`BranchMetadata`](super::super::metadata::BranchMetadata) are
//! visible mid-transaction exactly the way they are post-commit.
//!
//! # Non-composable
//!
//! [`TransactionQuery`] intentionally has no `.with(...)` / `.join(...)`
//! chain — a transaction's view is the branch plus its own pending
//! changes, not a session you can layer more *fact sources* onto. To
//! compose more sources, commit the transaction first and use
//! [`Branch::query`](crate::Branch::query).
//!
//! The one composition it takes is a deductive rule laid over a single
//! query, [`TransactionQuery::with_rule`]: a rule adds no fact, only a
//! way of reading the facts there are, and it is read beside the
//! transaction for that query, never staged in it.
//!
//! Deductive-rule resolution is built into the shared [`QueryEnv`] this
//! routes through (a durable layer per branch + the overlay as a
//! transient layer), so rules resolve identically whether a concept is
//! queried mid-transaction or after commit — it's part of evaluating a
//! query, not an optional composition.

use dialog_capability::{Capability, Fork, Provider};
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::DialogCorpusError;
use dialog_corpus::tree::CorpusNode;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Put};
use dialog_effects::authority::{Identify, Operator};
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::Resolve;
use dialog_query::query::{Application, Output};
use dialog_search_tree::nodes;

use super::succession::{name_retracted, settle_repeated};
use crate::channel_layer;
use crate::repository::branch::session::{
    Capabilities, CollectionKeys, Composite, Erased, KeysRequest, QueryEnv, refuse_laid,
    refused_laid, shared_metadata,
};
use crate::repository::ephemeral::Moment;
use crate::repository::source::View;
use crate::{Answered, CommitError, Ephemeral, RemoteSite, Report, Staged};
use dialog_corpus::{Changes, Statement as _};
use dialog_query::DeductiveRule;
use std::slice::from_ref;

#[cfg(test)]
use crate::layer::Order;
#[cfg(test)]
use crate::repository::branch::session::rows_in_order;
#[cfg(test)]
use dialog_corpus::selector::Constrained;
#[cfg(test)]
use dialog_corpus::{Fact, Selector};

/// A non-composable query handle returned by
/// [`Transaction::query`](crate::repository::branch::Transaction::query)
/// and [`SnapshotTransaction::query`](crate::SnapshotTransaction::query).
///
/// Holds the transaction's staged layers as they stand (shared, so
/// taking them copies nothing, and later writes to the transaction do
/// not reach them) plus the line (branch or snapshot) it runs on, at
/// the revision the transaction pinned when it opened. The transaction
/// itself remains open and committable.
///
/// See module docs for tombstone semantics.
pub struct TransactionQuery<'a> {
    view: View<'a>,
    layers: Vec<Staged>,
    /// The deductive rules laid over this one query
    /// ([`with_rule`](Self::with_rule)): read beside the transaction,
    /// never staged in it.
    rules: Changes,
    /// The layers a transaction through a session reads beside its
    /// line, with the guide that leads the read; `None` for a transaction
    /// on the line alone.
    composite: Option<Composite>,
}

impl<'a> TransactionQuery<'a> {
    pub(crate) fn new(view: View<'a>, layers: Vec<Staged>) -> Self {
        Self {
            view,
            layers,
            rules: Changes::new(),
            composite: None,
        }
    }

    /// Read `composite`, a session's layers, instead of the line alone.
    pub(crate) fn over(mut self, composite: Composite) -> Self {
        self.composite = Some(composite);
        self
    }

    /// Lay `rule` over this query alone: what it derives from the
    /// transaction's view, staged claims and stored ones, is read as a
    /// rule on the branch is, and nothing of it is staged in the
    /// transaction or written by its commit. Each call of
    /// [`Transaction::query`](crate::repository::branch::Transaction::query)
    /// starts with no rule laid over it, so one query's rules are never
    /// another's.
    ///
    /// The one composition a transaction's view takes. It stays closed to
    /// more fact sources, since what it reads is the branch and the
    /// transaction's own writes and nothing else; a rule adds no fact,
    /// only a way of reading the facts there are. It is for a read that
    /// needs a rule of its own, a query of several premises, made in the
    /// middle of a transaction, as [`QueryLayer::with`](crate::QueryLayer::with)
    /// lays one over a branch.
    pub fn with_rule(mut self, rule: DeductiveRule) -> Self {
        rule.assert(&mut self.rules);
        self
    }

    /// Stage a query against this transaction's view. Call
    /// [`perform`](TransactionSelectQuery::perform) to execute.
    pub fn select<Q: Application>(self, query: Q) -> TransactionSelectQuery<'a, Q> {
        TransactionSelectQuery {
            view: self.view,
            layers: self.layers,
            rules: self.rules,
            composite: self.composite,
            query,
        }
    }
}

impl<'a> TransactionQuery<'a> {
    /// Stage a read of the greatest keys of one collection against this
    /// transaction's view: the line, the branch's session overlay, and the
    /// transaction's staged writes, as
    /// [`QueryLayer::keys`](crate::QueryLayer::keys) reads a layer. A cell a
    /// staged choosing write settles is settled before the read, as for a
    /// select. Call [`perform`](TransactionKeysQuery::perform) to execute.
    pub fn keys(
        self,
        of: dialog_corpus::Entity,
        domain: dialog_corpus::Symbol,
        keyed: dialog_query::Keyed,
        below: Option<dialog_corpus::Name>,
        count: usize,
    ) -> TransactionKeysQuery<'a> {
        TransactionKeysQuery {
            view: self.view,
            layers: self.layers,
            rules: self.rules,
            composite: self.composite,
            request: KeysRequest::new(of, domain, keyed, below, count),
        }
    }

    /// The environment a read of this transaction runs in, as
    /// [`TransactionSelectQuery::perform`] builds it, without a report.
    async fn env<'e, Env>(
        view: View<'e>,
        layers: Vec<Staged>,
        rules: Changes,
        composite: Option<Composite>,
        operator: &Capability<Operator>,
        env: &'e Env,
    ) -> Result<QueryEnv<'e>, DialogCorpusError>
    where
        Env: Capabilities + 'static,
    {
        let metadata = shared_metadata(from_ref(&view), operator);
        let overlay = if rules.is_empty() {
            metadata
        } else {
            let mut overlay = rules;
            metadata.export().assert(&mut overlay);
            Ephemeral::holding(overlay)
        };
        let mut composite = composite.unwrap_or_else(|| Composite::of(view.into_source()));
        let layers = settled(layers, &mut composite, &overlay, env).await?;
        Ok(QueryEnv::over(composite, overlay, env).with_layers(layers))
    }

    /// The rows `selector` reads in this transaction's view, in `order`.
    #[cfg(test)]
    pub(crate) async fn rows_in<Env>(
        self,
        selector: Selector<Constrained>,
        order: Order,
        env: &'a Env,
    ) -> Result<Vec<Fact>, DialogCorpusError>
    where
        Env: Capabilities + Provider<Identify> + 'static,
    {
        let operator = Identify
            .perform(env)
            .await
            .map_err(|e| DialogCorpusError::Storage(format!("identify: {e}")))?;
        let query_env = Self::env(
            self.view,
            self.layers,
            self.rules,
            self.composite,
            &operator,
            env,
        )
        .await?;
        rows_in_order(&query_env, selector, order).await
    }
}

/// `layers`, a transaction's writes, with each retraction as the commit
/// makes it, one of each fact it takes (see [`name_retracted`]), and each
/// write that repeats what a memory layer holds settled as the commit settles
/// it (see [`settle_repeated`]). A share is then read as the layer of
/// `composite` it lands in with the share applied, where it holds that layer.
/// Nothing is read where no write is either.
async fn settled(
    layers: Vec<Staged>,
    composite: &mut Composite,
    overlay: &Ephemeral,
    env: &Erased<'_>,
) -> Result<Vec<Staged>, DialogCorpusError> {
    let through = |layer: &Staged| !layer.cells_retracted_through().is_empty();
    let elects = |layer: &Staged| {
        layer.has_successions() && layer.layer().is_some_and(|layer| *layer != channel_layer())
    };
    if !layers.iter().any(|layer| through(layer) || elects(layer)) {
        return Ok(layers);
    }
    let failed = |error: CommitError| DialogCorpusError::Storage(error.to_string());
    let mut read = Vec::with_capacity(layers.len());
    for mut staged in layers {
        if !through(&staged) && !elects(&staged) {
            read.push(staged);
            continue;
        }
        let Some(layer) = staged.layer().cloned() else {
            Box::pin(name_retracted(
                composite,
                overlay,
                &mut staged,
                &mut [],
                env,
            ))
            .await
            .map_err(failed)?;
            read.push(staged);
            continue;
        };
        let mut shares = [(layer, staged.export())];
        let mut none = Staged::default();
        Box::pin(name_retracted(
            composite,
            overlay,
            &mut none,
            &mut shares,
            env,
        ))
        .await
        .map_err(failed)?;
        let [(layer, mut share)] = shares;
        if composite.is_memory(&layer) {
            Box::pin(settle_repeated(composite, overlay, &layer, &mut share, env))
                .await
                .map_err(failed)?;
        }
        if !composite.absorb(&layer, &share, Moment::PENDING) {
            read.push(Staged::from(share).in_layer(layer));
        }
    }
    Ok(read)
}

/// A read of the greatest keys of a collection on a [`TransactionQuery`].
/// Created by [`TransactionQuery::keys`].
pub struct TransactionKeysQuery<'a> {
    view: View<'a>,
    layers: Vec<Staged>,
    rules: Changes,
    composite: Option<Composite>,
    request: Result<KeysRequest, DialogCorpusError>,
}

impl<'a> TransactionKeysQuery<'a> {
    /// Execute the read. A `below` whose kind is not the collection's fails
    /// with [`DialogCorpusError::InvalidRelation`].
    pub async fn perform<Env>(self, env: &'a Env) -> Result<CollectionKeys, DialogCorpusError>
    where
        Env: Provider<BlobRead>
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
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let TransactionKeysQuery {
            view,
            layers,
            rules,
            composite,
            request,
        } = self;
        let request = request?;
        let operator = Identify
            .perform(env)
            .await
            .map_err(|e| DialogCorpusError::Storage(format!("identify: {e}")))?;
        let query_env =
            TransactionQuery::env(view, layers, rules, composite, &operator, env).await?;
        let Some(selector) = request.selector() else {
            return Ok(CollectionKeys::none());
        };
        let rows = query_env.select_reverse::<Env>(selector).await?;
        request.take(rows).await
    }
}

/// A staged query on a [`TransactionQuery`].
pub struct TransactionSelectQuery<'a, Q> {
    view: View<'a>,
    layers: Vec<Staged>,
    rules: Changes,
    composite: Option<Composite>,
    query: Q,
}

impl<'a, Q: Application> TransactionSelectQuery<'a, Q> {
    /// Execute the query, returning a stream of results.
    ///
    /// Mirrors [`SelectQuery::perform`](crate::SelectQuery::perform):
    /// resolves the operator's identity via [`Identify`], takes the
    /// auto-injected schema metadata through
    /// [`QueryLayer::overlay`](crate::QueryLayer::overlay), and unions
    /// the line's stream (filtered by what the staged layers hide) with
    /// the metadata and the layers. The metadata is what keeps
    /// `Session` / `SessionBranch` / `BranchMetadata` visible
    /// mid-transaction. The rows come with the [`Report`] of what the
    /// query left out, readable at any point.
    #[inline(always)]
    pub fn perform<Env>(self, env: &'a Env) -> Answered<impl Output<Q::Conclusion> + 'a>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let TransactionSelectQuery {
            view,
            layers,
            rules,
            composite,
            query,
        } = self;
        let report = Report::default();
        let reporting = report.clone();
        let finishing = report.finishing();
        Answered::new(
            async_stream::try_stream! {
                // Held until the body ends, by its last row or an error:
                // then the report is done.
                let _finishing = finishing;
                let operator = Identify
                    .perform(env)
                    .await
                    .map_err(|e| DialogCorpusError::InvalidSignature(format!("identify: {e}")))?;

                // The same schema-injected metadata Branch::query() folds
                // in (Session, SessionBranch, per-branch BranchMetadata),
                // shared rather than rebuilt, beside the transaction's
                // staged layers.
                let metadata = shared_metadata(from_ref(&view), &operator);
                let laid = !rules.is_empty();
                // The rules laid over this query join the metadata in the
                // query's own overlay, as a branch query's do: read beside
                // the transaction's layers, never staged in them.
                let overlay = if rules.is_empty() {
                    metadata
                } else {
                    let mut overlay = rules;
                    metadata.export().assert(&mut overlay);
                    Ephemeral::holding(overlay)
                };

                if laid && let Some(refused) = refused_laid(&overlay, Some(view.rule_cache())) {
                    let line = vec![view.to_source()];
                    Err(Box::pin(refuse_laid(refused, overlay.clone(), line, env)).await)?;
                }

                // A transaction query is just a single-line `QueryEnv`.
                // Constructing the *same* env type the branch-session path
                // uses is what guarantees identical behavior — fact reads,
                // tombstones, schema metadata, and deductive-rule
                // resolution all share one implementation.
                let mut composite = composite.unwrap_or_else(|| Composite::of(view.into_source()));
                let layers = settled(layers, &mut composite, &overlay, env).await?;
                let sources = composite.sources.clone();
                let query_env =
                    QueryEnv::reporting(composite, overlay, env, reporting).with_layers(layers);
                let results = Box::pin(query.perform(&query_env));
                // Mid-transaction queries drive the ambient preload queue
                // like any other evaluation (see `crate::repository::fetch`).
                let queue = Provider::<dialog_corpus::Speculation>::execute(env, ()).await;
                let driven = crate::repository::fetch::Driven::new(results, sources, env, queue, query_env.ahead());
                for await result in driven {
                    yield result?;
                }
                query_env.settle_left_out().await;
            },
            report,
        )
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::test_repo;
    use crate::schema;
    use crate::schema::DidExt as _;
    use dialog_corpus::Entity;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_peer::{Peer, Session};
    use dialog_query::query::Output;
    use dialog_query::rule::DeductiveRuleDescriptor;
    use dialog_query::{Concept, ConceptDescriptor, Query, Term, the};
    use dialog_storage::provider::storage::VolatileSpace;

    mod people {

        /// `test/name` attribute used by the Person concept tests.
        #[derive(dialog_query::Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("test")]
        pub struct Name(
            /// The person's name string.
            pub String,
        );
    }

    /// A simple concept used to exercise transaction-query semantics.
    #[derive(Concept, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Person {
        /// The person entity.
        pub this: Entity,
        /// Their `test/name` attribute.
        pub name: people::Name,
    }

    /// `Transaction::integrate` replays an externally built [`Changes`]
    /// batch as if its instructions had been issued on the transaction
    /// directly: asserts surface, retracts tombstone, and the branch
    /// itself stays untouched until commit. This is the only pin on the
    /// integrate replay mapping (Assert/Replace -> associate, Retract ->
    /// dissociate); it died with the old transaction_query module and is
    /// ported back.
    #[dialog_common::test]
    async fn it_integrates_external_changes_into_branch_transaction() -> anyhow::Result<()> {
        use dialog_corpus::Changes;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;

        // Seed the branch with Alice; Bob will be added via integrate.
        branch
            .transaction()
            .assert(Person {
                this: alice.clone(),
                name: people::Name("Alice".into()),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Build an external Changes that adds Bob and retracts Alice's
        // name. This batch could have come from any source — a separate
        // builder, a reactor accumulator, etc.
        let mut external = Changes::new();
        external.assert(Person {
            this: bob.clone(),
            name: people::Name("Bob".into()),
        });
        external.retract(the!("test/name").of(alice.clone()).is("Alice".to_string()));

        // Integrate into a transaction and observe through tx.query().
        let tx = branch.transaction().integrate(external);

        let mut names: Vec<String> = tx
            .query()
            .select(Query::<Person> {
                this: Term::var("this"),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|p| p.name.0)
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec!["Bob".to_string()],
            "integrated changes must surface Bob (assert) and tombstone \
             Alice (retract); got {names:?}"
        );

        // The branch itself remains untouched until commit.
        let mut committed: Vec<String> = branch
            .query()
            .select(Query::<Person> {
                this: Term::var("this"),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|p| p.name.0)
            .collect();
        committed.sort();
        assert_eq!(
            committed,
            vec!["Alice".to_string()],
            "integrate must not mutate the branch before commit"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_surfaces_pending_asserts_through_transaction_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        let tx = branch.transaction().assert(Person {
            this: alice.clone(),
            name: people::Name("Alice".into()),
        });

        let results: Vec<Person> = tx
            .query()
            .select(Query::<Person> {
                this: alice.clone().into(),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].this, alice);
        assert_eq!(results[0].name.0, "Alice");
        Ok(())
    }

    #[dialog_common::test]
    async fn it_tombstones_pending_retracts_through_transaction_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        branch
            .transaction()
            .assert(Person {
                this: alice.clone(),
                name: people::Name("Alice".into()),
            })
            .assert(Person {
                this: bob.clone(),
                name: people::Name("Bob".into()),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let tx = branch
            .transaction()
            .retract(the!("test/name").of(alice.clone()).is("Alice".to_string()));

        let names: Vec<String> = tx
            .query()
            .select(Query::<Person> {
                this: Term::var("this"),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|p| p.name.0)
            .collect();
        assert_eq!(names, vec!["Bob".to_string()]);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_keeps_value_when_retract_is_followed_by_assert() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(Person {
                this: alice.clone(),
                name: people::Name("Alice".into()),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let stmt = the!("test/name").of(alice.clone()).is("Alice".to_string());
        let tx = branch.transaction().retract(stmt.clone()).assert(stmt);

        let names: Vec<String> = tx
            .query()
            .select(Query::<Person> {
                this: Term::var("this"),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|p| p.name.0)
            .collect();
        assert_eq!(names, vec!["Alice".to_string()]);
        Ok(())
    }

    /// A cardinality-one replace reads as the commit will leave the
    /// cell: the new value alone, not the value the branch holds.
    #[dialog_common::test]
    async fn it_reads_a_replaced_value_alone() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(Person {
                this: alice.clone(),
                name: people::Name("Alice".into()),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let tx = branch.transaction().assert(Person {
            this: alice.clone(),
            name: people::Name("Alicia".into()),
        });

        let names: Vec<String> = tx
            .query()
            .select(Query::<Person> {
                this: Term::var("this"),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|p| p.name.0)
            .collect();
        assert_eq!(names, vec!["Alicia".to_string()]);

        // And the commit leaves exactly what the read showed.
        tx.commit().publish().perform(&operator).await?;
        let committed: Vec<String> = branch
            .query()
            .select(Query::<Person> {
                this: Term::var("this"),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|p| p.name.0)
            .collect();
        assert_eq!(committed, names);
        Ok(())
    }

    /// A rule deriving `conclusion` from each `test/name`, read under
    /// cardinality one.
    fn naming(conclusion: &str) -> anyhow::Result<dialog_query::DeductiveRule> {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "name": { "the": conclusion, "as": "text:" } } },
            "when": [{
                "assert": { "with": { "name": {
                    "the": "test/name", "as": "text:", "cardinality": "one"
                } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "name": { "?": { "name": "name" } }
                }
            }]
        }))?;
        Ok(descriptor.compile()?)
    }

    /// The names `rule`'s conclusion holds, read through `query`, sorted.
    async fn derived(
        query: super::TransactionQuery<'_>,
        rule: &dialog_query::DeductiveRule,
        operator: &Peer<VolatileSpace, Session>,
    ) -> anyhow::Result<Vec<String>> {
        let mut terms = dialog_query::Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let rows = query
            .select(dialog_query::ConceptQuery {
                predicate: rule.conclusion().clone(),
                terms,
            })
            .perform(operator)
            .try_vec()
            .await?;
        let mut names = rows
            .iter()
            .map(|row| {
                match row
                    .source()
                    .lookup(&Term::<dialog_query::Any>::var("name"))
                    .and_then(|binding| binding.content())?
                {
                    dialog_corpus::Value::String(name) => Ok(name),
                    other => anyhow::bail!("a name that is no text: {other:?}"),
                }
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        names.sort();
        Ok(names)
    }

    /// A rule laid over one query of a transaction reads through the
    /// transaction's view: the claims the branch holds and the ones the
    /// transaction stages, a staged cardinality-one replace as the
    /// commit will leave the cell.
    #[dialog_common::test]
    async fn it_reads_staged_and_stored_claims_through_a_rule_laid_over_a_query()
    -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let carol: Entity = "id:carol".parse()?;
        branch
            .transaction()
            .assert(Person {
                this: alice.clone(),
                name: people::Name("Alice".into()),
            })
            .assert(Person {
                this: carol.clone(),
                name: people::Name("Carol".into()),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let rule = naming("test/employee")?;
        let tx = branch
            .transaction()
            .assert(Person {
                this: bob.clone(),
                name: people::Name("Bob".into()),
            })
            .assert(Person {
                this: carol.clone(),
                name: people::Name("Caroline".into()),
            });
        assert_eq!(
            derived(tx.query().with_rule(rule.clone()), &rule, &operator).await?,
            vec!["Alice", "Bob", "Caroline"],
        );
        Ok(())
    }

    /// A rule laid over a query is never staged: the commit writes the
    /// transaction's own claims and no rule, and a query of the branch
    /// after it derives nothing through the rule. Another query of the
    /// same transaction does not read a rule laid over the first.
    #[dialog_common::test]
    async fn it_keeps_a_rule_laid_over_a_query_to_that_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let bob: Entity = "id:bob".parse()?;
        let employee = naming("test/employee")?;
        let contractor = naming("test/contractor")?;
        let tx = branch.transaction().assert(Person {
            this: bob.clone(),
            name: people::Name("Bob".into()),
        });

        assert_eq!(
            derived(tx.query().with_rule(employee.clone()), &employee, &operator).await?,
            vec!["Bob"],
        );
        assert_eq!(
            derived(
                tx.query().with_rule(contractor.clone()),
                &contractor,
                &operator
            )
            .await?,
            vec!["Bob"],
        );
        // Each query reads its own rule alone.
        assert_eq!(
            derived(
                tx.query().with_rule(employee.clone()),
                &contractor,
                &operator
            )
            .await?,
            Vec::<String>::new(),
        );
        assert_eq!(
            derived(tx.query(), &employee, &operator).await?,
            Vec::<String>::new(),
        );

        tx.commit().publish().perform(&operator).await?;
        let rules: Vec<dialog_corpus::Fact> = futures_util::TryStreamExt::try_collect(
            branch
                .claims()
                .select(dialog_corpus::Selector::new().the("dialog.rule/source".parse()?))
                .to_owned()
                .perform(&operator)
                .await?,
        )
        .await?;
        assert!(rules.is_empty(), "no rule was written: {rules:?}");
        assert_eq!(
            derived(branch.transaction().query(), &employee, &operator).await?,
            Vec::<String>::new(),
        );
        let names: Vec<String> = branch
            .query()
            .select(Query::<Person> {
                this: Term::var("this"),
                name: Term::var("name"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|person| person.name.0)
            .collect();
        assert_eq!(names, vec!["Bob".to_string()]);
        Ok(())
    }

    /// `Transaction::query()` must surface the same auto-injected
    /// session metadata that `Branch::query()` does. The txn view is
    /// "branch + pending changes" — schema-shaped facts the branch
    /// auto-materializes (`Session`, `SessionBranch`, …) must pass
    /// through unchanged, even when the transaction is empty.
    ///
    /// Counterpart to `repository::tests::it_auto_includes_session_facts`.
    #[dialog_common::test]
    async fn it_auto_includes_session_facts_in_transaction_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let from_branch: Vec<schema::Session> = branch
            .query()
            .select(Query::<schema::Session> {
                this: schema::Session::entity().into(),
                profile: Term::var("profile"),
                operator: Term::var("operator"),
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(from_branch.len(), 1, "Branch::query() must see the Session");

        let from_txn: Vec<schema::Session> = branch
            .transaction()
            .query()
            .select(Query::<schema::Session> {
                this: schema::Session::entity().into(),
                profile: Term::var("profile"),
                operator: Term::var("operator"),
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            from_txn, from_branch,
            "Transaction::query() must see the same Session row as Branch::query()"
        );
        assert_eq!(from_txn[0].profile.0, profile.did().this());
        Ok(())
    }

    /// The schema-metadata overlay used by `Transaction::query()`
    /// must stay isolated to the query path: it must never leak into
    /// the transaction's committable `Changes`. So a transaction that
    /// only queries (no `.assert` / `.retract`) and then commits must
    /// land zero metadata facts on the branch tree.
    #[dialog_common::test]
    async fn it_does_not_leak_session_metadata_into_commits() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Run a query that sees Session via the txn-query overlay,
        // then commit the (otherwise empty) transaction.
        let tx = branch.transaction();
        let seen: Vec<schema::Session> = tx
            .query()
            .select(Query::<schema::Session> {
                this: schema::Session::entity().into(),
                profile: Term::var("profile"),
                operator: Term::var("operator"),
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(seen.len(), 1, "txn-query must see Session");
        tx.commit().publish().perform(&operator).await?;

        // After commit, the branch tree must not contain any
        // `dialog.session/*` facts — those are auto-materialized at
        // query time, not persisted. Confirm by raw attribute lookup
        // through the branch's underlying claim stream.
        use dialog_query::AttributeQuery;
        use dialog_query::attribute::Relation;
        let profile_facts: Vec<dialog_query::Claim> = branch
            .query()
            .select(AttributeQuery::from(
                Term::<Relation>::from(the!("dialog.session/profile"))
                    .of(Term::<Entity>::var("e"))
                    .is(Term::<Entity>::var("v")),
            ))
            .perform(&operator)
            .try_vec()
            .await?;
        // `branch.query()` re-injects metadata at query time, so this
        // returns one row — but it's coming from the *overlay*, not
        // the persisted tree. Persisted metadata would mean two rows
        // (one from tree, one from overlay) post commit, since the
        // overlay isn't deduplicated against the tree.
        assert_eq!(
            profile_facts.len(),
            1,
            "metadata must come from the query-time overlay only, \
             not be persisted into the branch tree on commit; \
             saw {profile_facts:?}"
        );
        Ok(())
    }

    /// `dialog.session/branch` is cardinality-many and one row per
    /// branch in scope is asserted by the metadata pass. The
    /// transaction-query path must reproduce the full set.
    ///
    /// Counterpart to
    /// `repository::tests::it_auto_includes_session_branch_attribute_per_branch_in_scope`.
    #[dialog_common::test]
    async fn it_auto_includes_session_branch_in_transaction_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let main = repo.branch("main").open().perform(&operator).await?;

        let origin = schema::Replica::new(profile.did(), main.of().clone());
        let main_branch = schema::Branch::new(&origin, "main");

        let session_entity = schema::Session::entity();
        let rows: Vec<schema::SessionBranch> = main
            .transaction()
            .query()
            .select(Query::<schema::SessionBranch> {
                this: session_entity.into(),
                branch: Term::var("branch"),
            })
            .perform(&operator)
            .try_vec()
            .await?;
        let got: Vec<Entity> = rows.into_iter().map(|r| r.branch.0).collect();
        assert_eq!(
            got,
            vec![main_branch.this],
            "Transaction::query() must see the SessionBranch row for every in-scope branch"
        );
        Ok(())
    }
    /// The transaction view resolves the built-in derived concepts —
    /// including the recursive ancestry closure — exactly like a
    /// branch query, because both run on the same single-branch
    /// [`QueryEnv`](crate::repository::branch::session::QueryEnv).
    #[dialog_common::test]
    async fn it_resolves_derived_revision_concepts_in_a_transaction() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut revisions = Vec::new();
        for name in ["Alice", "Bob", "Carol"] {
            branch
                .transaction()
                .assert(the!("user/name").of(Entity::new()?).is(name.to_string()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            revisions.push(branch.revision().expect("branch has a revision"));
        }
        let [first, second, third] = &revisions[..] else {
            unreachable!("three commits were made");
        };

        // An open, uncommitted transaction with its own pending write.
        let tx = branch
            .transaction()
            .assert(the!("user/name").of(Entity::new()?).is("Dave".to_string()));

        // The DAG edge projects from the tx view...
        let edges: Vec<schema::RevisionParent> = tx
            .query()
            .select(Query::<schema::RevisionParent> {
                this: third.entity().into(),
                parent: Term::var("parent"),
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].parent.0, second.entity());

        // ... and so does the recursive closure: the fixpoint runs
        // through the transaction environment.
        let mut reachable: Vec<Entity> = tx
            .query()
            .select(Query::<schema::RevisionAncestor> {
                this: third.entity().into(),
                ancestor: Term::var("ancestor"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|row| row.ancestor.0)
            .collect();
        reachable.sort();
        let mut expected = vec![first.entity(), second.entity()];
        expected.sort();
        assert_eq!(reachable, expected, "the head reaches both priors");

        Ok(())
    }

    /// A rule whose `dialog.rule/*` facts are pending in the transaction
    /// resolves as a transient overlay rule: the uncommitted view
    /// derives through it without the rule (or the data) ever being
    /// committed.
    #[dialog_common::test]
    async fn it_resolves_rules_pending_in_the_transaction() -> anyhow::Result<()> {
        use dialog_query::rule::DeductiveRuleDescriptor;
        use dialog_query::{ConceptQuery, Parameters};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // employee(this, name) :- person-name(this, name)
        let rule = {
            let json = serde_json::json!({
                "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
                "when": [{
                    "assert": { "with": { "name": { "the": "org/person-name", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "name": { "?": { "name": "name" } }
                    }
                }]
            });
            let descriptor: DeductiveRuleDescriptor =
                serde_json::from_value(json).expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        };
        let employee = rule.conclusion().clone();

        let alice: Entity = "id:alice".parse()?;
        let tx = branch.transaction().assert(&rule).assert(
            the!("org/person-name")
                .of(alice.clone())
                .is("Alice".to_string()),
        );

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let rows = tx
            .query()
            .select(ConceptQuery {
                predicate: employee,
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(rows.len(), 1, "the pending rule derives the pending fact");
        assert_eq!(*rows[0].entity(), alice);

        Ok(())
    }

    /// An uncommitted rule staged on a transaction derives a relation
    /// another staged rule folds with `max`: the pending view reads the
    /// pending candidates without the rules or the data being
    /// committed.
    #[dialog_common::test]
    async fn it_elects_over_a_derived_relation_pending_in_the_transaction() -> anyhow::Result<()> {
        use dialog_query::rule::DeductiveRuleDescriptor;
        use dialog_query::{ConceptQuery, Parameters};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // dept-salary(dept, salary) :- dept(employee, dept), salary(employee, salary)
        let rule = {
            let json = serde_json::json!({
                "deduce": { "with": {
                    "salary": { "the": "org/dept-salary", "as": "natural:", "cardinality": "many" }
                }},
                "when": [{
                    "assert": { "with": {
                        "dept": { "the": "org/dept", "as": "entity:" },
                        "salary": { "the": "org/salary", "as": "natural:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "employee" } },
                        "dept": { "?": { "name": "this" } },
                        "salary": { "?": { "name": "salary" } }
                    }
                }]
            });
            let descriptor: DeductiveRuleDescriptor =
                serde_json::from_value(json).expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        };
        // The department's highest salary: a field picking `max`
        // over the relation the rule derives.
        let dept_top: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "top": { "the": "org/dept-salary", "as": "natural:", "pick": "max" }
        }}))?;

        let dept: Entity = "id:dept-a".parse()?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let tx = branch
            .transaction()
            .assert(&rule)
            .assert(the!("org/dept").of(alice.clone()).is(dept.clone()))
            .assert(the!("org/salary").of(alice.clone()).is(3u32))
            .assert(the!("org/dept").of(bob.clone()).is(dept.clone()))
            .assert(the!("org/salary").of(bob.clone()).is(4u32));

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("dept"));
        terms.insert("top".into(), Term::var("top"));
        let rows = tx
            .query()
            .select(ConceptQuery {
                predicate: dept_top,
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            rows.len(),
            1,
            "the pick chooses among the pending rule's candidates"
        );
        assert_eq!(*rows[0].entity(), dept);
        assert_eq!(rows[0].get::<u64>("top")?, 4);

        Ok(())
    }

    /// A committed rule matching a text constant still derives from the
    /// text it was written to match, whether or not the text is shaped
    /// like a URI. The rule is read back from the branch, and its
    /// constant with it.
    #[dialog_common::test]
    async fn it_derives_through_a_committed_rule_matching_uri_shaped_text() -> anyhow::Result<()> {
        use dialog_corpus::Value;
        use dialog_query::rule::DeductiveRuleDescriptor;
        use dialog_query::{ConceptQuery, Parameters, Proposition};

        for (domain, url) in [("plain", "home"), ("uri", "https://example.com")] {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;

            // home-title(this, title) :- url(this, <url>), title(this, title)
            let rule = {
                let mut descriptor: DeductiveRuleDescriptor =
                    serde_json::from_value(serde_json::json!({
                        "deduce": { "with": {
                            "title": { "the": format!("{domain}/home-title"), "as": "text:" }
                        } },
                        "when": [{
                            "assert": { "with": {
                                "url": { "the": format!("{domain}/url"), "as": "text:" },
                                "title": { "the": format!("{domain}/title"), "as": "text:" }
                            } },
                            "where": {
                                "this": { "?": { "name": "this" } },
                                "url": "placeholder",
                                "title": { "?": { "name": "title" } }
                            }
                        }]
                    }))?;
                let Some(Proposition::Concept(query)) = descriptor.when.first_mut() else {
                    panic!("a concept premise");
                };
                query
                    .terms
                    .insert("url".into(), Term::Constant(Value::String(url.into())));
                descriptor.compile().expect("rule compiles")
            };
            let home = rule.conclusion().clone();

            let page: Entity = "id:page".parse()?;
            let relation = |name: &str| -> anyhow::Result<dialog_query::Relation> {
                Ok(format!("{domain}/{name}").parse()?)
            };
            branch
                .transaction()
                .assert(&rule)
                .assert(relation("url")?.of(page.clone()).is(url.to_string()))
                .assert(relation("title")?.of(page.clone()).is("Home".to_string()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;

            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("title".into(), Term::var("title"));
            let rows = branch
                .transaction()
                .query()
                .select(ConceptQuery {
                    predicate: home,
                    terms,
                })
                .perform(&operator)
                .try_vec()
                .await?;
            assert_eq!(
                rows.len(),
                1,
                "the page whose url is the text {url:?} derives"
            );
        }

        Ok(())
    }

    /// A selection whose constant was written bare, as JSON writes one,
    /// reads it as the type the field declares: the text `home:` under a
    /// `text:` field matches the text claim, where read by its spelling
    /// it would be an entity and match nothing. The same conformance
    /// that rule compilation applies to a premise's constants applies to
    /// a query's. Text shaped like a URL is not covered: read as an
    /// entity first, it comes back with the URL's normalization
    /// (`https://example.com/`), which only a reader that takes a bare
    /// string as text fixes.
    #[dialog_common::test]
    async fn it_selects_by_a_bare_constant_under_the_fields_type() -> anyhow::Result<()> {
        use dialog_query::ConceptQuery;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let url: dialog_query::Relation = "page/url".parse()?;
        for (page, text) in [("id:home", "home:"), ("id:open", "case:open")] {
            let page: Entity = page.parse()?;
            branch
                .transaction()
                .assert(url.clone().of(page).is(text.to_string()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        branch.refresh(&operator).await?;

        for (text, expected) in [("home:", "id:home"), ("case:open", "id:open")] {
            let query: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": { "with": { "url": { "the": "page/url", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "url": text }
            }))?;
            let rows = branch
                .transaction()
                .query()
                .select(query)
                .perform(&operator)
                .try_vec()
                .await?;
            let found: Vec<Entity> = rows
                .iter()
                .map(|row| row.get::<Entity>("this"))
                .collect::<Result<_, _>>()?;
            assert_eq!(
                found,
                vec![expected.parse::<Entity>()?],
                "the page whose url is {text:?}"
            );
        }
        Ok(())
    }
}
