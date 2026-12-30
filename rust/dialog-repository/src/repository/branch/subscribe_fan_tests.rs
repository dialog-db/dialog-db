//! A live query of a relation that a rule derives by reading other entities
//! takes a few round trips to follow a change that reaches many of them, and
//! not one for each block it reads, pinned as tests.
//!
//! The label of a document is the title of the one it links to. A changed
//! title is looked up from the other side: who links to it, and what each of
//! those documents links to now. What is read of one document waits for
//! nothing that is read of another, so on a replica that holds none of it the
//! reads go out together, as many at once as any query looks ahead.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_common::{Blake3Hash, ConditionalSync};
use dialog_corpus::Entity;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::{Application, PremiseQuery};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, Cardinality, ConceptDescriptor, Conclusion, DeductiveRule, Parameters,
    Relation, Term, the,
};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};

use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many documents there are, each with a title and a link.
const DOCUMENTS: usize = 2_000;

/// How many links change at once in [`Change::Links`].
const CHANGED: usize = 20;

/// What changes between two polls.
#[derive(Clone, Copy, Debug)]
enum Change {
    /// The title of one document that many link to.
    Title,
    /// The links of [`CHANGED`] documents, whose facts lie far apart.
    Links,
    /// The titles of every document that others link to.
    Titles,
}

impl Change {
    /// How many documents are linked to, each by as many as any other.
    fn targets(self) -> usize {
        match self {
            Self::Title | Self::Links => 10,
            Self::Titles => 200,
        }
    }

    /// The most round trips the poll after it takes: what changed, whom it
    /// reaches, and what is read of those. Many changes are many facts to
    /// find in the tree, and many places to look for who links to them.
    fn trips(self) -> usize {
        match self {
            Self::Title | Self::Links => 3,
            Self::Titles => 6,
        }
    }
}

/// The one `the` of an entity, as a concept's fields.
fn one(the: &str) -> Json {
    json!({ "with": { "value": { "the": the, "cardinality": "one" } } })
}

/// `row/label` is the `row/title` of what `row/link` names.
fn labels() -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, this: &str, value: &str| {
        let terms = json!({ "this": var(this), "value": var(value) });
        json!({ "assert": one(the), "where": terms })
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": one("row/label"),
        "when": [read("row/link", "this", "to"), read("row/title", "to", "value")]
    }))?;
    Ok(rule.compile()?)
}

/// Every label, as an attribute query.
fn relation() -> Result<AttributeQuery> {
    Ok(AttributeQuery::new(
        Term::from("row/label".parse::<Relation>()?),
        Term::<Entity>::var("this"),
        Term::<Any>::var("value"),
        Term::blank(),
        Some(Cardinality::One),
    ))
}

/// Every label, as a concept.
fn concept() -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(one("row/label"))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// Every label, as a `select` of one premise.
fn select() -> Result<PremiseQuery> {
    let query = PremiseQuery::new(vec![relation()?.into()], ["this", "value"])?;
    Ok(query.this("this")?)
}

fn document(nth: usize) -> Result<Entity> {
    Ok(format!("doc:{nth:04}").parse()?)
}

/// Poll `query` on a replica that holds nothing else, before and after
/// `change`, with the reads answered in `order`. The poll after it reports the
/// rows that moved, in no more than [`Change::trips`] round trips.
async fn follows<Q>(query: Q, change: Change, order: Order) -> Result<()>
where
    Q: Application + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    let seed = Seed::new(2593);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("live-fan"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("live-fan"));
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
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    let title = |of: Entity, is: String| the!("row/title").of(of).is(is);
    let mut filled = upstream.transaction().assert(labels()?);
    for nth in 0..DOCUMENTS {
        let to = document(nth % change.targets())?;
        filled = filled
            .assert(title(document(nth)?, format!("{change:?} {nth}")))
            .assert(the!("row/link").of(document(nth)?).is(to));
    }
    filled.commit().publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = test_session_with_peer().await;
    let granted = repository
        .access()
        .claim(&repository)
        .delegate(peer.did())
        .perform(&operator)
        .await?;
    peer.access().save(granted).perform(&session).await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    let pull = || branch.pull(Download::MinimalRanges).perform(&env);
    pull().await?.context("the replica adopts the head")?;

    let mut live = branch.subscribe(query);
    let first = live.poll(&env).await?.context("a first poll reads")?;
    assert_eq!(first.asserted.len(), DOCUMENTS);

    let mut changed = upstream.transaction();
    let moved = match change {
        Change::Title => {
            changed = changed.assert(title(document(7)?, "another".into()));
            DOCUMENTS / change.targets()
        }
        Change::Titles => {
            for nth in 0..change.targets() {
                changed = changed.assert(title(document(nth)?, format!("another {nth}")));
            }
            DOCUMENTS
        }
        Change::Links => {
            for nth in 1..=CHANGED {
                let of = document(nth * (DOCUMENTS / CHANGED) - 1)?;
                changed = changed.assert(the!("row/link").of(of).is(document(0)?));
            }
            CHANGED
        }
    };
    changed.commit().publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;
    pull().await?.context("the replica takes the change")?;

    env.reset();
    let earlier = simulation::get_ledger();
    let (polled, trips) = env.rounds(order, live.poll(&env)).await;
    let rows = polled?.map_or(0, |delta| delta.asserted.len());
    assert_eq!(rows, moved, "{change:?}, {order:?}");
    assert!(
        trips.len() <= change.trips(),
        "{change:?}, {order:?}: the blocks of each trip are {trips:?}"
    );
    let blocks = env.fetched();
    assert!(
        blocks.len() > change.trips(),
        "{change:?}: with {} blocks to read, this shows nothing",
        blocks.len()
    );
    // What the remote was asked for, by its own account. It is one for the
    // whole process, so it is asked after these blocks alone, which no other
    // test has.
    let ledger = simulation::get_ledger();
    for block in blocks {
        let key = Blake3Hash::hash(&block).to_string();
        let asked = ledger.record(&key).requests - earlier.record(&key).requests;
        assert_eq!(asked, 1, "{change:?}, {order:?}: a block is asked for once");
    }
    Ok(())
}

/// Each way to ask, in each order the reads may be answered.
async fn follows_each_way(change: Change) -> Result<()> {
    for order in [Order::Together, Order::LastFirst] {
        follows(relation()?, change, order).await?;
        follows(concept()?, change, order).await?;
        follows(select()?, change, order).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_a_title_many_link_to_in_a_few_trips() -> Result<()> {
    follows_each_way(Change::Title).await
}

#[dialog_common::test]
async fn it_follows_many_links_at_once_in_a_few_trips() -> Result<()> {
    follows_each_way(Change::Links).await
}

#[dialog_common::test]
async fn it_follows_many_titles_at_once_in_a_few_trips() -> Result<()> {
    follows_each_way(Change::Titles).await
}
