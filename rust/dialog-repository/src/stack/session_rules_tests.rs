//! A rule written into a stack's own layer, `session:`.
//!
//! Its facts land in the stack's layer and never in the primary's tree,
//! it derives for that stack's queries and subscriptions, and nothing
//! else sees it: not the primary read on its own, not a second stack
//! opened on the branch, and not a second replica that syncs the
//! branch. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, Fact, Relation as CorpusRelation, Selector, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::attribute::{Cardinality, Relation as QueryRelation};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters};
use dialog_query::{Term, the};
use futures_util::TryStreamExt as _;

use crate::QueryLayer;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::rules::source_attr;
use crate::{Branch, Stack, session_layer};

/// The concept a document's label is read by: `doc/label`, one text.
fn labelled() -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": { "label": { "the": "doc/label", "as": "text:", "cardinality": "one" } }
    }))
    .expect("a concept")
}

/// `doc/label` of a document is its `doc/title`.
fn label_rule() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": {
            "with": { "label": { "the": "doc/label", "as": "text:", "cardinality": "one" } }
        },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "label" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The labels `query` reads, as `entity label` text, sorted.
async fn labels<S: PeerSpace>(
    query: QueryLayer<'_>,
    env: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("label".into(), Term::var("label"));
    let rows: Vec<ConceptConclusion> = query
        .select(ConceptQuery {
            predicate: labelled(),
            terms,
        })
        .perform(env)
        .try_vec()
        .await?;
    let mut labels: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let label = row.source().value_of("label")?;
            Some(format!("{} {label:?}", row.entity()))
        })
        .collect();
    labels.sort();
    Ok(labels)
}

/// The rule facts `branch`'s tree holds under `rule`.
async fn committed_rule<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Fact>> {
    let selector: Selector<Constrained> = Selector::new().of(rule.clone()).the(source_attr());
    Ok(branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(env)
        .await?
        .try_collect()
        .await?)
}

/// The rule bodies `stack`'s own layer holds under `rule`.
fn held_rule(stack: &Stack, rule: &Entity) -> Vec<Value> {
    let own = stack
        .layer(&session_layer())
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("every stack holds its own layer");
    own.scan(&Selector::new().of(rule.clone()).the(source_attr()))
        .into_iter()
        .map(|fact| fact.is)
        .collect()
}

/// A rule asserted `.at(session_layer())` through a stack: its body is
/// in the stack's own layer and not in the tree; it derives for the
/// stack's queries and its subscriptions, over facts of the primary;
/// the primary read on its own, and a second stack opened on the
/// branch, derive nothing from it.
async fn session_rule_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let notes: Entity = "doc:notes".parse()?;
    branch
        .transaction()
        .assert(the!("doc/title").of(notes.clone()).is("Notes".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let stack = branch.stack().perform(operator).await?;
    let rule = label_rule()?;
    let identity = rule.this();
    stack
        .transaction()
        .assert(rule.at(session_layer()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;

    assert_eq!(
        held_rule(&stack, &identity).len(),
        1,
        "the rule's body is in the stack's own layer"
    );
    assert!(
        committed_rule(&branch, operator, &identity)
            .await?
            .is_empty(),
        "and not in the primary's tree"
    );

    assert_eq!(
        labels(stack.query(), operator).await?,
        vec![format!("{notes} String(\"Notes\")")],
        "the rule derives for the stack's query, over the primary's facts"
    );
    assert!(
        labels(branch.query(), operator).await?.is_empty(),
        "the primary read on its own does not hold the rule"
    );

    let mut subscription = stack.subscription(ConceptQuery {
        predicate: labelled(),
        terms: {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("label".into(), Term::var("label"));
            terms
        },
    });
    let initial = subscription
        .poll(operator)
        .await?
        .expect("the subscription's first answer");
    assert_eq!(
        initial.asserted.len(),
        1,
        "the subscription derives through the rule: {initial:?}"
    );
    let draft: Entity = "doc:draft".parse()?;
    stack
        .assert(the!("doc/title").of(draft.clone()).is("Draft".to_string()))
        .perform(operator)
        .await?;
    let delta = subscription
        .poll(operator)
        .await?
        .expect("a title the rule reads moved its answer");
    assert_eq!(delta.asserted.len(), 1, "one label derived: {delta:?}");
    assert!(delta.retracted.is_empty());

    let second = branch.stack().perform(operator).await?;
    assert!(
        held_rule(&second, &identity).is_empty(),
        "a second stack's own layer holds nothing of the first's"
    );
    assert!(
        labels(second.query(), operator).await?.is_empty(),
        "and derives nothing from the first's rule"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_derives_through_a_rule_in_its_own_layer_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    session_rule_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_derives_through_a_rule_in_its_own_layer_on_a_volatile_branch` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_derives_through_a_rule_in_its_own_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    session_rule_scenario(&operator, &peer).await
}

/// A second replica that syncs the branch through a filesystem remote
/// receives the primary's facts and nothing of a rule the first wrote
/// into its stack's own layer: no body under the rule's entity, and no
/// label derived through it, read through the branch or a stack of its
/// own. The first's stack still derives.
///
/// Native only: the filesystem remote serves a directory. The web runs
/// of `it_derives_through_a_rule_in_its_own_layer_on_a_volatile_branch`
/// pin the same layer in the browser, and `session:` is never in what a
/// sync uploads: it is a store in memory the stack alone holds.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_syncs_none_of_a_rule_in_its_own_layer_to_a_second_replica() -> Result<()> {
    use crate::RepositoryExt as _;
    use crate::helpers::connect;
    use crate::{Download, SiteAddress};
    use dialog_effects::credential::prelude::*;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::unique_name;
    use dialog_remote_fs::FsAddress;
    use dialog_storage::provider::FileSystem;
    use dialog_storage::resource::Resource as _;

    let (operator, profile) = test_session_with_peer().await;
    let source = profile
        .space(unique_name("session-rule-source"))
        .create()
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("session-rule-remote"));
    let site = FileSystem::open(&location).await?;
    source
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            source.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let origin = connect("origin", address.clone(), source.did(), &operator).await?;
    let branch = source.branch("main").open().perform(&operator).await?;
    branch
        .set_upstream(origin.branch("main").open().perform(&operator).await?)
        .perform(&operator)
        .await?;
    let notes: Entity = "doc:notes".parse()?;
    branch
        .transaction()
        .assert(the!("doc/title").of(notes.clone()).is("Notes".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let stack = branch.stack().perform(&operator).await?;
    let rule = label_rule()?;
    let identity = rule.this();
    stack
        .transaction()
        .assert(rule.at(session_layer()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;

    let (replica_operator, replica_profile) = test_session_with_peer().await;
    replica_profile
        .access()
        .save(
            source
                .access()
                .claim(&source)
                .delegate(replica_profile.did())
                .perform(&operator)
                .await?,
        )
        .perform(&replica_operator)
        .await?;
    let replica_repo = replica_profile
        .space(unique_name("session-rule-replica"))
        .open()
        .perform(&replica_operator)
        .await?;
    let origin = connect("origin", address, source.did(), &replica_operator).await?;
    let replica = replica_repo
        .branch("main")
        .open()
        .perform(&replica_operator)
        .await?;
    replica
        .set_upstream(
            origin
                .branch("main")
                .open()
                .perform(&replica_operator)
                .await?,
        )
        .perform(&replica_operator)
        .await?;
    replica
        .pull(Download::Everything)
        .perform(&replica_operator)
        .await?
        .expect("the replica adopts the upstream head");
    let replica = replica_repo
        .branch("main")
        .open()
        .perform(&replica_operator)
        .await?;

    let titles: Vec<Fact> = replica
        .claims()
        .select(
            Selector::new()
                .of(notes.clone())
                .the(the!("doc/title").into()),
        )
        .to_owned()
        .perform(&replica_operator)
        .await?
        .try_collect()
        .await?;
    assert_eq!(titles.len(), 1, "the primary's facts synced");
    assert!(
        committed_rule(&replica, &replica_operator, &identity)
            .await?
            .is_empty(),
        "no body of the rule reached the second replica"
    );
    assert!(
        labels(replica.query(), &replica_operator).await?.is_empty(),
        "its branch derives nothing from the rule"
    );
    let mirrored = replica.stack().perform(&replica_operator).await?;
    assert!(
        labels(mirrored.query(), &replica_operator)
            .await?
            .is_empty(),
        "and neither does a stack of its own"
    );
    assert_eq!(
        labels(stack.query(), &operator).await?,
        vec![format!("{notes} String(\"Notes\")")],
        "the first's stack still derives"
    );
    Ok(())
}

/// A cell holding a stored label, `Old`, under a rule deriving a newer
/// one, `Notes`, from a title written after it; a write of `Mine` under
/// cardinality one through a stack, with the rule held in the primary
/// or, when `in_session`, in the stack's own layer. Returns the
/// stored claims of the cell, then the labels the stack reads.
async fn overwrite<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    in_session: bool,
) -> Result<Vec<String>> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let notes: Entity = "doc:notes".parse()?;
    branch
        .transaction()
        .assert(the!("doc/label").of(notes.clone()).is("Old".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch
        .transaction()
        .assert(the!("doc/title").of(notes.clone()).is("Notes".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let rule = label_rule()?;
    if !in_session {
        branch
            .transaction()
            .assert(rule.clone())
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    let stack = branch.stack().perform(operator).await?;
    if in_session {
        stack
            .transaction()
            .assert(rule.at(session_layer()))
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    stack
        .transaction()
        .assert(AttributeStatement {
            the: QueryRelation::from("doc/label".parse::<CorpusRelation>()?),
            of: notes.clone(),
            is: Value::String("Mine".into()),
            cause: None,
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let claims: Vec<Fact> = branch
        .claims()
        .select(
            Selector::new()
                .of(notes.clone())
                .the(the!("doc/label").into()),
        )
        .to_owned()
        .perform(operator)
        .await?
        .try_collect()
        .await?;
    let mut claims: Vec<String> = claims.iter().map(|fact| format!("{:?}", fact.is)).collect();
    claims.sort();
    claims.extend(labels(stack.query(), operator).await?);
    Ok(claims)
}

/// A write under cardinality one succeeds what a read of the cell
/// returns, and a read returns the derived `Notes`, newer than the
/// stored `Old`: the write retracts no claim, and `Old` stays stored
/// beside `Mine`. That holds whether the rule deriving `Notes` is held
/// in the primary or only in the stack's own layer. Before the commit
/// asked the stack's memory layers whether a rule derives the relation,
/// it found none for the second, elected `Old` and retracted it.
#[dialog_common::test]
async fn it_succeeds_what_a_read_returns_through_a_rule_in_its_own_layer() -> Result<()> {
    let expected = vec![
        "String(\"Mine\")".to_string(),
        "String(\"Old\")".to_string(),
        "doc:notes String(\"Mine\")".to_string(),
    ];
    let (operator, peer) = test_session_with_peer().await;
    assert_eq!(
        overwrite(&operator, &peer, false).await?,
        expected,
        "with the rule in the primary"
    );
    let (operator, peer) = test_session_with_peer().await;
    assert_eq!(
        overwrite(&operator, &peer, true).await?,
        expected,
        "with the rule in the stack's own layer"
    );
    Ok(())
}
