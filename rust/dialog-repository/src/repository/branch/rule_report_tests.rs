//! A subscription to what a branch reports of its rules follows rules a
//! peer writes, in the primary and in a durable layer: polled before a
//! refused rule arrives, after, and once the peer retracts it, it holds
//! what a read answers then (dialog-db/dialog-db#1249). Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_effects::archive::prelude::*;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::statement::source_attr;
use dialog_query::{AttributeQuery, DeductiveRule, EvaluationError, Premise, Proposition, Term};
use dialog_varsig::Did;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, arrive, reachable_blocks, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::{LayerDeclaration, LayerType, QueryLayer, Revision, Subscription};

/// What a branch reports of its rules.
const REPORTS: [&str; 3] = [
    "dialog.rule/error",
    "dialog.rule/invalid",
    "dialog.rule/quarantined",
];

/// Every entity a report names, and why.
type Rows = Vec<(Entity, String)>;

/// A read of every fact of `the`, as `?of` and `?is`.
fn report_of(the: &str) -> Result<PremiseQuery> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
        Term::<Entity>::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["of", "is"],
    )?)
}

/// `rows`, sorted.
fn rows_of(rows: &[PremiseRow]) -> Rows {
    let mut rows: Rows = rows
        .iter()
        .filter_map(|row| match row.get("of") {
            Some(Value::Entity(of)) => Some((of.clone(), format!("{:?}", row.get("is")))),
            _ => None,
        })
        .collect();
    rows.sort();
    rows
}

/// `doc/<to>` deduced from `when`.
fn deduce(to: &str, when: &str, unless: Option<&str>) -> Result<DeductiveRule> {
    let reads = |from: &str, value: serde_json::Value| {
        json!({
            "assert": { "with": { "v": { "the": format!("doc/{from}"), "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": value }
        })
    };
    let mut descriptor = json!({
        "deduce": { "with": { "v": { "the": format!("doc/{to}"), "as": "boolean:" } } },
        "when": [reads(when, json!({ "?": { "name": "v" } }))]
    });
    if let Some(unless) = unless {
        descriptor["unless"] = json!([reads(unless, json!(true))]);
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

/// What a peer writes that a branch reports: a body that is no rule, under
/// each of the three relations a report has a row, and two rules that
/// close a cycle through an absence test.
fn refused() -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        source_attr(),
        "rule:junk".parse()?,
        Value::Bytes(b"no rule".to_vec()),
        Cardinality::Many,
    );
    deduce("p", "base", Some("q"))?.assert(&mut changes);
    deduce("q", "p", None)?.assert(&mut changes);
    Ok(changes)
}

/// The retraction of everything `changes` asserts.
fn withdrawn(changes: &Changes) -> Changes {
    let mut withdrawn = Changes::new();
    for (of, the, change) in changes.iter() {
        if let dialog_corpus::Change::Assert(is, _) = change {
            withdrawn.dissociate(the.clone(), of.clone(), is.clone());
        }
    }
    withdrawn
}

/// Poll `subscriptions`, one of each of [`REPORTS`], and assert that each
/// holds what a read opened by `fresh` answers now, and whether that is
/// anything.
async fn follow<'a, S: PeerSpace>(
    subscriptions: &mut [Subscription<PremiseQuery>],
    fresh: impl Fn() -> QueryLayer<'a>,
    env: &Peer<S, Session>,
    reported: bool,
    when: &str,
) -> Result<()> {
    for (subscription, the) in subscriptions.iter_mut().zip(REPORTS) {
        subscription.poll(env).await?;
        let read: Vec<PremiseRow> = fresh()
            .select(report_of(the)?)
            .perform(env)
            .try_vec()
            .await?;
        assert_eq!(rows_of(&read).is_empty(), !reported, "{when}: {the}");
        assert_eq!(
            rows_of(subscription.results()),
            rows_of(&read),
            "{when}: a subscription to {the} holds what a read answers"
        );
    }
    Ok(())
}

/// The rules arrive in the primary, and go.
async fn in_the_primary<S: PeerSpace>((env, peer): &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let mut subscriptions = Vec::new();
    for the in REPORTS {
        subscriptions.push(branch.subscribe(report_of(the)?));
    }
    follow(&mut subscriptions, || branch.query(), env, false, "before").await?;
    arrive(&branch, env, refused()?).await?;
    branch.refresh(env).await?;
    follow(&mut subscriptions, || branch.query(), env, true, "arrived").await?;
    arrive(&branch, env, withdrawn(&refused()?)).await?;
    branch.refresh(env).await?;
    follow(&mut subscriptions, || branch.query(), env, false, "gone").await
}

/// The rules arrive in a durable layer: the primary's pointer of
/// `memory:notes` moves to a tree holding them, and back. With `read`, the
/// reports are read before they are subscribed to, so the subscription is
/// answered from what that read left in the caches.
async fn in_a_durable_layer<S: PeerSpace>(
    (env, peer): &(Peer<S, Session>, Peer<S>),
    read: bool,
) -> Result<()> {
    let notes: Entity = "memory:notes".parse()?;
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut note = Changes::new();
    note.associate(
        "doc/note".parse()?,
        "doc:1".parse()?,
        Value::String("kept".into()),
        Cardinality::Many,
    );
    arrive(&donor, env, note).await?;
    donor.refresh(env).await?;
    let without = donor.revision().expect("the donor's revision");
    arrive(&donor, env, refused()?).await?;
    donor.refresh(env).await?;
    let with = donor.revision().expect("the donor's revision");

    let branch = repo.branch("main").open().perform(env).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(env)
        .await?;
    let point = |from: Option<&Revision>, to: &Revision| {
        let mut pointer = Changes::new();
        if let Some(from) = from {
            pointer.dissociate(branch_revision_attr(), notes.clone(), revision_entity(from));
            pointer.dissociate(branch_tree_attr(), notes.clone(), tree_value(&from.tree));
        }
        for (the, is) in [
            (branch_revision_attr(), revision_entity(to)),
            (branch_tree_attr(), tree_value(&to.tree)),
        ] {
            pointer.associate(the, notes.clone(), is, Cardinality::One);
        }
        pointer
    };
    arrive(&branch, env, point(None, &without)).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    if read {
        for the in REPORTS {
            let rows: Vec<PremiseRow> = stack
                .query()
                .select(report_of(the)?)
                .perform(env)
                .try_vec()
                .await?;
            assert!(rows.is_empty(), "{the}: {rows:?}");
        }
    }
    let mut subscriptions = Vec::new();
    for the in REPORTS {
        subscriptions.push(stack.subscription(report_of(the)?));
    }
    follow(&mut subscriptions, || stack.query(), env, false, "before").await?;
    for (from, to, reported, when) in [
        (&without, &with, true, "arrived"),
        (&with, &without, false, "gone"),
    ] {
        arrive(&branch, env, point(Some(from), to)).await?;
        branch.refresh(env).await?;
        // A dispatch through the stack reads the layer where it points.
        stack
            .assert(
                dialog_query::the!("doc/said")
                    .of("doc:1".parse::<Entity>()?)
                    .is(when.to_owned()),
            )
            .perform(env)
            .await?;
        follow(&mut subscriptions, || stack.query(), env, reported, when).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_the_rules_a_peer_writes_in_the_primary() -> Result<()> {
    in_the_primary(&test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_rules_a_peer_writes_in_the_primary_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    in_the_primary(&filesystem_session_with_peer(root.path()).await?).await
}

#[dialog_common::test]
async fn it_follows_the_rules_a_peer_writes_in_a_durable_layer() -> Result<()> {
    in_a_durable_layer(&test_session_with_peer().await, false).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_rules_a_peer_writes_in_a_durable_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    in_a_durable_layer(&filesystem_session_with_peer(root.path()).await?, false).await
}

#[dialog_common::test]
async fn it_follows_the_rules_of_a_durable_layer_read_before() -> Result<()> {
    in_a_durable_layer(&test_session_with_peer().await, true).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_rules_of_a_durable_layer_read_before_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    in_a_durable_layer(&filesystem_session_with_peer(root.path()).await?, true).await
}

/// The report `the` beside a fact read in `memory:notes` alone.
fn beside(the: &str) -> Result<PremiseQuery> {
    let fact = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/note".parse::<Relation>()?)),
        Term::<Entity>::var("doc"),
        Term::var("said"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::Constant(Value::Entity("memory:notes".parse()?)));
    let report = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
        Term::<Entity>::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    Ok(PremiseQuery::new(
        vec![
            Premise::Assert(Proposition::Attribute(Box::new(fact))),
            Premise::Assert(Proposition::Attribute(Box::new(report))),
        ],
        ["of", "is"],
    )?)
}

/// The pointer of `layer` moved to `to`, off `from` when it stood there.
fn at(layer: &Entity, from: Option<&Revision>, to: &Revision) -> Changes {
    let mut pointer = Changes::new();
    if let Some(from) = from {
        pointer.dissociate(branch_revision_attr(), layer.clone(), revision_entity(from));
        pointer.dissociate(branch_tree_attr(), layer.clone(), tree_value(&from.tree));
    }
    for (the, is) in [
        (branch_revision_attr(), revision_entity(to)),
        (branch_tree_attr(), tree_value(&to.tree)),
    ] {
        pointer.associate(the, layer.clone(), is, Cardinality::One);
    }
    pointer
}

/// Rules that are refused arrive in a layer declared after the reports were
/// subscribed to, and leave it again: each subscription holds what a fresh read
/// gives. `joined`, the query reads a fact of another layer beside the report,
/// so it names a layer, and that layer is not the one that moves.
/// `polled_between`, the subscriptions are polled while the new layer is
/// declared and empty: their answer stands then, and what they depend on must
/// not lose the new layer with it.
async fn a_layer_declared_late(joined: bool, polled_between: bool) -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut note = Changes::new();
    note.associate(
        "doc/note".parse()?,
        "doc:1".parse()?,
        Value::String("kept".into()),
        Cardinality::Many,
    );
    note.associate(
        "doc/base".parse()?,
        "doc:1".parse()?,
        Value::Boolean(true),
        Cardinality::One,
    );
    arrive(&donor, env, note).await?;
    donor.refresh(env).await?;
    let without = donor.revision().expect("a revision");
    let mut rules = refused()?;
    deduce("r", "base", None)?.assert(&mut rules);
    arrive(&donor, env, rules).await?;
    donor.refresh(env).await?;
    let with = donor.revision().expect("a revision");
    let notes: Entity = "memory:notes".parse()?;
    let late: Entity = "memory:late".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    let declare = async |layer: &Entity| -> Result<()> {
        branch
            .transaction()
            .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
            .commit()
            .publish()
            .perform(env)
            .await?;
        Ok(())
    };
    declare(&notes).await?;
    arrive(&branch, env, at(&notes, None, &without)).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let query = |the: &str| if joined { beside(the) } else { report_of(the) };
    let mut wrong = Vec::new();
    let mut subscriptions = Vec::new();
    for the in REPORTS {
        let mut subscription = stack.subscription(query(the)?);
        subscription.poll(env).await?;
        subscriptions.push(subscription);
    }
    declare(&late).await?;
    if polled_between {
        for subscription in &mut subscriptions {
            subscription.poll(env).await?;
        }
    }
    for (from, to, when) in [(None, &with, "arrived"), (Some(&with), &without, "gone")] {
        arrive(&branch, env, at(&late, from, to)).await?;
        branch.refresh(env).await?;
        for (subscription, the) in subscriptions.iter_mut().zip(REPORTS) {
            subscription.poll(env).await?;
            let read: Vec<PremiseRow> = stack
                .query()
                .select(query(the)?)
                .perform(env)
                .try_vec()
                .await?;
            let (held, read) = (rows_of(subscription.results()), rows_of(&read));
            if held != read {
                wrong.push(format!(
                    "{when} {the}: held {} read {}",
                    held.len(),
                    read.len()
                ));
            }
            // Nothing changed since: a poll reads nothing.
            let counting = Counting::new(env.clone());
            assert!(subscription.poll(&counting).await?.is_none());
            if counting.count("") != 0 {
                wrong.push(format!(
                    "{when} {the}: an idle poll asked {}",
                    counting.count("")
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_reports_the_rules_of_a_layer_declared_later() -> Result<()> {
    a_layer_declared_late(false, false).await
}

#[dialog_common::test]
async fn it_reports_the_rules_of_a_layer_polled_while_empty() -> Result<()> {
    a_layer_declared_late(false, true).await
}

#[dialog_common::test]
async fn it_reports_the_rules_of_a_layer_the_query_does_not_name() -> Result<()> {
    a_layer_declared_late(true, false).await
}

#[dialog_common::test]
async fn it_reports_the_rules_of_a_layer_the_query_does_not_name_polled_while_empty() -> Result<()>
{
    a_layer_declared_late(true, true).await
}

/// Every fact of `the` in the layer `layer`.
fn facts_in(the: &str, layer: &str) -> Result<PremiseQuery> {
    let facts = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
        Term::<Entity>::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::Constant(Value::Entity(layer.parse()?)));
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(facts)))],
        ["of", "is"],
    )?)
}

/// Every relation answered over the rules of every layer.
const ANSWERED: [&str; 5] = [
    "dialog.rule/error",
    "dialog.rule/invalid",
    "dialog.rule/quarantined",
    "dialog.rule/dormant",
    "dialog.source/invalid",
];

/// A layer is pointed at a tree whose blocks are not held here. Every report
/// says so, to a read and to a subscription, and what lies in the primary
/// answers. The blocks then arrive, with this stack's own commit after them
/// (`commits`) or with nothing after them: the stack that was open all along,
/// and what was subscribed to through it, answer what one opened then does.
async fn a_layer_not_held<S: PeerSpace>(
    (env, peer): &(Peer<S, Session>, Peer<S>),
    commits: bool,
    polls_first: bool,
) -> Result<()> {
    let away = test_repo(env, peer).await;
    let donor = away.branch("donor").open().perform(env).await?;
    arrive(&donor, env, refused()?).await?;
    donor.refresh(env).await?;
    let with = donor.revision().expect("a revision");
    let repo = test_repo(env, peer).await;
    assert_ne!(repo.did(), away.did());
    let notes: Entity = "memory:notes".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(env)
        .await?;
    let mut said = at(&notes, None, &with);
    said.associate(
        "doc/said".parse()?,
        "doc:1".parse()?,
        Value::String("kept".into()),
        Cardinality::Many,
    );
    arrive(&branch, env, said).await?;
    branch.refresh(env).await?;

    let stack = branch.stack().perform(env).await?;
    let read = async |the: &str| {
        let query = stack.query();
        let rows = query.select(report_of(the)?).perform(env).try_vec().await;
        Ok::<Result<Vec<PremiseRow>, _>, anyhow::Error>(rows)
    };
    let unread = |error: &EvaluationError| matches!(error, EvaluationError::UnreadLayer { layer, .. } if *layer == notes);
    let mut subscriptions = Vec::new();
    for the in ANSWERED {
        let mut subscription = stack.subscription(report_of(the)?);
        for _ in 0..2 {
            let answered = read(the).await?;
            assert!(answered.as_ref().is_err_and(unread), "{the}: {answered:?}");
            let polled = subscription.poll(env).await;
            assert!(
                polled.as_ref().is_err_and(unread),
                "{the}: polled {polled:?}"
            );
        }
        subscriptions.push(subscription);
    }
    let primary: Vec<PremiseRow> = stack
        .query()
        .select(facts_in("doc/said", "memory:")?)
        .perform(env)
        .try_vec()
        .await?;
    assert_eq!(rows_of(&primary).len(), 1, "the primary answers");

    let index = |did: Did| ArchiveScope::new(Subject::from(did)).index();
    let root = Blake3Hash::from(*with.tree.hash());
    for block in reachable_blocks(env, &away.did(), [root]).await? {
        let bytes = index(away.did()).get(block).perform(env).await?;
        let bytes = bytes.expect("the donor holds it");
        index(repo.did()).put(bytes).perform(env).await?;
    }
    if commits {
        let mut said = Changes::new();
        said.associate(
            "doc/said".parse()?,
            "doc:2".parse()?,
            Value::String("later".into()),
            Cardinality::Many,
        );
        stack.assert(said).perform(env).await?;
    }
    let opened = branch.stack().perform(env).await?;
    // Each reads for itself: what one finds again is held for the next, so a
    // poll comes first for one stack and a read for the other.
    for (subscription, the) in subscriptions.iter_mut().zip(ANSWERED) {
        let said = |by: &str| format!("{the}: {by}, polls first: {polls_first}");
        let mut held = Vec::new();
        for polls in [polls_first, !polls_first] {
            if polls {
                let polled = subscription.poll(env).await;
                polled.with_context(|| said("polled"))?;
                held.push(rows_of(subscription.results()));
            } else {
                let answered = read(the).await?;
                held.push(rows_of(&answered.with_context(|| said("read"))?));
            }
        }
        let fresh = opened.query();
        let fresh = fresh.select(report_of(the)?).perform(env).try_vec().await;
        let fresh = rows_of(&fresh.with_context(|| said("opened anew"))?);
        assert_eq!(!fresh.is_empty(), REPORTS.contains(&the), "{the}");
        assert_eq!(
            held,
            [fresh.clone(), fresh],
            "{the}: polls first: {polls_first}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_says_a_layer_is_unread_until_its_blocks_arrive() -> Result<()> {
    for (commits, polls_first) in [(false, true), (false, false), (true, true), (true, false)] {
        a_layer_not_held(&test_session_with_peer().await, commits, polls_first).await?;
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_says_a_layer_is_unread_until_its_blocks_arrive_on_the_filesystem() -> Result<()> {
    for (commits, polls_first) in [(false, true), (false, false), (true, true), (true, false)] {
        let root = tempfile::tempdir()?;
        a_layer_not_held(
            &filesystem_session_with_peer(root.path()).await?,
            commits,
            polls_first,
        )
        .await?;
    }
    Ok(())
}
