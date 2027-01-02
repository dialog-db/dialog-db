//! A subscription to what a branch reports of its rules follows rules a
//! peer writes, in the primary and in a durable layer: polled before a
//! refused rule arrives, after, and once the peer retracts it, it holds
//! what a read answers then (dialog-db/dialog-db#1249). Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::future::{Future as _, pending, poll_fn};
use std::pin::pin;
use std::task::Poll;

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
use crate::helpers::{Counting, Interposing, Under, arrive, reachable_blocks, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::{Entry, LayerDeclaration, LayerType, QueryLayer, Report, Revision, Subscription};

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
    refused_of("")
}

/// The same of other rules, `of` telling them apart: held in a layer beside
/// the others they are rows of their own.
fn refused_of(of: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        source_attr(),
        format!("rule:junk{of}").parse()?,
        Value::Bytes(b"no rule".to_vec()),
        Cardinality::Many,
    );
    let (p, q) = (format!("p{of}"), format!("q{of}"));
    deduce(&p, "base", Some(&q))?.assert(&mut changes);
    deduce(&q, &p, None)?.assert(&mut changes);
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
const ANSWERED: [&str; 6] = [
    "dialog.rule/error",
    "dialog.rule/invalid",
    "dialog.rule/quarantined",
    "dialog.rule/dormant",
    "dialog.rule/warning",
    "dialog.source/invalid",
];

/// The blocks of the tree at `revision` of the space `of`.
async fn blocks_of<S: PeerSpace>(
    env: &Peer<S, Session>,
    of: &Did,
    revision: &Revision,
) -> Result<Vec<Vec<u8>>> {
    let index = ArchiveScope::new(Subject::from(of.clone())).index();
    let root = Blake3Hash::from(*revision.tree.hash());
    let mut blocks = Vec::new();
    for block in reachable_blocks(env, of, [root]).await? {
        let bytes = index.clone().get(block).perform(env).await?;
        blocks.push(bytes.expect("the donor holds it"));
    }
    Ok(blocks)
}

/// The layers `report` says were left out, by name.
fn left_out(report: &Report) -> Vec<String> {
    let entries = report.entries().into_iter();
    entries
        .filter_map(|entry| match entry {
            Entry::LayerUnread { layer, reason, .. } => {
                assert!(!reason.is_empty(), "{layer}: why");
                Some(layer.to_string())
            }
            _ => None,
        })
        .collect()
}

/// When the blocks of a layer come, and what is asked meanwhile.
#[derive(Clone, Copy, Debug)]
struct Arrival {
    /// This stack commits once they are all there.
    commits: bool,
    /// Another handle does.
    elsewhere: bool,
    /// A poll comes before a read, or after.
    polls_first: bool,
    /// What happens after every block, and the order they come in.
    between: Between,
}

/// What happens while the blocks of a layer come.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Between {
    Nothing,
    /// A read and a poll after each, in the order the blocks are listed.
    Listed,
    /// The same, in the other order.
    Reversed,
    /// The order, and what follows each block, drawn from this seed: a read,
    /// a poll, a commit of another handle or nothing.
    Drawn(u64),
}

/// A number below `bound`, the next one drawn from `seed`.
fn draw(seed: &mut u64, bound: usize) -> usize {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    ((*seed >> 20) % bound as u64) as usize
}

/// `memory:notes` is pointed at a tree whose blocks are not held here, and
/// `memory:other` at one that reads. Every report answers the rows of the
/// layers that read and names the one that does not, to a read and to a
/// subscription. What lies in the primary answers, and a read of the layer
/// itself fails. The blocks then arrive: the stack that was open all along,
/// and what was subscribed to through it, answer what one opened then does.
async fn a_layer_not_held<S: PeerSpace>(
    (env, peer): &(Peer<S, Session>, Peer<S>),
    arrival: Arrival,
) -> Result<()> {
    let away = test_repo(env, peer).await;
    let donor = away.branch("donor").open().perform(env).await?;
    arrive(&donor, env, refused_of("notes")?).await?;
    donor.refresh(env).await?;
    for at in 0..40 {
        let mut filler = Changes::new();
        for row in 0..40 {
            filler.associate(
                "doc/said".parse()?,
                format!("doc:{at}-{row}").parse()?,
                Value::String("x".repeat(100)),
                Cardinality::Many,
            );
        }
        arrive(&donor, env, filler).await?;
        donor.refresh(env).await?;
    }
    let with = donor.revision().expect("a revision");
    let repo = test_repo(env, peer).await;
    let (notes, other): (Entity, Entity) = ("memory:notes".parse()?, "memory:other".parse()?);
    let near = repo.branch("near").open().perform(env).await?;
    arrive(&near, env, refused()?).await?;
    near.refresh(env).await?;
    let near = near.revision().expect("a revision");
    let branch = repo.branch("main").open().perform(env).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .assert(LayerDeclaration::new(other.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(env)
        .await?;
    let said = |of: &str| -> Result<Changes> {
        let mut said = Changes::new();
        said.associate(
            "doc/said".parse()?,
            of.parse()?,
            Value::String("kept".into()),
            Cardinality::Many,
        );
        Ok(said)
    };
    for changes in [
        at(&notes, None, &with),
        at(&other, None, &near),
        said("doc:1")?,
    ] {
        branch.refresh(env).await?;
        arrive(&branch, env, changes).await?;
    }
    branch.refresh(env).await?;

    let stack = branch.stack().perform(env).await?;
    let read = async |the: &str| -> Result<(Vec<PremiseRow>, Report)> {
        let query = stack.query();
        let answered = query.select(report_of(the)?).perform(env);
        Ok(answered.try_report().await?)
    };
    let away_alone = ["memory:notes".to_string()];
    let mut subscriptions = Vec::new();
    let mut without = Vec::new();
    for the in ANSWERED {
        let mut subscription = stack.subscription(report_of(the)?);
        for _ in 0..2 {
            let (rows, report) = read(the).await?;
            assert_eq!(rows.is_empty(), !REPORTS.contains(&the), "{the}");
            assert_eq!(left_out(&report), away_alone, "{the}");
            subscription.poll(env).await?;
            assert_eq!(rows_of(subscription.results()), rows_of(&rows), "{the}");
            assert_eq!(left_out(subscription.report()), away_alone, "{the}: polled");
        }
        assert!(subscription.poll(env).await?.is_none(), "{the}: as it was");
        without.push(subscription.results().len());
        subscriptions.push(subscription);
    }
    let primary: Vec<PremiseRow> = stack
        .query()
        .select(facts_in("doc/said", "memory:")?)
        .perform(env)
        .try_vec()
        .await?;
    assert_eq!(rows_of(&primary).len(), 1, "the primary answers");
    let taken = facts_in("doc/said", "memory:notes")?;
    let taken = stack.query().select(taken).perform(env).try_vec().await;
    assert!(
        matches!(&taken, Err(EvaluationError::UnreadLayer { layer, .. }) if *layer == notes),
        "{taken:?}"
    );

    let mut blocks = blocks_of(env, &away.did(), &with).await?;
    assert!(blocks.len() > 3, "{} blocks", blocks.len());
    let mut seed = 0;
    match arrival.between {
        Between::Nothing | Between::Listed => {}
        Between::Reversed => blocks.reverse(),
        Between::Drawn(from) => {
            seed = from;
            for at in (1..blocks.len()).rev() {
                blocks.swap(at, draw(&mut seed, at + 1));
            }
        }
    }
    let index = ArchiveScope::new(Subject::from(repo.did())).index();
    for (at, bytes) in blocks.into_iter().enumerate() {
        index.clone().put(bytes).perform(env).await?;
        // What is there of the layer may be refused, and stops nothing once
        // the rest is.
        match arrival.between {
            Between::Nothing => {}
            Between::Listed | Between::Reversed => {
                let _ = read(ANSWERED[0]).await;
                let _ = subscriptions[0].poll(env).await;
            }
            Between::Drawn(_) => {
                let asked = draw(&mut seed, ANSWERED.len());
                match draw(&mut seed, 5) {
                    0 => {
                        let _ = read(ANSWERED[asked]).await;
                    }
                    1 | 2 => {
                        let _ = subscriptions[asked].poll(env).await;
                    }
                    3 => {
                        let handle = repo.branch("main").open().perform(env).await?;
                        arrive(&handle, env, said(&format!("doc:other-{at}"))?).await?;
                        branch.refresh(env).await?;
                    }
                    _ => {}
                }
            }
        }
    }
    if arrival.commits {
        stack.assert(said("doc:2")?).perform(env).await?;
    }
    if arrival.elsewhere {
        let handle = repo.branch("main").open().perform(env).await?;
        arrive(&handle, env, said("doc:3")?).await?;
        branch.refresh(env).await?;
    }
    let opened = branch.stack().perform(env).await?;
    // Each reads for itself: what one finds again is held for the next, so a
    // poll comes first for one stack and a read for the other.
    let asked = subscriptions.iter_mut().zip(ANSWERED).zip(without);
    for ((subscription, the), without) in asked {
        let mut held = Vec::new();
        for polls in [arrival.polls_first, !arrival.polls_first] {
            if polls {
                let polled = subscription.poll(env).await;
                polled.with_context(|| format!("{the}: polled, {arrival:?}"))?;
                let left = left_out(subscription.report());
                held.push((rows_of(subscription.results()), left));
            } else {
                let answered = read(the).await;
                let (rows, report) =
                    answered.with_context(|| format!("{the}: read, {arrival:?}"))?;
                held.push((rows_of(&rows), left_out(&report)));
            }
        }
        let fresh = opened.query();
        let fresh = fresh.select(report_of(the)?).perform(env).try_vec().await?;
        let fresh = (rows_of(&fresh), Vec::new());
        // The layer has rows of its own, so rows without it are told apart.
        let own = fresh.0.len() > without;
        assert_eq!(own, REPORTS.contains(&the), "{the}");
        assert_eq!(held, [fresh.clone(), fresh], "{the}: {arrival:?}");
    }
    Ok(())
}

/// Every [`Arrival`] a layer is tried with.
fn arrivals() -> Vec<Arrival> {
    let mut arrivals = Vec::new();
    for (commits, elsewhere) in [(false, false), (true, false), (false, true)] {
        for polls_first in [true, false] {
            for between in [Between::Nothing, Between::Listed, Between::Reversed] {
                arrivals.push(Arrival {
                    commits,
                    elsewhere,
                    polls_first,
                    between,
                });
            }
        }
    }
    let drawn = (1..=12u64).map(|seed| Arrival {
        commits: false,
        elsewhere: false,
        polls_first: seed % 2 == 0,
        between: Between::Drawn(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15)),
    });
    arrivals.extend(drawn);
    arrivals
}

#[dialog_common::test]
async fn it_names_an_unread_layer_beside_a_report_until_its_blocks_arrive() -> Result<()> {
    for arrival in arrivals() {
        a_layer_not_held(&test_session_with_peer().await, arrival).await?;
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_names_an_unread_layer_beside_a_report_until_its_blocks_arrive_on_the_filesystem()
-> Result<()> {
    for arrival in arrivals() {
        let root = tempfile::tempdir()?;
        a_layer_not_held(&filesystem_session_with_peer(root.path()).await?, arrival).await?;
    }
    Ok(())
}

/// The blocks of a layer arrive, and the poll that would read it is dropped
/// inside its `at`-th read of a tree node: the rows and what is said of them
/// stay as they were, and the next poll answers what a stack opened then
/// does. Whether the poll came as far as that read.
async fn a_poll_given_up<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    at: u64,
) -> Result<bool> {
    let env = &Interposing::new(session.clone());
    let away = test_repo(session, peer).await;
    let donor = away.branch("donor").open().perform(env).await?;
    arrive(&donor, env, refused_of("notes")?).await?;
    donor.refresh(env).await?;
    let with = donor.revision().expect("a revision");
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let notes: Entity = "memory:notes".parse()?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(env)
        .await?;
    for changes in [refused()?, self::at(&notes, None, &with)] {
        branch.refresh(env).await?;
        arrive(&branch, env, changes).await?;
    }
    branch.refresh(env).await?;

    let stack = branch.stack().perform(env).await?;
    let mut subscription = stack.subscription(report_of("dialog.rule/error")?);
    subscription.poll(env).await?;
    let before = rows_of(subscription.results());
    assert_eq!(left_out(subscription.report()), ["memory:notes"], "{at}");

    let index = ArchiveScope::new(Subject::from(repo.did())).index();
    for bytes in blocks_of(session, &away.did(), &with).await? {
        index.clone().put(bytes).perform(env).await?;
    }
    env.under(Under::NodeRead, at, |_| Box::pin(pending()));
    {
        let mut poll = pin!(subscription.poll(env));
        let ended = poll_fn(|context| match poll.as_mut().poll(context) {
            Poll::Ready(ended) => Poll::Ready(Some(ended)),
            Poll::Pending if env.fired() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        });
        if let Some(ended) = ended.await {
            ended?;
        }
    }
    let reached = env.fired();
    env.disarm();
    if reached {
        assert_eq!(rows_of(subscription.results()), before, "{at}: dropped");
        assert_eq!(
            left_out(subscription.report()),
            ["memory:notes"],
            "{at}: dropped"
        );
    }
    subscription.poll(env).await?;
    let opened = branch.stack().perform(env).await?;
    let fresh = opened.query();
    let fresh = fresh.select(report_of("dialog.rule/error")?).perform(env);
    let fresh = rows_of(&fresh.try_vec().await?);
    assert!(fresh.len() > before.len(), "the layer has rows of its own");
    assert_eq!(rows_of(subscription.results()), fresh, "{at}: polled again");
    assert!(left_out(subscription.report()).is_empty(), "{at}");
    Ok(reached)
}

#[dialog_common::test]
async fn it_reads_a_layer_that_arrived_after_a_poll_was_given_up() -> Result<()> {
    let mut at = 1;
    while a_poll_given_up(&test_session_with_peer().await, at).await? {
        at += 1;
    }
    assert!(at > 1, "the poll reads the layer");
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_layer_that_arrived_after_a_poll_was_given_up_on_the_filesystem() -> Result<()> {
    let mut at = 1;
    loop {
        let root = tempfile::tempdir()?;
        if !a_poll_given_up(&filesystem_session_with_peer(root.path()).await?, at).await? {
            break;
        }
        at += 1;
    }
    assert!(at > 1, "the poll reads the layer");
    Ok(())
}
