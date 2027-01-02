//! Which layers rules run from: the local session layers, `session:` and
//! `session:<name>`, and the memory layers, the primary `memory:` and a
//! declared `memory:<name>`, and nowhere else (maintainer, 2026-12-13;
//! `design/notation-integration.md` §2 L0, "Where rules run from").
//!
//! For each kind of rule, deductive and inductive, and each layer: a rule
//! body written into a session or memory layer runs in the commit that
//! stages it and in later ones, and one written into a channel,
//! `channel:` or `channel:<name>`, runs in neither, is not an error, and
//! leaves unrelated reads as they were. A rule a peer brings into a
//! memory layer runs; a body there that is no rule is inert and reported
//! under `dialog.rule/invalid`. Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters,
    Term, the,
};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::rules::{on_attr, source_attr};
use crate::{Branch, Ephemeral, LayerDeclaration, LayerType, QueryLayer, Stack};

/// The layers a rule body is written into, and whether rules run from
/// each: every session layer and memory layer does, no channel does.
const LAYERS: [(&str, bool); 6] = [
    ("memory:", true),
    ("memory:notes", true),
    ("session:", true),
    ("session:tab", true),
    ("channel:", false),
    ("channel:mail", false),
];

/// The durable layer every scenario declares.
fn notes() -> Entity {
    "memory:notes".parse().expect("a layer")
}

/// A branch of a fresh repository declaring `memory:notes` in its
/// primary, with a title on `doc:other` no rule reads into a label of
/// another kind: what each scenario checks unrelated reads by.
async fn declared<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .assert(
            the!("doc/note")
                .of("doc:other".parse::<Entity>()?)
                .is("unrelated".to_string()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(branch)
}

/// The `doc/note` of `doc:other` the stack reads: what no rule touches.
async fn unrelated<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("note".into(), Term::var("note"));
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({
                "with": { "note": { "the": "doc/note", "as": "text:" } }
            }))?,
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            Some(format!(
                "{} {:?}",
                row.entity(),
                row.source().value_of("note")?
            ))
        })
        .collect())
}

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

/// The labels query: every document's `doc/label`.
fn label_query() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("label".into(), Term::var("label"));
    ConceptQuery {
        predicate: labelled(),
        terms,
    }
}

/// The labels `query` derives, as `entity label` text, sorted.
async fn labels<S: PeerSpace>(
    query: QueryLayer<'_>,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let rows: Vec<ConceptConclusion> = query
        .select(label_query())
        .perform(operator)
        .try_vec()
        .await?;
    Ok(spelled(rows))
}

/// `rows` of [`label_query`], as `entity label` text, sorted.
fn spelled(rows: Vec<ConceptConclusion>) -> Vec<String> {
    let mut labels: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            Some(format!(
                "{} {:?}",
                row.entity(),
                row.source().value_of("label")?
            ))
        })
        .collect();
    labels.sort();
    labels
}

/// `doc/title` of `doc`, `text`.
fn title(doc: &str, text: &str) -> Result<impl dialog_corpus::Statement + use<>> {
    Ok(the!("doc/title")
        .of(doc.parse::<Entity>()?)
        .is(text.to_string()))
}

/// The label `doc` reads as, as [`labels`] spells it.
fn label(doc: &str, text: &str) -> String {
    format!("{doc} String({text:?})")
}

/// A deductive rule written into each layer runs from a session or a
/// memory layer: a query of the transaction that stages it derives
/// through it, and so does the stack's query after the commit, and after
/// a later commit; from a durable layer, a stack opened afresh does too.
/// Written into a channel, it runs nowhere, the commit is no error, and
/// the unrelated read answers as before.
async fn deductive_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (name, runs) in LAYERS {
        let layer: Entity = name.parse()?;
        let branch = declared(operator, peer).await?;
        let stack = branch.stack().perform(operator).await?;
        let before = unrelated(&stack, operator).await?;
        let expect =
            |labels: &[String]| -> Vec<String> { if runs { labels.to_vec() } else { Vec::new() } };

        let staged = stack
            .transaction()
            .assert(label_rule()?.at(layer.clone()))
            .assert(title("doc:1", "One")?);
        let rows: Vec<ConceptConclusion> = staged
            .query()
            .select(label_query())
            .perform(operator)
            .try_vec()
            .await?;
        assert_eq!(
            spelled(rows),
            expect(&[label("doc:1", "One")]),
            "{name}: the staging transaction's own query"
        );
        staged.commit().publish().perform(operator).await?;
        assert_eq!(
            labels(stack.query(), operator).await?,
            expect(&[label("doc:1", "One")]),
            "{name}: the stack's query after the staging commit"
        );

        stack
            .assert(title("doc:2", "Two")?)
            .perform(operator)
            .await?;
        assert_eq!(
            labels(stack.query(), operator).await?,
            expect(&[label("doc:1", "One"), label("doc:2", "Two")]),
            "{name}: the stack's query after a later commit"
        );
        if name.starts_with("memory:") {
            branch.refresh(operator).await?;
            let fresh = branch.stack().perform(operator).await?;
            assert_eq!(
                labels(fresh.query(), operator).await?,
                vec![label("doc:1", "One"), label("doc:2", "Two")],
                "{name}: a stack opened afresh"
            );
        }
        assert_eq!(
            unrelated(&stack, operator).await?,
            before,
            "{name}: the unrelated read"
        );
    }
    Ok(())
}

/// An inductive rule copying each `cmd.ping/target` into `session:out`
/// as `log/seen`.
fn seen_rule() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": { "seen": { "the": "log/seen", "as": "Entity", "in": "session:out" } }
        },
        "when": [{
            "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "target": { "?": { "name": "seen" } }
            }
        }],
        "unless": [{
            "assert": {
                "with": { "seen": { "the": "log/seen", "as": "Entity", "in": "session:out" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "seen": { "?": { "name": "seen" } }
            }
        }]
    }))?)
}

/// `cmd.ping/target` of `cmd`, `target`.
fn ping(cmd: &str, target: &str) -> Result<impl dialog_corpus::Statement + use<>> {
    Ok(the!("cmd.ping/target")
        .of(cmd.parse::<Entity>()?)
        .is(target.parse::<Entity>()?))
}

/// The `log/seen` values `stack`'s `session:out` holds, sorted; none
/// while no firing made the layer.
fn seen(stack: &Stack) -> Vec<String> {
    let Some(out) = memory_of(stack, &"session:out".parse().expect("a layer")) else {
        return Vec::new();
    };
    let mut rows: Vec<String> = out
        .scan(&Selector::new().the("log/seen".parse().expect("a relation")))
        .into_iter()
        .map(|fact| format!("{} {:?}", fact.of, fact.is))
        .collect();
    rows.sort();
    rows
}

/// The memory `stack` holds for the session layer `layer`.
fn memory_of(stack: &Stack, layer: &Entity) -> Option<Ephemeral> {
    stack
        .layer(layer)
        .and_then(|layer| layer.ephemeral().cloned())
}

/// What [`seen`] reads once `cmd` pinged `target`.
fn fired(cmd: &str, target: &str) -> String {
    format!(
        "{cmd} Entity({:?})",
        target.parse::<Entity>().expect("an entity")
    )
}

/// An inductive rule written into each layer fires from a session or a
/// memory layer: in the commit that stages it, on a ping staged beside
/// it, and in a later commit, on a later ping; from a durable layer, in
/// a stack opened afresh too. Written into a channel, it fires in
/// neither, the commit is no error, and the unrelated read answers as
/// before.
async fn inductive_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (name, runs) in LAYERS {
        let layer: Entity = name.parse()?;
        let branch = declared(operator, peer).await?;
        let stack = branch.stack().perform(operator).await?;
        let before = unrelated(&stack, operator).await?;
        let expect =
            |rows: &[String]| -> Vec<String> { if runs { rows.to_vec() } else { Vec::new() } };

        stack
            .transaction()
            .assert(seen_rule()?.at(layer.clone()))
            .assert(ping("cmd:1", "doc:a")?)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        assert_eq!(
            seen(&stack),
            expect(&[fired("cmd:1", "doc:a")]),
            "{name}: the staging commit"
        );

        stack
            .assert(ping("cmd:2", "doc:b")?)
            .perform(operator)
            .await?;
        assert_eq!(
            seen(&stack),
            expect(&[fired("cmd:1", "doc:a"), fired("cmd:2", "doc:b")]),
            "{name}: a later commit"
        );
        if name.starts_with("memory:") {
            branch.refresh(operator).await?;
            let fresh = branch.stack().perform(operator).await?;
            fresh
                .assert(ping("cmd:3", "doc:c")?)
                .perform(operator)
                .await?;
            assert_eq!(
                seen(&fresh),
                vec![fired("cmd:3", "doc:c")],
                "{name}: a commit through a stack opened afresh"
            );
        }
        assert_eq!(
            unrelated(&stack, operator).await?,
            before,
            "{name}: the unrelated read"
        );
    }
    Ok(())
}

/// A rule body that is no rule, written into a channel, is not checked
/// as one: the commit writing it lands, the body is the channel's data
/// for that tick, nothing reports it, and nothing runs it. Written into a
/// session layer it is refused (`it_refuses_an_invalid_rule_body_written_into_a_layer`).
async fn channel_body_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = declared(operator, peer).await?;
    let stack = branch.stack().perform(operator).await?;
    let before = unrelated(&stack, operator).await?;
    let junk: Entity = "rule:junk".parse()?;
    for name in ["channel:", "channel:mail"] {
        let layer: Entity = name.parse()?;
        let mut changes = Changes::new();
        changes.associate_in(
            layer.clone(),
            source_attr(),
            junk.clone(),
            Value::Bytes(vec![1, 2, 3]),
            Cardinality::One,
        );
        changes.associate_in(
            layer.clone(),
            on_attr(),
            junk.clone(),
            Value::Entity("on:cmd.ping/target".parse()?),
            Cardinality::Many,
        );
        stack.invocation().assert(changes).perform(operator).await?;
        stack
            .assert(ping("cmd:1", "doc:a")?)
            .perform(operator)
            .await?;
        assert!(
            invalid(stack.query(), operator).await?.is_empty(),
            "{name}: nothing reports a channel's data as a rule"
        );
        assert_eq!(
            unrelated(&stack, operator).await?,
            before,
            "{name}: the unrelated read"
        );
    }
    Ok(())
}

/// The rule bodies `query` does not read, as `dialog.rule/invalid`
/// answers: each rule's entity.
async fn invalid<S: PeerSpace>(
    query: QueryLayer<'_>,
    operator: &Peer<S, Session>,
) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let rows: Vec<ConceptConclusion> = query
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "reason": { "the": "dialog.rule/invalid", "as": "text:" }
            }}))?,
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    let mut rules: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    rules.sort();
    Ok(rules)
}

/// A body that is no rule, under `rule:junk`, indexed as watching
/// `cmd.ping/target`: what a peer can write that no commit here takes.
fn junk() -> Result<Changes> {
    let junk: Entity = "rule:junk".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        source_attr(),
        junk.clone(),
        Value::Bytes(vec![1, 2, 3]),
        Cardinality::One,
    );
    changes.associate(
        on_attr(),
        junk,
        Value::Entity("on:cmd.ping/target".parse()?),
        Cardinality::Many,
    );
    Ok(changes)
}

/// Rules a peer brings into a durable layer, a tree another writer
/// minted that the primary's pointer of `memory:notes` names: the
/// inductive rule fires on the next local commit and the deductive one
/// derives, and a body there that is no rule fails nothing, runs
/// nothing, and is reported under `dialog.rule/invalid`. The unrelated
/// read answers as before.
async fn peer_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let donor = repo.branch("donor").open().perform(operator).await?;
    let mut planted = junk()?;
    seen_rule()?.assert(&mut planted);
    label_rule()?.assert(&mut planted);
    arrive(&donor, operator, planted).await?;
    donor.refresh(operator).await?;
    let minted = donor.revision().expect("the donor's revision");

    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .assert(
            the!("doc/note")
                .of("doc:other".parse::<Entity>()?)
                .is("unrelated".to_string()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let mut pointer = Changes::new();
    pointer.associate(
        branch_revision_attr(),
        notes(),
        revision_entity(&minted),
        Cardinality::One,
    );
    pointer.associate(
        branch_tree_attr(),
        notes(),
        tree_value(&minted.tree),
        Cardinality::One,
    );
    arrive(&branch, operator, pointer).await?;
    branch.refresh(operator).await?;

    let stack = branch.stack().perform(operator).await?;
    let before = unrelated(&stack, operator).await?;
    stack
        .assert(ping("cmd:1", "doc:a")?)
        .assert(title("doc:1", "One")?)
        .perform(operator)
        .await?;
    assert_eq!(
        seen(&stack),
        vec![fired("cmd:1", "doc:a")],
        "the peer's inductive rule fired"
    );
    assert_eq!(
        labels(stack.query(), operator).await?,
        vec![label("doc:1", "One")],
        "the peer's deductive rule derives"
    );
    assert_eq!(
        invalid(stack.query(), operator).await?,
        vec!["rule:junk".parse::<Entity>()?],
        "the body that is no rule is reported"
    );
    assert_eq!(unrelated(&stack, operator).await?, before);
    Ok(())
}

/// A body that is no rule held in a session layer, put there by the host
/// past any commit (a session layer restored from a backup, say), fails
/// no commit, runs nothing, and is reported under `dialog.rule/invalid`
/// as one in a memory layer is.
async fn held_junk_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = declared(operator, peer).await?;
    let stack = branch.stack().perform(operator).await?;
    let before = unrelated(&stack, operator).await?;
    let tab = stack.session(&"session:tab".parse()?)?;
    tab.apply(junk()?)?;
    stack
        .assert(ping("cmd:1", "doc:a")?)
        .perform(operator)
        .await?;
    assert_eq!(
        invalid(stack.query(), operator).await?,
        vec!["rule:junk".parse::<Entity>()?],
        "the body that is no rule is reported"
    );
    assert_eq!(unrelated(&stack, operator).await?, before);
    Ok(())
}

/// A rule body retracted from one layer stops running from that layer
/// alone: the rule held in both `session:tab` and the primary still fires
/// once retracted from `session:tab`, and fires no more once retracted
/// from the primary too.
async fn retracted_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = declared(operator, peer).await?;
    let stack = branch.stack().perform(operator).await?;
    let tab: Entity = "session:tab".parse()?;
    stack
        .transaction()
        .assert(seen_rule()?.at(tab.clone()))
        .assert(seen_rule()?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    stack
        .transaction()
        .retract(seen_rule()?.at(tab.clone()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    stack
        .assert(ping("cmd:1", "doc:a")?)
        .perform(operator)
        .await?;
    assert_eq!(
        seen(&stack),
        vec![fired("cmd:1", "doc:a")],
        "retracted from session:tab, the rule still runs from the primary"
    );
    stack
        .transaction()
        .retract(seen_rule()?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    stack
        .assert(ping("cmd:2", "doc:b")?)
        .perform(operator)
        .await?;
    assert_eq!(
        seen(&stack),
        vec![fired("cmd:1", "doc:a")],
        "retracted from both, it runs from neither"
    );
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_runs_a_deductive_rule_from_session_and_memory_layers_alone() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                deductive_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_runs_an_inductive_rule_from_session_and_memory_layers_alone() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                inductive_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_takes_a_rule_body_written_into_a_channel_as_data() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                channel_body_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_runs_rules_a_peer_brings_into_a_memory_layer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                peer_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_stops_running_a_rule_from_the_layer_it_is_retracted_from() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                retracted_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reports_a_body_that_is_no_rule_held_in_a_session_layer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                held_junk_scenario(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
