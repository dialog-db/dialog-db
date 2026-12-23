//! An effect fires on its trigger alone wherever it, its trigger and what
//! it writes are kept: the primary and a durable layer, in the stack that
//! installed it, in one opened afresh, and from a layer another writer
//! minted. (`rust/dialog-notation/tests/effect_trigger.rs` holds the rest
//! as the notation says it.)
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_query::{ConceptConclusion, ConceptQuery, InductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::{Branch, LayerDeclaration, LayerType, Stack};

/// The layers an effect is stored in, triggered in and writes into.
const PRIMARY: &str = "memory:";
const NOTES: &str = "memory:notes";

/// `the`, a text, read or written in `layer` where one is given.
fn text(the: &str, layer: Option<&str>) -> Json {
    match layer {
        Some(layer) => json!({ "the": the, "as": "text:", "in": layer }),
        None => json!({ "the": the, "as": "text:" }),
    }
}

/// On `cmd/done`, read in `on`, copies `doc/title` into `log/seen` of
/// `into`.
fn effect(on: Option<&str>, into: Option<&str>) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", into) } },
        "when": [
            {
                "assert": { "with": { "done": text("cmd/done", on) } },
                "where": { "this": var("this"), "done": var("done") }
            },
            {
                "assert": { "with": { "title": text("doc/title", None) } },
                "where": { "this": var("this"), "title": var("seen") }
            }
        ]
    }))?;
    Ok(rule.labeled(Label {
        name: Some("app/copy".into()),
        trigger: Some("cmd/done".into()),
    })?)
}

/// `the` of `of`, `is`, written into `layer`.
fn write(layer: &str, the: &str, of: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let (the, of) = (the.parse()?, of.parse()?);
    let is = Value::String(is.into());
    match layer {
        PRIMARY => changes.associate(the, of, is, Cardinality::Many),
        layer => changes.associate_in(layer.parse()?, the, of, is, Cardinality::Many),
    }
    Ok(changes)
}

/// The `log/seen` rows `stack` reads in `layer`, sorted.
async fn seen<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    layer: Option<&str>,
) -> Result<Vec<String>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("seen".into(), Term::var("seen"));
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(
                json!({ "with": { "seen": text("log/seen", layer) } }),
            )?,
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let seen = row.source().value_of("seen")?;
            Some(format!("{} {seen:?}", row.entity()))
        })
        .collect();
    rows.sort();
    Ok(rows)
}

fn row(of: &str, is: &str) -> String {
    format!("{of} String({is:?})")
}

/// A branch of a fresh repository declaring `memory:notes`.
async fn declared<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(NOTES.parse()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(branch)
}

/// What `stack` does with documents `first` and `second`: the trigger
/// last fires, for its own document, and the trigger first does not.
async fn fires_on_the_trigger<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    trigger: &str,
    into: Option<&str>,
    (first, second): (&str, &str),
    case: &str,
) -> Result<()> {
    let before = seen(stack, operator, into).await?;
    for (layer, the, of) in [
        (PRIMARY, "doc/title", first),
        (trigger, "cmd/done", first),
        (trigger, "cmd/done", second),
        (PRIMARY, "doc/title", second),
    ] {
        stack
            .assert(write(layer, the, of, "a")?)
            .perform(operator)
            .await?;
    }
    let mut after = before;
    after.push(row(first, "a"));
    after.sort();
    assert_eq!(seen(stack, operator, into).await?, after, "{case}");
    Ok(())
}

/// An effect kept in the primary or the durable layer, triggered by a
/// fact of either and writing into either, fires on its trigger alone,
/// live and through a stack opened afresh.
async fn in_every_layer<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    for kept in [PRIMARY, NOTES] {
        for trigger in [PRIMARY, NOTES] {
            for into in [None, Some(NOTES)] {
                let case = format!("kept in {kept}, triggered in {trigger}, writes {into:?}");
                let branch = declared(&operator, &peer).await?;
                let stack = branch.stack().perform(&operator).await?;
                stack
                    .transaction()
                    .assert(effect(None, into)?.at(kept.parse()?))
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
                fires_on_the_trigger(&stack, &operator, trigger, into, ("doc:1", "doc:2"), &case)
                    .await?;
                branch.refresh(&operator).await?;
                let fresh = branch.stack().perform(&operator).await?;
                let again = format!("{case}, opened afresh");
                fires_on_the_trigger(&fresh, &operator, trigger, into, ("doc:3", "doc:4"), &again)
                    .await?;
            }
        }
    }
    Ok(())
}

/// A head read in one layer fires on a fact of that layer: the same fact
/// written into another, while the layer holds an old one, fires nothing.
async fn on_a_fact_of_the_layer_it_reads<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let branch = declared(&operator, &peer).await?;
    let stack = branch.stack().perform(&operator).await?;
    stack
        .assert(effect(Some(NOTES), None)?)
        .perform(&operator)
        .await?;
    for (layer, the) in [(NOTES, "cmd/done"), (PRIMARY, "doc/title")] {
        stack
            .assert(write(layer, the, "doc:1", "a")?)
            .perform(&operator)
            .await?;
    }
    stack
        .assert(write(PRIMARY, "cmd/done", "doc:1", "a")?)
        .perform(&operator)
        .await?;
    assert_eq!(seen(&stack, &operator, None).await?, Vec::<String>::new());
    stack
        .assert(write(NOTES, "cmd/done", "doc:1", "b")?)
        .perform(&operator)
        .await?;
    assert_eq!(seen(&stack, &operator, None).await?, [row("doc:1", "a")]);
    Ok(())
}

/// An effect a peer brings in the durable layer, a tree another writer
/// minted that the primary's pointer names, fires on its trigger alone.
async fn from_a_layer_a_peer_minted<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let donor = repo.branch("donor").open().perform(&operator).await?;
    let mut planted = Changes::new();
    effect(None, None)?.assert(&mut planted);
    arrive(&donor, &operator, planted).await?;
    donor.refresh(&operator).await?;
    let minted = donor.revision().expect("the donor's revision");

    let branch = repo.branch("main").open().perform(&operator).await?;
    let notes: Entity = NOTES.parse()?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut pointer = Changes::new();
    pointer.associate(
        branch_revision_attr(),
        notes.clone(),
        revision_entity(&minted),
        Cardinality::One,
    );
    pointer.associate(
        branch_tree_attr(),
        notes,
        tree_value(&minted.tree),
        Cardinality::One,
    );
    arrive(&branch, &operator, pointer).await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    fires_on_the_trigger(
        &stack,
        &operator,
        PRIMARY,
        None,
        ("doc:1", "doc:2"),
        "a peer's effect",
    )
    .await
}

/// Each scenario on the volatile provider and on the filesystem one. The
/// second is native only: in the browser a replica is kept in IndexedDB
/// and OPFS, and the web run of the first pins the same scenario there.
macro_rules! on_both_providers {
    ($($scenario:ident: $volatile:ident, $filesystem:ident;)*) => {$(
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (session, peer) = test_session_with_peer().await;
            $scenario(session, peer).await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            $scenario(session, peer).await
        }
    )*};
}

on_both_providers! {
    in_every_layer:
        it_fires_on_its_trigger_in_every_layer_of_a_volatile_replica,
        it_fires_on_its_trigger_in_every_layer_of_a_filesystem_replica;
    on_a_fact_of_the_layer_it_reads:
        it_fires_on_a_fact_of_the_layer_it_reads_on_a_volatile_replica,
        it_fires_on_a_fact_of_the_layer_it_reads_on_a_filesystem_replica;
    from_a_layer_a_peer_minted:
        it_fires_from_a_layer_a_peer_minted_on_a_volatile_replica,
        it_fires_from_a_layer_a_peer_minted_on_a_filesystem_replica;
}
