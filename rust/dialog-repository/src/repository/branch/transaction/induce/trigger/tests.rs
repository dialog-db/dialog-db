//! An effect fires on its trigger alone wherever it, its trigger and what
//! it writes are kept: the primary and a durable layer, in the stack that
//! installed it, in one opened afresh, and from a layer another writer
//! minted. (`rust/dialog-notation/tests/effect_trigger.rs` holds the rest
//! as the notation says it.)
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

mod owed;
mod reach;

use std::collections::{BTreeSet, HashSet};

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Update as _, Value,
};
use dialog_credentials::Credential;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_query::rule::statement::Reach;
use dialog_query::{ConceptConclusion, ConceptQuery, InductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

use super::{Stimulus, Trigger};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, Fault, arrive, reachable_blocks, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::{Branch, LayerDeclaration, LayerType, Repository, Revision, Stack};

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

/// The `unless` of an effect that writes the text `name` of `with` into `the`:
/// there is nothing left to do where it is there. `with` says the layer it is
/// written into, and nothing else is read.
fn guard(name: &str, with: Json) -> Json {
    let var = |name: &str| json!({ "?": { "name": name } });
    json!([{
        "assert": { "with": { "written": with } },
        "where": { "this": var("this"), "written": var(name) }
    }])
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
        ],
        "unless": guard("seen", text("log/seen", into.or(Some(PRIMARY))))
    }))?;
    Ok(rule.labeled(Label {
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
    declare(&branch, operator).await?;
    Ok(branch)
}

/// Declare `memory:notes` in `branch`.
async fn declare<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<()> {
    branch
        .transaction()
        .assert(LayerDeclaration::new(NOTES.parse()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A tree of `rows` another writer minted.
async fn minted<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    rows: Changes,
) -> Result<Revision> {
    let donor = repo.branch("donor").open().perform(operator).await?;
    arrive(&donor, operator, rows).await?;
    donor.refresh(operator).await?;
    Ok(donor.revision().expect("the donor's revision"))
}

/// The pointer of `memory:notes` at `minted`, as a peer's data brings it,
/// beside a fact nothing here reads: a raw commit of `dialog.` records
/// alone takes the induction watermark with it, which a pull never does.
async fn point<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    minted: &Revision,
) -> Result<()> {
    point_at(branch, operator, NOTES, minted).await
}

/// [`point`], of `layer`.
async fn point_at<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    layer: &str,
    minted: &Revision,
) -> Result<()> {
    let layer: Entity = layer.parse()?;
    let one = Cardinality::One;
    let mut pointer = Changes::new();
    let named = revision_entity(minted);
    pointer.associate(branch_revision_attr(), layer.clone(), named, one);
    pointer.associate(branch_tree_attr(), layer, tree_value(&minted.tree), one);
    let beside = Value::String("p".into());
    pointer.associate("doc/other".parse()?, "doc:0".parse()?, beside, one);
    arrive(branch, operator, pointer).await?;
    branch.refresh(operator).await?;
    Ok(())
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
    let mut planted = Changes::new();
    effect(None, None)?.assert(&mut planted);
    let minted = minted(&repo, &operator, planted).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    declare(&branch, &operator).await?;
    point(&branch, &operator, &minted).await?;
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

/// A layer a peer moved to a tree this replica holds only part of fails no
/// commit that reads nothing of it, where an effect is stored: what the
/// layer received fires nothing. A storage that does not answer, or holds
/// bytes that are not the block, fails the commit instead, which writes
/// nothing, and run again reacts to what the layer received.
async fn past_a_layer_it_cannot_read<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let mut rows = Changes::new();
    for at in 0..600 {
        let done = Value::String("a".into());
        let of = format!("doc:{at}").parse()?;
        rows.associate("cmd/done".parse()?, of, done, Cardinality::Many);
    }
    let minted = minted(&repo, &operator, rows).await?;
    let mut held = None;
    for (name, fault) in [
        ("plain", None),
        ("absent", Some(Fault::Absent)),
        ("away", Some(Fault::Away)),
        ("fails", Some(Fault::Fails)),
        ("corrupt", Some(Fault::Corrupt)),
    ] {
        let branch = repo.branch(name).open().perform(&operator).await?;
        declare(&branch, &operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        stack
            .assert(write(PRIMARY, "doc/title", "doc:1", "a")?)
            .perform(&operator)
            .await?;
        if fault.is_some() {
            stack
                .assert(effect(Some(NOTES), None)?)
                .perform(&operator)
                .await?;
        }
        point(&branch, &operator, &minted).await?;
        let failing = Failing::new(operator.clone());
        let blocks = [Blake3Hash::from(*minted.tree.hash())];
        let blocks = reachable_blocks(&operator, branch.of(), blocks).await?;
        for block in blocks {
            // What a commit reads of a layer where no rule is stored is
            // held.
            let read = |held: &HashSet<Blake3Hash>| held.contains(&block);
            if let Some(fault) = fault
                && !held.as_ref().is_some_and(read)
            {
                failing.fault(block, fault);
            }
        }
        let branch = repo.branch(name).open().perform(&failing).await?;
        let head = branch.revision();
        let stack = branch.stack().perform(&failing).await?;
        let commit = async || {
            let body = write(PRIMARY, "doc/body", "doc:1", "b")?;
            Ok::<_, anyhow::Error>(stack.assert(body).perform(&failing).await)
        };
        let committed = commit().await?;
        let reads = failing.failed();
        match fault {
            None => {
                held = Some(failing.asked());
                committed?;
                continue;
            }
            Some(Fault::Fails | Fault::Corrupt) => {
                assert!(committed.is_err(), "{name}: {committed:?}");
                branch.refresh(&failing).await?;
                assert_eq!(branch.revision(), head, "{name}: nothing is written");
                failing.heal();
                commit().await??;
                let seen = seen(&stack, &operator, None).await?;
                assert_eq!(seen, [row("doc:1", "a")], "{name}");
            }
            Some(_) => {
                committed?;
                failing.heal();
                let seen = seen(&stack, &operator, None).await?;
                assert_eq!(seen, Vec::<String>::new(), "{name}");
            }
        }
        assert!(reads > 0, "{name}: the commit read the layer");
    }
    Ok(())
}

/// What a layer received while its tree did not read fires at the first
/// commit through the stack at which it does, once: the commits before it
/// land (#1370).
async fn at_the_commit_the_layer_reads_again<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let done = write(PRIMARY, "cmd/done", "doc:1", "a")?;
    let minted = minted(&repo, &operator, done).await?;
    for (name, fault) in [("absent", Fault::Absent), ("away", Fault::Away)] {
        let branch = repo.branch(name).open().perform(&operator).await?;
        declare(&branch, &operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        stack
            .assert(effect(Some(NOTES), None)?)
            .perform(&operator)
            .await?;
        stack
            .assert(write(PRIMARY, "doc/title", "doc:1", "a")?)
            .perform(&operator)
            .await?;
        point(&branch, &operator, &minted).await?;

        let failing = Failing::new(operator.clone());
        failing.fault(Blake3Hash::from(*minted.tree.hash()), fault);
        let branch = repo.branch(name).open().perform(&failing).await?;
        let commit = async |of: &str| -> Result<()> {
            branch.refresh(&failing).await?;
            let stack = branch.stack().perform(&failing).await?;
            stack
                .assert(write(PRIMARY, "doc/body", of, "b")?)
                .perform(&failing)
                .await?;
            Ok(())
        };
        commit("doc:7").await?;
        commit("doc:8").await?;
        assert!(failing.failed() > 0, "{name}: the commits read the layer");
        failing.heal();
        commit("doc:9").await?;
        let stack = branch.stack().perform(&operator).await?;
        let wrote = seen(&stack, &operator, None).await?;
        assert_eq!(wrote, [row("doc:1", "a")], "{name}");

        // Taken away, what it wrote does not come back: it fired once.
        let mut taken = Changes::new();
        let a = Value::String("a".into());
        taken.dissociate("log/seen".parse()?, "doc:1".parse()?, a);
        stack.assert(taken).perform(&operator).await?;
        commit("doc:10").await?;
        let stack = branch.stack().perform(&operator).await?;
        let wrote = seen(&stack, &operator, None).await?;
        assert_eq!(wrote, Vec::<String>::new(), "{name}: once");
    }
    Ok(())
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
use on_both_providers;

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
    past_a_layer_it_cannot_read:
        it_commits_past_a_layer_it_cannot_read_on_a_volatile_replica,
        it_commits_past_a_layer_it_cannot_read_on_a_filesystem_replica;
    at_the_commit_the_layer_reads_again:
        it_fires_at_the_commit_the_layer_reads_again_on_a_volatile_replica,
        it_fires_at_the_commit_the_layer_reads_again_on_a_filesystem_replica;
}

/// What an effect on a derived relation is taken to read of the entities a
/// pull brought grows with the rows alone, not with the relations they are
/// of: a peer chooses both, and a pull of a thousand relations asked for
/// every pair of a relation and an entity.
#[dialog_common::test]
fn it_reads_ahead_as_many_cells_as_rows_arrive() -> Result<()> {
    let rule = effect(None, None)?;
    let trigger = Trigger::of(&rule).context("an effect")?;
    let derived = [Reach::Relation("cmd/done".parse()?)].into();
    let cells = |rows: usize| -> Result<HashSet<_>> {
        let mut changes = Changes::new();
        for n in 0..rows {
            let (the, of) = (format!("doc/field{n}"), format!("doc:{n}"));
            changes.merge(write(PRIMARY, &the, &of, "a")?);
        }
        let mut stimulus = Stimulus::default();
        stimulus.land(changes.into_instructions());
        let arrived = stimulus.rows.iter().filter_map(Instruction::asserted);
        let arrived: Vec<Fact> = arrived.cloned().collect();
        assert_eq!(arrived.len(), rows);
        Ok(trigger.cells(&rule, &arrived, &stimulus, &derived))
    };
    let named = trigger.beside().len() + trigger.replaces(&rule).len();
    for rows in [1, 10, 300] {
        assert_eq!(cells(rows)?.len(), rows * (1 + named), "{rows} rows");
    }
    assert!(named > 0, "the effect names a relation of the entity");
    Ok(())
}
