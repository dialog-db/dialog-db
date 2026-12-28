//! What it costs a cold replica to tell an edit from an effect's own answer.
//!
//! Where a cell holds a newer value than the fact an effect fires for, the
//! effect is asked what it concluded there on either side of the merge. That
//! happens in the first commit after a pull, and may take no round trip more
//! than the same commit where nobody edited a cell: for one cell, and for a
//! hundred together.
//!
//! Native only, as the whole harness is. One test, since the count is of the
//! process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Relation as Named, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_query::{Any, AttributeQuery, InductiveRule, Term};
use dialog_remote_fs::FsAddress;
use dialog_remote_fs::simulation;
use dialog_repository::{
    Branch, ConnectedReplica, Download, LayerDeclaration, LayerType, RepositoryExt as _,
    SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use serde_json::json;

/// The documents upstream holds, each with a title, a body and a topic, whose
/// name lies apart from it in the tree.
const DOCUMENTS: usize = 1_500;

type Operator = Peer<VolatileSpace, Session>;

fn fact(the: &str, at: usize, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: format!("doc:{at}").parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::One,
    ))
}

/// The replica of `subject` served at `address`, as `operator` reaches it
/// through a contact, the peer `vault`.
async fn connect(
    address: SiteAddress,
    vault: &Did,
    subject: Did,
    operator: &Operator,
) -> Result<ConnectedReplica> {
    contact(vault)
        .add_address(address)
        .name("origin")
        .perform(operator)
        .await?;
    Ok(contact("origin")
        .connect()
        .repository(subject)
        .open()
        .perform(operator)
        .await?)
}

/// The durable layer the documents lie in, where they lie in one.
const LAYER: &str = "memory:notes";

/// Commit `changes` in the layer where the documents are `layered`, through a
/// stack, else on the branch alone.
async fn write(
    operator: &Operator,
    branch: &Branch,
    changes: Vec<Instruction>,
    layered: bool,
) -> Result<()> {
    let changes = changes.into_iter().collect::<Changes>();
    if layered {
        let stack = branch.stack().perform(operator).await?;
        let changes = changes.into_layer(LAYER.parse()?);
        stack.assert(changes).perform(operator).await?;
    } else {
        let transaction = branch.transaction().integrate(changes);
        transaction.commit().publish().perform(operator).await?;
    }
    branch.refresh(operator).await?;
    Ok(())
}

/// On a document's title, copies the name of its topic into `log/seen`, in the
/// layer where the documents are `layered`.
fn effect(layered: bool) -> Result<InductiveRule> {
    let field = |the: &str, kind: &str| match layered {
        true => json!({ "the": the, "as": kind, "in": LAYER }),
        false => json!({ "the": the, "as": kind }),
    };
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |of: &str, the: &str, kind: &str, name: &str| {
        json!({
            "assert": { "with": { "is": field(the, kind) } },
            "where": { "this": var(of), "is": var(name) }
        })
    };
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": field("log/seen", "text:") } },
        "when": [
            read("this", "doc/title", "text:", "on"),
            read("this", "doc/topic", "entity:", "topic"),
            read("topic", "topic/name", "text:", "seen")
        ]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("doc/title".into()),
    })?)
}

/// The round trips and the blocks of the first commit after a pull brought
/// the titles of `titled` documents, on a cold replica that wrote `edited` of
/// their cells itself, by later revisions.
async fn cost(titled: usize, edited: usize, pushed: bool, layered: bool) -> Result<(u64, u64)> {
    let seed = Seed::new(2225);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("newer-edit"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("newer-edit"));
    let files = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&files)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    let remote = connect(address.clone(), &vault, repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut facts = Vec::new();
    for at in 0..DOCUMENTS {
        facts.push(fact("doc/title", at, &format!("title {at}"))?);
        let topic = format!("topic:{at}");
        facts.push(Instruction::Assert(
            Fact {
                the: "doc/topic".parse()?,
                of: format!("doc:{at}").parse()?,
                is: Value::Entity(topic.parse()?),
            },
            Cardinality::One,
        ));
        facts.push(Instruction::Assert(
            Fact {
                the: "topic/name".parse()?,
                of: topic.parse()?,
                is: Value::String(format!("name {at:0>200}")),
            },
            Cardinality::One,
        ));
        facts.push(fact("doc/body", at, &format!("{at:0>200}"))?);
    }
    let commit = async |changes: Vec<Instruction>| {
        write(&operator, &upstream, changes, layered).await?;
        upstream.push().perform(&operator).await?.context("push")
    };
    if layered {
        let layer = LayerDeclaration::new(LAYER.parse()?, LayerType::Branch);
        let declared = upstream.transaction().assert(layer);
        declared.commit().publish().perform(&operator).await?;
        upstream.refresh(&operator).await?;
    }
    commit(facts).await?;
    let stored = upstream.transaction().assert(effect(layered)?);
    stored.commit().publish().perform(&operator).await?;
    upstream.refresh(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let joiner = Seed::new(9_225);
    let (session, peer) = joiner.session_with_peer().await;
    let claim = repository.access().claim(&repository);
    let access = claim.delegate(peer.did()).perform(&operator).await?;
    peer.access().save(access).perform(&session).await?;
    let replica = peer
        .space(joiner.name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect(address, &vault, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let pull = || branch.pull(Download::MinimalRanges).perform(&session);
    pull().await?.context("the replica adopts the head")?;
    branch.refresh(&session).await?;
    let write = |changes| write(&session, &branch, changes, layered);

    // The documents lie apart in the tree.
    let documents: Vec<usize> = (0..titled).map(|at| at * 13 + 100).collect();
    let titles = documents.iter().map(|at| fact("doc/title", *at, "pulled"));
    commit(titles.collect::<Result<_>>()?).await?;
    for save in 0..3 {
        write(vec![fact("doc/body", 9, &format!("own {save}"))?]).await?;
    }
    let edits = documents.iter().take(edited);
    let edits = edits.map(|at| fact("log/seen", *at, "Mine"));
    let mut edits = edits.collect::<Result<Vec<_>>>()?;
    edits.push(fact("doc/body", 9, "own")?);
    write(edits).await?;
    pull().await?.context("the replica merges")?;
    if pushed {
        branch.push().perform(&session).await?.context("push")?;
    }
    branch.refresh(&session).await?;

    simulation::lockstep(true);
    let trips = simulation::longest_chain();
    let gets = simulation::get_ledger();
    write(vec![fact("doc/body", 9, "after")?]).await?;
    let trips = simulation::longest_chain() - trips;
    let blocks = simulation::get_ledger().since(&gets).unique_blocks();
    simulation::lockstep(false);
    let stack = branch.stack().perform(&session).await?;
    let read = AttributeQuery::new(
        Term::from(Relation::from("log/seen".parse::<Named>()?)),
        Term::<Entity>::var("of"),
        Term::<Any>::var("is"),
        Term::<Vec<u8>>::blank(),
        Some(Cardinality::One),
    );
    let reader = stack.query();
    let rows = reader.select(read).perform(&session).try_vec().await?;
    let mine = Value::String("Mine".into());
    let kept = rows.iter().filter(|row| *row.is() == mine).count();
    assert_eq!(kept, edited, "every edit stays");
    Ok((trips, blocks))
}

#[tokio::test(start_paused = true)]
async fn it_asks_what_an_effect_concluded_at_no_round_trip() -> Result<()> {
    for (titled, layered) in [(1, false), (100, false), (1, true), (100, true)] {
        for pushed in [true, false] {
            let (trips, blocks) = cost(titled, 0, pushed, layered).await?;
            for edited in [1, titled] {
                let case = format!(
                    "{titled} titles, {edited} edits, pushed {pushed}, in a layer {layered}"
                );
                let asked = cost(titled, edited, pushed, layered).await?;
                assert!(
                    asked.0 <= trips,
                    "{case}: {asked:?} for {trips} trips and {blocks} blocks without an edit"
                );
            }
        }
    }
    Ok(())
}
