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
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{Any, AttributeQuery, Claim, DeductiveRule, InductiveRule, Term};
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
use serde_json::{Value as Json, json};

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

/// Commit `changes`, of the layer where they are `layered`, on `branch`:
/// through a stack where it is `stacked`.
async fn write(
    operator: &Operator,
    branch: &Branch,
    changes: Vec<Instruction>,
    [layered, stacked]: [bool; 2],
) -> Result<()> {
    let mut changes = changes.into_iter().collect::<Changes>();
    if layered {
        changes = changes.into_layer(LAYER.parse()?);
    }
    if stacked {
        let stack = branch.stack().perform(operator).await?;
        stack.assert(changes).perform(operator).await?;
    } else {
        let transaction = branch.transaction().integrate(changes);
        transaction.commit().publish().perform(operator).await?;
    }
    branch.refresh(operator).await?;
    Ok(())
}

/// `the` in the layer where the documents are `layered`.
fn field(the: &str, kind: &str, layered: bool) -> Json {
    match layered {
        true => json!({ "the": the, "as": kind, "in": LAYER }),
        false => json!({ "the": the, "as": kind }),
    }
}

/// Knows a document of the layer by its title, as long as it has no tag.
fn knows() -> Result<DeductiveRule> {
    let read = |the: &str, value: Json| {
        json!({
            "assert": { "with": { "is": field(the, "text:", true) } },
            "where": { "this": { "?": { "name": "this" } }, "is": value }
        })
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "known": field("doc/known", "text:", true) } },
        "when": [read("doc/title", json!({ "?": { "name": "known" } }))],
        "unless": [read("doc/tag", json!({ "?": {} }))]
    }))?;
    Ok(rule.compile()?)
}

/// On what `on` says of a document, copies the name of its topic into `log/seen`, in the
/// layer where the documents are `layered`.
fn effect(on: &str, layered: bool) -> Result<InductiveRule> {
    let field = |the: &str, kind: &str| field(the, kind, layered);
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
            read("this", on, "text:", "on"),
            read("this", "doc/topic", "entity:", "topic"),
            read("topic", "topic/name", "text:", "seen")
        ]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(on.into()),
    })?)
}

/// The documents a pull brings something of: they lie apart in the tree.
fn documents(count: usize) -> impl Iterator<Item = usize> {
    (0..count).map(|at| at * 13 + 100)
}

/// A replica with the documents, and a cold one that has pulled them.
struct Shared {
    operator: Operator,
    upstream: Branch,
    session: Operator,
    branch: Branch,
    _entropy: entropy::Seeded,
}

/// The two, with the effect. Where some documents are `tagged`, it runs for
/// what a rule knows, and else for a title.
async fn shared(layered: bool, tagged: Option<usize>) -> Result<Shared> {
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
    for at in documents(tagged.unwrap_or_default()) {
        facts.push(fact("doc/tag", at, "hidden")?);
    }
    if layered {
        let layer = LayerDeclaration::new(LAYER.parse()?, LayerType::Branch);
        let declared = upstream.transaction().assert(layer);
        declared.commit().publish().perform(&operator).await?;
        upstream.refresh(&operator).await?;
    }
    write(&operator, &upstream, facts, [layered, layered]).await?;
    let on = tagged.map_or("doc/title", |_| "doc/known");
    let mut stored = upstream.transaction().assert(effect(on, layered)?);
    if tagged.is_some() {
        stored = stored.assert(&knows()?);
    }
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
    let pull = branch.pull(Download::MinimalRanges).perform(&session);
    pull.await?.context("the replica adopts the head")?;
    branch.refresh(&session).await?;
    Ok(Shared {
        operator,
        upstream,
        session,
        branch,
        _entropy,
    })
}

/// The round trips and the blocks of the first commit after a pull took the
/// tag off `shown` documents of a layer, on a cold replica that held them long
/// before and wrote nothing into the layer. A rule knows a document once it has
/// no tag, and the effect runs for what the rule knows; the peer then edited
/// `edited` of the cells. Where it `read`, it had read the layer since the pull.
async fn known_again(shown: usize, edited: usize, read: bool) -> Result<(u64, u64)> {
    let Shared {
        operator,
        upstream,
        session,
        branch,
        _entropy,
    } = shared(true, Some(shown)).await?;
    // What arrives is told from where its own commit stood.
    let own = vec![fact("doc/body", 9, "own")?];
    write(&session, &branch, own, [false, true]).await?;
    let untagged = documents(shown).map(|at| {
        let Instruction::Assert(fact, _) = fact("doc/tag", at, "hidden")? else {
            unreachable!("a fact is asserted")
        };
        Ok(Instruction::Retract(fact))
    });
    let untagged = untagged.collect::<Result<_>>()?;
    write(&operator, &upstream, untagged, [true, true]).await?;
    let edits = documents(edited).map(|at| fact("log/seen", at, "Mine"));
    let mut edits = edits.collect::<Result<Vec<_>>>()?;
    edits.push(fact("doc/body", 9, "theirs")?);
    write(&operator, &upstream, edits, [true, true]).await?;
    upstream.push().perform(&operator).await?.context("push")?;
    let pull = branch.pull(Download::MinimalRanges).perform(&session);
    pull.await?.context("the replica merges")?;
    branch.refresh(&session).await?;
    if read {
        for the in [
            "doc/title",
            "doc/tag",
            "log/seen",
            "doc/body",
            "topic/name",
            "doc/topic",
        ] {
            seen(&session, &branch, the).await?;
        }
    }
    after(&session, &branch, [false, true], edited).await
}

/// The round trips and the blocks of the first commit after a pull brought
/// the titles of `titled` documents, on a cold replica that wrote `edited` of
/// their cells itself, by later revisions.
async fn cost(titled: usize, edited: usize, pushed: bool, layered: bool) -> Result<(u64, u64)> {
    let Shared {
        operator,
        upstream,
        session,
        branch,
        _entropy,
    } = shared(layered, None).await?;
    let place = [layered, layered];
    let titles = documents(titled).map(|at| fact("doc/title", at, "pulled"));
    let titles = titles.collect::<Result<_>>()?;
    write(&operator, &upstream, titles, place).await?;
    upstream.push().perform(&operator).await?.context("push")?;
    let write = |changes| write(&session, &branch, changes, place);
    for save in 0..3 {
        write(vec![fact("doc/body", 9, &format!("own {save}"))?]).await?;
    }
    let edits = documents(edited).map(|at| fact("log/seen", at, "Mine"));
    let mut edits = edits.collect::<Result<Vec<_>>>()?;
    edits.push(fact("doc/body", 9, "own")?);
    write(edits).await?;
    let pull = branch.pull(Download::MinimalRanges).perform(&session);
    pull.await?.context("the replica merges")?;
    if pushed {
        branch.push().perform(&session).await?.context("push")?;
    }
    branch.refresh(&session).await?;

    after(&session, &branch, place, edited).await
}

/// The facts of `the` that a stack over `branch` reads.
async fn seen(session: &Operator, branch: &Branch, the: &str) -> Result<Vec<Claim>> {
    let stack = branch.stack().perform(session).await?;
    let read = AttributeQuery::new(
        Term::from(Relation::from(the.parse::<Named>()?)),
        Term::<Entity>::var("of"),
        Term::<Any>::var("is"),
        Term::<Vec<u8>>::blank(),
        Some(Cardinality::One),
    );
    let reader = stack.query();
    Ok(reader.select(read).perform(session).try_vec().await?)
}

/// What the next commit costs, a write that fires nothing itself. Every edit
/// stands after it.
async fn after(
    session: &Operator,
    branch: &Branch,
    place: [bool; 2],
    edited: usize,
) -> Result<(u64, u64)> {
    simulation::lockstep(true);
    let trips = simulation::longest_chain();
    let gets = simulation::get_ledger();
    let changes = vec![fact("doc/body", 9, "after")?];
    write(session, branch, changes, place).await?;
    let trips = simulation::longest_chain() - trips;
    let blocks = simulation::get_ledger().since(&gets).unique_blocks();
    simulation::lockstep(false);
    let rows = seen(session, branch, "log/seen").await?;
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

/// An effect that a pull runs for a fact the layer held long before asks whose
/// layer that is, beside what the commit waits for. The bounds are what the
/// commit took when it did not ask, and wrote over the edits.
#[tokio::test(start_paused = true)]
async fn it_asks_whose_layer_an_old_fact_is_of_at_no_round_trip() -> Result<()> {
    let cases = [
        (1, 0, false, 2),
        (1, 1, false, 2),
        (100, 0, false, 4),
        (100, 100, false, 6),
        (1, 0, true, 1),
        (1, 1, true, 1),
        (100, 0, true, 3),
        (100, 100, true, 5),
    ];
    for (shown, edited, read, bound) in cases {
        let (trips, blocks) = known_again(shown, edited, read).await?;
        assert!(
            trips <= bound,
            "{shown} known again, {edited} edits, read before {read}: \
             {trips} trips and {blocks} blocks, for {bound} trips"
        );
    }
    Ok(())
}
