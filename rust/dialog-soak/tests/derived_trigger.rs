//! What one fact below a derived trigger costs the commit that reacts to
//! it, by how many rows the derived relation has (dialog-db/dialog-db#1398).
//!
//! Native only, as the whole harness is: requests are served in lockstep
//! under tokio's paused clock. One test, since the count is of the process.
//!
//! Counted once by hand with 60,000 titles, which take minutes to load: 4
//! round trips and 5 blocks in the primary, where it took 12 and 428.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, FetchBudget, Speculation, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, ConnectedReplica, Download, LayerDeclaration, LayerType, RepositoryExt as _,
    SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use serde_json::json;

type Operator = Peer<VolatileSpace, Session>;

const PRIMARY: &str = "memory:";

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

/// `the` of the document `at`, written into `layer`.
fn note(changes: &mut Changes, layer: &str, the: &str, at: usize, is: &str) -> Result<()> {
    let (the, of) = (the.parse()?, format!("doc:{at}").parse()?);
    let is = Value::String(is.into());
    match layer {
        PRIMARY => changes.associate(the, of, is, Cardinality::One),
        layer => changes.associate_in(layer.parse()?, the, of, is, Cardinality::One),
    }
    Ok(())
}

/// What `doc/label`, the trigger, is derived from.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Shape {
    /// The document's own title.
    Own,
    /// The title of a document it links to.
    Linked,
    /// How many titles the documents it links to have.
    Counted,
    /// As linked, where this many documents link to the one the pull changes.
    Hub(usize),
}

/// The rule `doc/label` is derived by.
fn label(shape: Shape) -> Result<DeductiveRule> {
    let read = |the: &str, kind: &str, of: &str, is: &str| {
        json!({
            "assert": { "with": { "value": { "the": the, "as": kind } } },
            "where": { "this": { "?": { "name": of } }, "value": { "?": { "name": is } } }
        })
    };
    let mut head = json!({
        "attribute": { "the": "doc/label", "as": "text:", "cardinality": "one" },
        "of": { "?": { "name": "this" } },
        "is": { "?": { "name": "is" } }
    });
    if shape == Shape::Counted {
        head["attribute"] = json!({ "the": "doc/label", "cardinality": "one" });
        head["fold"] = json!({ "apply": "count" });
    }
    let when = match shape {
        Shape::Own => json!([read("doc/title", "text:", "this", "is")]),
        Shape::Linked | Shape::Counted | Shape::Hub(_) => json!([
            read("doc/link", "entity:", "this", "to"),
            read("doc/title", "text:", "to", "is")
        ]),
    };
    let rule: DeduceDescriptor = serde_json::from_value(json!({ "deduce": [head], "when": when }))?;
    Ok(rule.compile()?)
}

/// On `doc/label`, copies the document's kind where it is not copied yet.
fn effect(shape: Shape) -> Result<InductiveRule> {
    let on = match shape {
        Shape::Counted => json!({ "the": "doc/label" }),
        Shape::Own | Shape::Linked | Shape::Hub(_) => json!({ "the": "doc/label", "as": "text:" }),
    };
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
        "when": [
            {
                "assert": { "with": { "on": on } },
                "where": { "this": { "?": { "name": "this" } }, "on": { "?": { "name": "on" } } }
            },
            {
                "assert": { "with": { "kind": { "the": "doc/kind", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "kind": { "?": { "name": "seen" } } }
            }
        ],
        "unless": [{
            "assert": { "with": { "seen": { "the": "log/seen", "as": "text:", "in": "memory:" } } },
            "where": { "this": { "?": { "name": "this" } }, "seen": { "?": { "name": "seen" } } }
        }]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("doc/label".into()),
    })?)
}

async fn write(branch: &Branch, operator: &Operator, changes: Changes) -> Result<()> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    stack
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// What a commit cost.
#[derive(Debug, Clone, Copy)]
struct Cost {
    trips: u64,
    blocks: u64,
}

async fn counted(branch: &Branch, operator: &Operator, changes: Changes) -> Result<Cost> {
    simulation::lockstep(true);
    let trips = simulation::longest_chain();
    let gets = simulation::get_ledger();
    write(branch, operator, changes).await?;
    let cost = Cost {
        trips: simulation::longest_chain() - trips,
        blocks: simulation::get_ledger().since(&gets).unique_blocks(),
    };
    simulation::lockstep(false);
    Ok(cost)
}

/// Where the titles are and how many there are.
#[derive(Debug, Clone, Copy)]
struct Case {
    shape: Shape,
    titles: usize,
    layers: usize,
    /// Whether every layer holds a title of every document, or the primary
    /// alone does.
    layered: bool,
    ahead: bool,
}

/// What the first commit costs after a pull that brought one title into
/// every layer, and the next, which writes a title itself.
async fn cost(at: u64, case: Case) -> Result<[Cost; 2]> {
    let seed = Seed::new(1398 + at);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("derived-trigger"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("derived-trigger"));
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

    let layers: Vec<String> = (0..case.layers)
        .map(|at| format!("memory:layer-{at}"))
        .collect();
    let mut transaction = upstream.transaction();
    for layer in &layers {
        let layer: Entity = layer.parse()?;
        transaction = transaction.assert(LayerDeclaration::new(layer, LayerType::Branch));
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut documents = Changes::new();
    for at in 0..case.titles {
        note(&mut documents, PRIMARY, "doc/kind", at, "kind")?;
        if case.shape != Shape::Own {
            let to = match case.shape {
                Shape::Hub(links) if (10..10 + links).contains(&at) => 8,
                _ => (at + 2) % case.titles,
            };
            let to = format!("doc:{to}").parse()?;
            let (the, of) = ("doc/link".parse()?, format!("doc:{at}").parse()?);
            documents.associate(the, of, Value::Entity(to), Cardinality::Many);
        }
        let title = format!("title {at:0>60}");
        if case.layered {
            for layer in &layers {
                note(&mut documents, layer, "doc/title", at, &title)?;
            }
        } else {
            note(&mut documents, PRIMARY, "doc/title", at, &title)?;
        }
    }
    for layer in &layers {
        note(&mut documents, layer, "doc/body", 0, "body")?;
    }
    write(&upstream, &operator, documents).await?;
    // The rules last: loading the documents then fires nothing.
    let rules = upstream.transaction().assert(label(case.shape)?);
    let rules = rules.assert(effect(case.shape)?);
    rules.commit().publish().perform(&operator).await?;
    let sync = async || -> Result<()> {
        let stack = upstream.stack().perform(&operator).await?;
        stack
            .sync(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        upstream.refresh(&operator).await?;
        Ok(())
    };
    sync().await?;

    let joiner = Seed::new(9_000 + at);
    let (session, peer) = joiner.session_with_peer().await;
    if !case.ahead {
        let queue = Provider::<Speculation>::execute(&session, ()).await;
        queue.set_budget(FetchBudget::ZERO);
    }
    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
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
    let one = |the: &str, at: usize| -> Result<Changes> {
        let mut changes = Changes::new();
        note(&mut changes, PRIMARY, the, at, "new")?;
        Ok(changes)
    };
    write(&branch, &session, one("doc/body", 9)?).await?;

    let mut titles = Changes::new();
    for layer in &layers {
        note(&mut titles, layer, "doc/title", 8, "pulled")?;
    }
    write(&upstream, &operator, titles).await?;
    sync().await?;
    pull().await?.context("the replica follows")?;
    branch.refresh(&session).await?;

    Ok([
        counted(&branch, &session, one("doc/kind", 7)?).await?,
        counted(&branch, &session, one("doc/title", case.titles / 2)?).await?,
    ])
}

/// The most a commit costs that a pull of one title in every layer came
/// before, and the most a title written after it does.
async fn bounded(sizes: &[usize], shapes: &[Shape]) -> Result<()> {
    let mut over = Vec::new();
    for &shape in shapes {
        // Read whole, as the relation was, 6,000 titles took 4, 65 and 87
        // round trips and 50, 99 and 132 blocks.
        let trips = match shape {
            Shape::Own => 2,
            Shape::Counted => 4,
            Shape::Linked | Shape::Hub(_) => 5,
        };
        for (layered, layers) in [(false, 1), (false, 3), (true, 1), (true, 3)] {
            for ahead in [true, false] {
                for (at, &titles) in sizes.iter().enumerate() {
                    let case = Case {
                        shape,
                        titles,
                        layers,
                        layered,
                        ahead,
                    };
                    let [pulled, written] = cost(at as u64, case).await?;
                    println!("{case:?}: {pulled:?}, then {written:?}");
                    // Each layer is read at the one title that came into it.
                    let blocks = 5 * layers as u64 + 2;
                    for (cost, trips, blocks) in [(pulled, trips, blocks), (written, 2, 5)] {
                        if cost.trips > trips || cost.blocks > blocks {
                            over.push(format!("{case:?}: {cost:?}, at most {trips}, {blocks}"));
                        }
                    }
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn it_costs_an_effect_the_same_whatever_the_relation_holds() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
    let shapes = [Shape::Own, Shape::Linked, Shape::Counted];
    bounded(&[20, 1_500, 6_000], &shapes).await?;

    // Who links to the document is one lookup for each that does, and they
    // are asked for together. More than 64 are not looked up one by one: the
    // relation is read whole, which looks a title up for each of its rows.
    // One after another these took 40 and 67 round trips.
    for (links, trips) in [(50, 8), (100, 20)] {
        for ahead in [true, false] {
            let case = Case {
                shape: Shape::Hub(links),
                titles: 6_000,
                layers: 1,
                layered: false,
                ahead,
            };
            let [pulled, written] = cost(0, case).await?;
            println!("{case:?}: {pulled:?}, then {written:?}");
            assert!(pulled.trips <= trips, "{case:?}: {pulled:?}");
        }
    }
    Ok(())
}
