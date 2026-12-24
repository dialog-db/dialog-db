//! What a merge costs that retracts one of two values a commit wrote
//! together (#1419): the round trips it waits for one after another, on a
//! replica that holds none of the tree but its root.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, FetchBudget, Instruction, Speculation, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, ConnectedReplica, Download, LayerDeclaration, LayerType, RepositoryExt as _,
    SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

const DOCUMENTS: usize = 1_500;
const LAYER: &str = "memory:notes";

type Operator = Peer<VolatileSpace, Session>;

fn fact(the: &str, of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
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

/// `red` and `blue`, or `values`, as tags of `cells` documents, spread over all.
fn tags(cells: usize, values: &[&str], layer: bool, asserted: bool) -> Result<Changes> {
    let mut changes = Changes::new();
    for cell in 0..cells {
        for value in values {
            let the = "doc/tag".parse()?;
            let of = format!("doc:{}", cell * (DOCUMENTS / cells)).parse()?;
            let is = Value::String((*value).into());
            let to = LAYER.parse::<Entity>()?;
            match (layer, asserted) {
                (false, true) => changes.associate(the, of, is, Cardinality::Many),
                (false, false) => changes.dissociate(the, of, is),
                (true, true) => changes.associate_in(to, the, of, is, Cardinality::Many),
                (true, false) => changes.dissociate_in(to, the, of, is),
            }
        }
    }
    Ok(changes)
}

fn body(at: usize, layer: bool, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let (the, of, is) = (
        "doc/body".parse()?,
        format!("doc:{at}").parse()?,
        Value::String(format!("{is} {at:0>200}")),
    );
    if layer {
        changes.associate_in(LAYER.parse::<Entity>()?, the, of, is, Cardinality::One);
    } else {
        changes.associate(the, of, is, Cardinality::One);
    }
    Ok(changes)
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
    Ok(())
}

async fn sync(branch: &Branch, operator: &Operator) -> Result<()> {
    branch.refresh(operator).await?;
    branch
        .stack()
        .perform(operator)
        .await?
        .sync(Download::MinimalRanges)
        .perform(operator)
        .await?;
    Ok(())
}

/// The trips and blocks of the sync in which a cold replica that wrote `own` commits
/// meets the retraction of one value of each of `cells`, `theirs` commits.
async fn cost(
    cells: usize,
    together: bool,
    layer: bool,
    ahead: bool,
    own: usize,
    theirs: usize,
    mine: bool,
    both: bool,
) -> Result<(u64, u64, usize)> {
    let seed = Seed::new(1419);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("retraction"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("retraction"));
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
    let bodies: Vec<Instruction> = (0..DOCUMENTS)
        .map(|at| fact("doc/body", &format!("doc:{at}"), &format!("{at:0>200}")))
        .collect::<Result<_>>()?;
    upstream
        .transaction()
        .integrate(bodies.into_iter().collect::<Changes>())
        .assert(LayerDeclaration::new(LAYER.parse()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut all = Changes::new();
    for at in 0..DOCUMENTS {
        all.associate_in(
            LAYER.parse::<Entity>()?,
            "doc/body".parse()?,
            format!("doc:{at}").parse()?,
            Value::String(format!("{at:0>200}")),
            Cardinality::One,
        );
    }
    write(&upstream, &operator, all).await?;
    if together {
        write(
            &upstream,
            &operator,
            tags(cells, &["red", "blue"], layer, true)?,
        )
        .await?;
    } else {
        // A commit a cell, and others of their own between.
        for cell in 0..cells {
            let mut one = Changes::new();
            for value in ["red", "blue"] {
                let of = format!("doc:{}", cell * (DOCUMENTS / cells)).parse()?;
                let is = Value::String(value.into());
                if layer {
                    one.associate_in(
                        LAYER.parse::<Entity>()?,
                        "doc/tag".parse()?,
                        of,
                        is,
                        Cardinality::Many,
                    );
                } else {
                    one.associate("doc/tag".parse()?, of, is, Cardinality::Many);
                }
            }
            for extra in 0..20 {
                one.associate(
                    "doc/extra".parse()?,
                    format!("x:{cell}-{extra}").parse()?,
                    Value::String("e".repeat(200)),
                    Cardinality::Many,
                );
                if layer {
                    one.associate_in(
                        LAYER.parse::<Entity>()?,
                        "doc/extra".parse()?,
                        format!("x:{cell}-{extra}").parse()?,
                        Value::String("e".repeat(200)),
                        Cardinality::Many,
                    );
                }
            }
            write(&upstream, &operator, one).await?;
        }
    }
    // History the retraction does not touch stands between.
    for at in 0..30 {
        write(&upstream, &operator, body(at * 7, layer, "later")?).await?;
    }
    sync(&upstream, &operator).await?;

    let joiner = Seed::new(9_419);
    let (session, peer) = joiner.session_with_peer().await;
    if !ahead {
        Provider::<Speculation>::execute(&session, ())
            .await
            .set_budget(FetchBudget::ZERO);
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
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("adopts")?;
    let red = || tags(cells, &["red"], layer, false);
    if mine {
        write(&branch, &session, red()?).await?;
    } else {
        write(&upstream, &operator, red()?).await?;
    }
    if both {
        write(&branch, &session, red()?).await?;
    }
    for at in 0..own {
        write(&branch, &session, body(1000 + at, layer, "own")?).await?;
    }
    for at in 0..theirs {
        write(&upstream, &operator, body(500 + at, layer, "theirs")?).await?;
    }
    sync(&upstream, &operator).await?;
    branch.refresh(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    simulation::lockstep(true);
    let trips = simulation::longest_chain();
    let gets = simulation::get_ledger();
    stack
        .sync(Download::MinimalRanges)
        .perform(&session)
        .await?;
    let trips = simulation::longest_chain() - trips;
    let blocks = simulation::get_ledger().since(&gets).unique_blocks();
    simulation::lockstep(false);
    // How many cells still hold blue.
    let blue = {
        use dialog_query::attribute::Relation;
        use dialog_query::{AttributeQuery, Output as _, Term};
        branch.refresh(&session).await?;
        let at = if layer {
            LAYER.parse::<Entity>()?
        } else {
            dialog_corpus::MEMORY.parse()?
        };
        let query = AttributeQuery::from(
            Term::<Relation>::from(Relation::from(
                "doc/tag".parse::<dialog_corpus::Relation>()?,
            ))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
        )
        .with_layer(Term::Constant(Value::Entity(at)));
        branch
            .stack()
            .perform(&session)
            .await?
            .query()
            .select(query)
            .perform(&session)
            .try_vec()
            .await?
            .len()
    };
    Ok((trips, blocks, blue))
}

#[tokio::test(start_paused = true)]
async fn it_counts() -> Result<()> {
    for (mine, both) in [(false, true)] {
        for (own, theirs) in [(1, 0), (4, 14), (14, 4)] {
            for layer in [false, true] {
                for cells in [1, 10, 100] {
                    let mut line = format!(
                        "{} own {own:2} theirs {theirs:2} {} cells {cells:3}:",
                        if mine { "ours  " } else { "theirs" },
                        if layer { "layer  " } else { "primary" }
                    );
                    for ahead in [false, true] {
                        for together in [false, true] {
                            let (trips, blocks, left) =
                                cost(cells, together, layer, ahead, own, theirs, mine, both)
                                    .await?;
                            line += &format!(
                                "  {}{} {trips} trips {blocks} blocks left {left}",
                                if ahead { "ahead" } else { "demand" },
                                if together { " ONE" } else { " EACH" }
                            );
                        }
                    }
                    println!("{line}");
                }
            }
        }
    }
    Ok(())
}
