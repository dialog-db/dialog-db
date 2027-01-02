//! A cold read and a cold commit end whatever number of requests the
//! transport carries at once, a browser's six over HTTP/1.1 or fewer.
//!
//! A reader may start requests and then wait for others: a merge steps its
//! inputs together, and one that has its row is not polled until the
//! others have theirs. Where the requests it left under way held every
//! connection, the program never ended (dialog-db/dialog-db#1383). What a
//! transport carries at once is less than the window of the scheduler that
//! block reads go through, so it is there that whoever waits drives what
//! was left.
//!
//! Native only, as the whole harness is: the simulated link runs under
//! tokio's paused clock, so a program that waits for what never comes is
//! told at once, by the clock running to its limit. One test, since the
//! link is of the process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::time::Duration;

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Fact, FetchBudget, Instruction, Selector, Speculation, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::{ConceptDescriptor, ConceptQuery, InductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_remote_fs::simulation::{self, NetworkShape};
use dialog_repository::{
    Branch, ConnectedReplica, Download, Repository, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::TryStreamExt as _;
use serde_json::json;
use tokio::time::timeout;

type Operator = Peer<VolatileSpace, Session>;

/// More than any of the programs takes by the simulated clock.
const LIMIT: Duration = Duration::from_secs(3_600);

/// The entities upstream holds.
const CELLS: usize = 3_000;

fn fact(the: &str, of: &str, is: Value) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is,
        },
        Cardinality::Many,
    ))
}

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

/// What a program reads the cells by: a number or a text, that one cell in
/// so many holds.
#[derive(Clone, Copy, Debug)]
struct Pick {
    text: bool,
    parts: usize,
}

const PICKS: [Pick; 3] = [
    Pick {
        text: false,
        parts: 3,
    },
    Pick {
        text: false,
        parts: 64,
    },
    Pick {
        text: true,
        parts: 3,
    },
];

impl Pick {
    fn relation(&self) -> String {
        format!(
            "cell/{}-{}",
            if self.text { "text" } else { "number" },
            self.parts
        )
    }

    fn held(&self, at: usize) -> Value {
        match self.text {
            true => Value::String(format!("role-{}", at % self.parts)),
            false => Value::UnsignedInt((at % self.parts) as u128),
        }
    }

    /// The cells it picks: those that hold what the second one does.
    fn count(&self) -> usize {
        (0..CELLS).filter(|at| at % self.parts == 1).count()
    }

    /// The cells it picks, each with its text.
    fn query(&self, cardinality: &str) -> Result<ConceptQuery> {
        let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
            "value": {
                "the": self.relation(),
                "as": if self.text { "text:" } else { "integer:" },
                "cardinality": cardinality
            },
            "width": { "the": "cell/width", "as": "text:", "cardinality": cardinality }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("value".into(), Term::Constant(self.held(1)));
        terms.insert("width".into(), Term::var("width"));
        Ok(ConceptQuery { predicate, terms })
    }

    /// What a commit writes for the effect of this pick to fire.
    fn command(&self) -> String {
        self.relation().replace("cell/", "command/")
    }

    /// On its command, the text of every cell it picks is stored again.
    fn effect(&self) -> Result<InductiveRule> {
        let premise = |the: String, of: &str, is: serde_json::Value| {
            json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                "where": { "of": { "?": { "name": of } }, "is": is }
            })
        };
        let one = if self.text { json!("role-1") } else { json!(1) };
        let seen = self.relation().replace("cell/", "seen/");
        Ok(serde_json::from_value(json!({
            "assert!": { "with": {
                "value": { "the": seen, "as": "Text", "cardinality": "many" }
            }},
            "when": [
                premise(self.relation(), "this", one),
                premise("cell/width".into(), "this", json!({ "?": { "name": "value" } })),
                premise(self.command(), "command", json!(true)),
            ]
        }))?)
    }
}

/// A served repository of [`CELLS`] entities and an effect for each pick.
struct Site {
    address: SiteAddress,
    vault: Did,
    repository: Repository<dialog_credentials::SignerCredential>,
    operator: Operator,
}

async fn site(seed: &Seed) -> Result<Site> {
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("limited"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("limited"));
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
    for at in 0..CELLS {
        let of = format!("cell:{:08x}", (at as u32).wrapping_mul(2_654_435_761));
        for pick in PICKS {
            facts.push(fact(&pick.relation(), &of, pick.held(at))?);
        }
        facts.push(fact(
            "cell/width",
            &of,
            Value::String(format!("{at:0>60}")),
        )?);
    }
    let mut transaction = upstream
        .transaction()
        .integrate(facts.into_iter().collect::<Changes>());
    for pick in PICKS {
        transaction = transaction.assert(pick.effect()?);
    }
    transaction.commit().publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;
    Ok(Site {
        address,
        vault,
        repository,
        operator,
    })
}

/// A replica of `site` that adopted its head and read nothing.
async fn replica(site: &Site, seed: &Seed, ahead: bool) -> Result<(Operator, Branch)> {
    let (session, peer) = seed.session_with_peer().await;
    if !ahead {
        let queue = Provider::<Speculation>::execute(&session, ()).await;
        queue.set_budget(FetchBudget::ZERO);
    }
    let access = site
        .repository
        .access()
        .claim(&site.repository)
        .delegate(peer.did())
        .perform(&site.operator)
        .await?;
    peer.access().save(access).perform(&session).await?;
    let replica = peer
        .space(seed.name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect(
        site.address.clone(),
        &site.vault,
        site.repository.did(),
        &session,
    )
    .await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("the replica adopts the head")?;
    Ok((session, branch))
}

#[derive(Clone, Copy, Debug)]
enum Program {
    /// A read of cells and their texts, of this cardinality.
    Read(&'static str),
    /// A commit that an effect answers by reading them.
    Commit,
}

/// How many rows `program` ends with, or facts its effect stored; `None`
/// where it has not ended by the [`LIMIT`].
async fn run(
    site: &Site,
    joiner: &Seed,
    (program, pick, ahead): (Program, Pick, bool),
    connections: usize,
) -> Result<Option<usize>> {
    let (session, branch) = replica(site, joiner, ahead).await?;
    simulation::configure(Some(NetworkShape {
        latency: Duration::from_millis(50),
        auth_latency: Duration::ZERO,
        bandwidth: None,
        connections: Some(connections),
    }));
    let ended = timeout(LIMIT, async {
        match program {
            Program::Read(cardinality) => {
                let rows: Vec<_> = branch
                    .query()
                    .select(pick.query(cardinality)?)
                    .perform(&session)
                    .try_collect()
                    .await?;
                Ok::<_, anyhow::Error>(rows.len())
            }
            Program::Commit => {
                let command = fact(&pick.command(), "command:1", Value::Boolean(true))?;
                branch
                    .transaction()
                    .integrate([command].into_iter().collect::<Changes>())
                    .commit()
                    .publish()
                    .perform(&session)
                    .await?;
                let seen = pick.relation().replace("cell/", "seen/");
                let stored = branch
                    .claims()
                    .select(Selector::new().the(seen.parse()?))
                    .perform(&session)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
                Ok(stored.len())
            }
        }
    })
    .await;
    simulation::configure(None);
    ended.ok().transpose()
}

/// Reads and commits of a replica that holds nothing but the head, over
/// two, four and six connections, reading ahead or not: each ends, with
/// every row.
#[tokio::test(start_paused = true)]
async fn it_ends_cold_reads_and_commits_over_few_connections() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
    simulation::configure(None);
    let seed = Seed::new(1_383);
    let _entropy: entropy::Seeded = seed.entropy();
    let site = site(&seed).await?;
    let mut wrong = Vec::new();
    let mut joiner = 1_383_000;
    for connections in [2, 4, 6] {
        for program in [Program::Read("many"), Program::Read("one"), Program::Commit] {
            for pick in PICKS {
                for ahead in [false, true] {
                    joiner += 1;
                    let cell = (program, pick, ahead);
                    let ended = run(&site, &Seed::new(joiner), cell, connections).await?;
                    if ended != Some(pick.count()) {
                        wrong.push((connections, cell, ended));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "each program ends with every row: {wrong:#?}"
    );
    Ok(())
}
