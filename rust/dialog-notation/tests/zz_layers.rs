//! What a range of the values of a one-valued relation costs a replica that
//! holds none of the database, beside what reading the whole relation costs
//! it: the round trips it waits for one after another and the blocks it asks
//! for.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer on either
//! platform is pinned in `dialog-query` (`attribute/query/only/way_tests.rs`).
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, apply};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress,
    Stack, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

static COUNTED: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// How many entities each relation has, over every layer.
static SIZE: AtomicUsize = AtomicUsize::new(2_000);
static NAMES: AtomicUsize = AtomicUsize::new(0);
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
fn size() -> usize { SIZE.load(Relaxed) }

/// `:v/near` numbers the entities in their own order, `:v/far` in another,
/// and `:v/state` holds one of two texts. The others are there where a site
/// is made with them.
const CLAIMS: &str = "
(claim (:c/k natural) :eg.c/k) (claim (:c/a* natural) :eg.c/a) (claim (:c/b natural) :eg.c/b) (claim (:c/far entity) :eg.c/far) (claim (:c/next* entity) :eg.c/next)
(claim (:m/a* natural) :eg.m/a) (claim (:m/t* natural) :eg.m/t) (claim (:m/r* entity) :eg.m/r) (claim (:m/one natural) :eg.m/one) (claim (:m/o* natural) :eg.m/o)
(deduce (?x :m/a* ?a) (?x :c/a* ?a)) (deduce (?x :m/t* ?a) (?x :c/a* ?a)) (deduce (?x :m/one ?a) (?x :c/b ?a))
(deduce (?x :m/o* ?a) (?x :c/a* ?a) (?a < 0))
(deduce (?x :m/r* ?y) (?x :c/next* ?y)) (deduce (?x :m/r* ?z) (?x :c/next* ?y) (?y :m/r* ?z))
";

/// The relations a site may have beside the three.
const MORE: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

type Operator = Peer<VolatileSpace, Session>;

struct Site {
    address: SiteAddress,
    vault: Did,
    repository: Repository<dialog_credentials::SignerCredential>,
    operator: Operator,
}

fn layer(at: usize) -> Result<Entity> {
    Ok(match at {
        0 => "memory:".parse()?,
        at => format!("memory:layer-{at}").parse()?,
    })
}

fn entity(at: usize) -> Result<Entity> {
    Ok(match NAMES.load(Relaxed) {
        0 => format!("p:{}", 1_000_000 + at),
        1 => format!("id:{at:05}"),
        2 => format!("thing:{at}"),
        n => format!("n{n}:{}", at * (2 * n + 1) % 1_000_003),
    }
    .parse()?)
}

fn entries(changes: &mut Changes, at: usize, layers: usize) -> Result<()> {
    for n in (at..size()).step_by(layers) {
        let number = |n: usize| Value::UnsignedInt(n as u128);
        let mut facts = vec![
            ("eg.c/k", number(n)),
            ("eg.c/a", number(n % 7)),
            ("eg.c/b", number(n % 7)),
            ("eg.c/far", Value::Entity(entity(n * 7_919 % size())?)),
        ];
        if n % 10 != 9 {
            facts.push(("eg.c/next", Value::Entity(entity(n + 1)?)));
        }
        for (the, is) in facts {
            changes.associate_in(layer(at)?, the.parse()?, entity(n)?, is, Cardinality::Many);
        }
    }
    Ok(())
}

/// A served repository of `layers` layers, which hold the facts between them.
async fn site(layers: usize) -> Result<Site> {
    site_with(layers, &[]).await
}

/// So is this, the first layer holding the relations of `more` too.
async fn site_with(layers: usize, more: &[&str]) -> Result<Site> {
    let seed = Seed::new(1_694 + layers as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("value-range-trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("value-range-trips"));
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
    let origin = contact(vault.clone());
    origin
        .clone()
        .add_address(address.clone())
        .name("origin")
        .perform(&operator)
        .await?;
    let remote = origin
        .connect()
        .repository(repository.did())
        .open()
        .perform(&operator)
        .await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    let mut author = Analyzer::new()?;
    let checked = check(&author, CLAIMS);
    assert_eq!(checked.refusals().next(), None);
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    entries(&mut own, 0, layers)?;
    for name in more {
        for at in 0..size() {
            let (the, is) = (format!("eg.v/{name}"), Value::UnsignedInt(at as u128));
            own.associate_in(layer(0)?, the.parse()?, entity(at)?, is, Cardinality::One);
        }
    }
    upstream
        .transact(async |transaction| {
            Ok::<_, dialog_repository::CommitError>(transaction.integrate(own.clone()))
        })
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    let stack = upstream.stack().perform(&operator).await?;
    if layers > 1 {
        let mut changes = Changes::new();
        for at in 1..layers {
            entries(&mut changes, at, layers)?;
        }
        stack.assert(changes).perform(&operator).await?;
    }
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    Ok(Site {
        address,
        vault,
        repository,
        operator,
    })
}

/// What a read costs: the round trips it waits for one after another, and the
/// blocks it asks for.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Cost {
    trips: u64,
    blocks: u64,
}

const NOTHING: Cost = Cost {
    trips: 0,
    blocks: 0,
};

/// A replica that has pulled the head of `site`, and nothing else of it.
struct Replica {
    branch: Branch,
    stack: Stack,
    session: Operator,
    analyzer: Analyzer,
}

impl Replica {
    async fn of(site: &Site, ahead: bool) -> Result<Self> {
        let joiner = Seed::new(9_380);
        let _entropy: entropy::Seeded = joiner.entropy();
        let (session, peer) = joiner.session_with_peer().await;
        if !ahead {
            let queue = Provider::<Speculation>::execute(&session, ()).await;
            queue.set_budget(FetchBudget::ZERO);
        }
        peer.access()
            .save(
                site.repository
                    .access()
                    .claim(&site.repository)
                    .delegate(peer.did())
                    .perform(&site.operator)
                    .await?,
            )
            .perform(&session)
            .await?;
        let replica = peer
            .space(joiner.name("replica"))
            .open()
            .perform(&session)
            .await?;
        let origin = contact(site.vault.clone());
        origin
            .clone()
            .add_address(site.address.clone())
            .name("origin")
            .perform(&session)
            .await?;
        let remote = origin
            .connect()
            .repository(site.repository.did())
            .open()
            .perform(&session)
            .await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = remote.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&session)
            .await?
            .context("the replica adopts the head")?;
        let stack = branch.stack().perform(&session).await?;
        let mut analyzer = Analyzer::new()?;
        let told = check(&analyzer, CLAIMS);
        analyzer.applied(&told);
        Ok(Self {
            branch,
            stack,
            session,
            analyzer,
        })
    }

    /// How many rows `asked` answers, and what it costs.
    async fn read(&self, asked: &str) -> Result<(usize, Cost)> {
        let checked = check(&self.analyzer, asked);
        assert_eq!(checked.refusals().next(), None, "{asked}");
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
        let answers = answer(&self.stack, &checked, &self.session).await;
        let cost = Cost {
            trips: simulation::longest_chain() - chain,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        };
        simulation::lockstep(false);
        let answered = answers.forms.into_iter().next().context("one form")?;
        let rows = answered
            .answered
            .map_err(|error| anyhow::anyhow!("{asked}: {error:?}"))?;
        Ok((rows.len(), cost))
    }
}

/// What `asked` costs a replica of `site` that holds nothing, which answers
/// `rows` rows. Asked again it costs nothing.
async fn cold(site: &Site, ahead: bool, asked: &str, rows: usize) -> Result<Cost> {
    let replica = Replica::of(site, ahead).await?;
    let (found, cost) = replica.read(asked).await?;
    assert_eq!(found, rows, "{asked}");
    assert_eq!(replica.read(asked).await?, (rows, NOTHING), "{asked}");
    Ok(cost)
}

#[tokio::test(start_paused = true)]
async fn zz_layers() -> Result<()> {
    let _alone = simulation::counting().await;
    let names: Vec<usize> = std::env::var("ZZ_NAMES").unwrap_or("0,1,2,3,4,5".into()).split(',').map(|n| n.parse().unwrap()).collect();
    let sizes: Vec<usize> = std::env::var("ZZ_SIZES").unwrap_or("1500,1800,1950,2000,2050,2100,2200,2600".into()).split(',').map(|n| n.parse().unwrap()).collect();
    for name in names {
        for size in &sizes {
            NAMES.store(name, Relaxed);
            SIZE.store(*size, Relaxed);
            let site = site(3).await?;
            for ahead in [false, true] {
                for read in ["(?x :m/a* ?a :in memory:layer-1)", "(?x :m/a* ?a :in memory:layer-2)", "(?x :m/a* ?a)", "(?x :m/a* ?a :in _)"] {
                    for below in [30, 200] {
                        let asked = format!("(select (?x :c/k ?k) (?k < {below}) {read})");
                        let replica = Replica::of(&site, ahead).await?;
                        let (rows, cost) = replica.read(&asked).await?;
                        println!("ZZ|{name}|{size}|{ahead}|{asked}|{rows}|{}|{}", cost.trips, cost.blocks);
                    }
                }
            }
        }
    }
    Ok(())
}
