//! What a range of the values of a one-valued relation costs a replica that
//! holds none of the database, beside what reading the whole relation costs
//! it: the round trips it waits for one after another and the blocks it asks
//! for.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer on either
//! platform is pinned in `dialog-query` (`attribute/query/only/way_tests.rs`).
#![cfg(not(target_arch = "wasm32"))]
#![allow(unused_crate_dependencies)]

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
fn size() -> usize {
    SIZE.load(Relaxed)
}

/// `:v/near` numbers the entities in their own order, `:v/far` in another,
/// and `:v/state` holds one of two texts. The others are there where a site
/// is made with them.
const CLAIMS: &str = "
(concept :c/k :the eg.c/k :as natural) (concept :c/a :the eg.c/a :as natural) (concept :c/b :the eg.c/b :as natural) (concept :c/far :the eg.c/far :as entity) (concept :c/next :the eg.c/next :as entity)
(concept :m/a :the eg.m/a :as natural) (concept :m/t :the eg.m/t :as natural) (concept :m/r :the eg.m/r :as entity) (concept :m/one :the eg.m/one :as natural) (concept :m/o :the eg.m/o :as natural)
(rule (deduce (?x :m/a* ?a)) (?x :c/a* ?a)) (rule (deduce (?x :m/t* ?a)) (?x :c/a* ?a)) (rule (deduce (?x :m/one ?a)) (?x :c/b ?a))
(rule (deduce (?x :m/o* ?a)) (?x :c/a* ?a) (?a < 0))
(concept :c/t :the eg.c/t :as natural) (concept :m/far :the eg.m/far :as entity) (concept :m/small :the eg.m/small :as natural) (concept :m/top :the eg.m/top :as natural)
(concept :m/p :the eg.m/p :as natural) (rule (deduce (?x :m/p* ?a)) (?x :c/a* ?a :in memory:))
(rule (deduce (?x :m/far* ?y)) (?x :c/far* ?y)) (rule (deduce (?x :m/small* ?a)) (?x :c/a* ?a) (?a < 3)) (rule (deduce (?x :m/top (max ?a))) (?x :c/a* ?a))
(rule (deduce (?x :m/r* ?y)) (?x :c/next* ?y)) (rule (deduce (?x :m/r* ?z)) (?x :c/next* ?y) (?y :m/r* ?z))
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

static SHAPE: AtomicUsize = AtomicUsize::new(0);

/// Shape 0 splits the entities between the layers. In 1 the primary holds
/// every entity and each other layer every fortieth. In 2 each holds all. In
/// 3 the others hold many facts of every fortieth.
fn entries(changes: &mut Changes, at: usize, layers: usize) -> Result<()> {
    if SHAPE.load(Relaxed) == 3 && at > 0 {
        for n in (0..size()).step_by(40) {
            for more in 0..100u128 {
                for the in ["eg.m/p", "eg.c/b"] {
                    let is = Value::UnsignedInt(1_000 + more);
                    changes.associate_in(
                        layer(at)?,
                        the.parse()?,
                        entity(n)?,
                        is,
                        Cardinality::Many,
                    );
                }
            }
        }
        return Ok(());
    }
    let (from, step) = match (SHAPE.load(Relaxed), at) {
        (0, at) => (at, layers),
        (1 | 3, 0) | (2, _) => (0, 1),
        (_, at) => (at, 40),
    };
    for n in (from..size()).step_by(step) {
        let number = |n: usize| Value::UnsignedInt(n as u128);
        let mut facts = vec![
            ("eg.c/k", number(n)),
            ("eg.c/a", number(n % 7)),
            ("eg.c/b", number(n % 7)),
            ("eg.c/t", number(n * 31 % 1_000)),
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

/// The numbers of a run, the same in every one.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 20) as usize % sides
    }
}

const PINNED: [&str; 14] = [
    "(?x :c/a* ?w) (?x :m/far ?y) (?y :c/a* ?a :in memory:layer-1)",
    "(?x :c/a* ?w) (?x :m/far ?y)",
    "(?x :c/a* ?w) (?x :m/far ?y) (?y :c/a* ?a)",
    "(?y :m/a* ?a :in memory:layer-1) (?x :c/far ?y) (?x :c/t ?t)",
    "(?x :c/far ?y) (?x :c/t ?t)",
    "(?x :c/t ?t) (?x :m/far ?y) (?y :m/small ?a :in memory:layer-1) (?x :m/top ?b)",
    "(?x :c/t ?t) (?x :m/far ?y) (?x :m/top ?b)",
    "(?x :c/far ?y) (?y :m/a* ?a :in ?l) (?x :c/t ?t :in ?l)",
    "(?x :c/far ?y) (?y :m/p* ?a :in memory:)",
    "(?x :c/far ?y) (?y :c/b* ?a :in memory:)",
    "(?x :c/a* ?w) (?x :c/far ?y) (?y :m/p* ?a :in memory:)",
    "(?x :c/k ?k) (?k < 200) (?x :m/a* ?a :in memory:layer-1)",
    "(?x :c/k ?k) (?k < 700) (?x :m/far ?y) (?y :c/a* ?a)",
    "(?x :c/far ?y) (?y :c/a* ?a :in memory:layer-1)",
];

/// Two to four premises about `?x`, and about the `?y` it points at.
fn asked(seed: u64) -> String {
    if let Some(pinned) = PINNED.get(seed as usize) {
        return format!("(select {pinned})");
    }
    let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let layers = [
        "",
        "",
        "",
        " :in memory:layer-1",
        " :in memory:layer-1",
        " :in memory:layer-2",
        " :in ?l",
        " :in ?l",
        " :in _",
        " :in memory:",
    ];
    let numbers = [
        "c/a*", "c/t", "c/k", "c/b*", "m/a*", "m/a*", "m/small*", "m/top", "m/one", "m/p*",
    ];
    let mut premises = Vec::new();
    let far = ["c/far", "m/far", "m/far*"][dice.roll(3)];
    premises.push(format!("(?x :{far} ?y{})", layers[dice.roll(10)]));
    for at in 0..1 + dice.roll(3) {
        let of = ["y", "x", "y"][dice.roll(3)];
        premises.push(format!(
            "(?{of} :{} ?v{at}{})",
            numbers[dice.roll(10)],
            layers[dice.roll(10)]
        ));
    }
    if dice.roll(4) == 0 {
        premises.push("(?x :c/k ?n) (?n < 300)".into());
    }
    let turn = dice.roll(premises.len());
    premises.rotate_left(turn);
    format!("(select {})", premises.join(" "))
}

#[tokio::test(start_paused = true)]
async fn zz_layers() -> Result<()> {
    let _alone = simulation::counting().await;
    let seeds: u64 = std::env::var("ZZ_SEEDS").unwrap_or("80".into()).parse()?;
    for shape in 0..4 {
        SHAPE.store(shape, Relaxed);
        let site = site(std::env::var("ZL").unwrap_or("3".into()).parse()?).await?;
        for seed in 0..seeds {
            for ahead in [false, true] {
                let asked = asked(seed);
                let replica = Replica::of(&site, ahead).await?;
                if check(&replica.analyzer, &asked).refusals().next().is_some() {
                    println!("REFUSED {asked}");
                    continue;
                }
                let (rows, cost) = replica.read(&asked).await?;
                let bytes = simulation::tally().total().1;
                println!(
                    "ZZ|{shape}|{seed}|{ahead}|{asked}|{rows}|{}|{}|{bytes}",
                    cost.trips, cost.blocks
                );
            }
        }
    }
    Ok(())
}
