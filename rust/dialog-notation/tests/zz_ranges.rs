//! For counting only, never to land. Random databases read cold on demand,
//! cold ahead, by a replica that holds some of it, and asked again:
//!
//! `FROM=6 TO=6 cargo test -p dialog-notation --test suite -- \
//!   zz_ranges::zz_ranges --nocapture --test-threads 1`
//!
//! Each `ZR` line gives trips/blocks of: all rows on demand, all ahead, the
//! warm replica, it again, the first row on demand and ahead, the first 20 on
//! demand and ahead. Compare the lines of two trees. `zz_big` (`BIG=50000`)
//! and `zz_edges` count one row of a large relation.
#![cfg(not(target_arch = "wasm32"))]
#![allow(dead_code)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, Step, StoredRules, answer, apply, check};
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
use futures_util::StreamExt as _;
use std::pin::pin;

/// How many entities each relation has, over every layer.
const SIZE: usize = 6_000;

/// `:v/near` numbers the entities in their own order, `:v/far` in another,
/// and `:v/state` holds one of two texts. The others are there where a site
/// is made with them.
const CLAIMS: &str = "
(claim (:v/near natural) :eg.v/near)
(claim (:v/far natural) :eg.v/far)
(claim (:v/state text) :eg.v/state)
(claim (:v/a natural) :eg.v/a)
(claim (:v/b natural) :eg.v/b)
(claim (:v/c natural) :eg.v/c)
(claim (:v/d natural) :eg.v/d)
(claim (:v/e natural) :eg.v/e)
(claim (:v/f natural) :eg.v/f)
";

/// The relations a site may have beside the three.
const MORE: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

type Operator = Peer<VolatileSpace, Session>;

struct Site {
    claims: &'static str,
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

/// The place of the entity that `:v/far` gives the number `at`.
fn far(at: usize) -> usize {
    (at * 7_919) % SIZE
}

fn entity(at: usize) -> Result<Entity> {
    Ok(format!("p:{}", 1_000_000 + at).parse()?)
}

/// The facts of layer `at` of `layers`, which hold the numbers in turn.
fn entries(changes: &mut Changes, at: usize, layers: usize) -> Result<()> {
    for number in (at..SIZE).step_by(layers) {
        let state = if number % 2 == 0 { "open" } else { "done" };
        for (the, of, is) in [
            ("eg.v/near", number, Value::UnsignedInt(number as u128)),
            ("eg.v/far", far(number), Value::UnsignedInt(number as u128)),
            ("eg.v/state", number, Value::String(state.into())),
        ] {
            changes.associate_in(layer(at)?, the.parse()?, entity(of)?, is, Cardinality::One);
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
    site_of(
        seed,
        CLAIMS,
        layers,
        |own, at| {
            entries(own, at, layers)?;
            for name in more.iter().filter(|_| at == 0) {
                for at in 0..SIZE {
                    let (the, is) = (format!("eg.v/{name}"), Value::UnsignedInt(at as u128));
                    own.associate_in(layer(0)?, the.parse()?, entity(at)?, is, Cardinality::One);
                }
            }
            Ok(())
        },
        &[],
    )
    .await
}

/// A served repository of `seed` that says `claims`, each of its `layers`
/// layers holding the facts that `entries` gives for it.
async fn site_of(
    seed: Seed,
    claims: &'static str,
    layers: usize,
    entries: impl Fn(&mut Changes, usize) -> Result<()>,
    rounds: &[Changes],
) -> Result<Site> {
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
    let checked = check(&author, &upstream, claims, &operator).await?;
    assert_eq!(checked.refusals().next(), None);
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    entries(&mut own, 0)?;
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
            entries(&mut changes, at)?;
        }
        stack.assert(changes).perform(&operator).await?;
    }
    for round in rounds {
        let stack = upstream.stack().perform(&operator).await?;
        stack.assert(round.clone()).perform(&operator).await?;
        upstream.refresh(&operator).await?;
    }
    let stack = upstream.stack().perform(&operator).await?;
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    Ok(Site {
        claims,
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
        let told = check(&analyzer, StoredRules::None, site.claims, &session).await?;
        analyzer.applied(&told);
        Ok(Self {
            branch,
            stack,
            session,
            analyzer,
        })
    }

    /// How many rows `asked` answers, and what it costs.
    async fn read(&self, asked: &str) -> Result<(Vec<String>, Cost)> {
        let checked = check(&self.analyzer, StoredRules::None, asked, &self.session).await?;
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("refused: {}", refused.message);
        }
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
        let mut rows: Vec<String> = rows.iter().map(|row| row.to_string()).collect();
        rows.sort();
        Ok((rows, cost))
    }
}

impl Replica {
    /// What the first `wanted` rows of `asked` cost a reader that stops there.
    async fn read_first(&self, asked: &str, wanted: usize) -> Result<Cost> {
        let checked = check(&self.analyzer, StoredRules::None, asked, &self.session).await?;
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("refused: {}", refused.message);
        }
        let query = checked.steps().iter().find_map(|step| match step {
            Step::Query(query) => Some(query),
            _ => None,
        });
        let query = query.context("a query")?;
        let mut layer = self.stack.query();
        for rule in query.rules().iter() {
            layer = layer.with(rule.clone());
        }
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
        {
            let read = layer.select(query.select.clone()).perform(&self.session);
            let mut read = pin!(read);
            for _ in 0..wanted {
                if read.next().await.transpose()?.is_none() {
                    break;
                }
            }
        }
        let cost = Cost {
            trips: simulation::longest_chain() - chain,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        };
        simulation::lockstep(false);
        Ok(cost)
    }
}

/// A reader that takes the first row of a value that many entities have, and
/// stops, has not fetched the relation for it. Nor has one that asks for few
/// rows whose cells lie side by side: it reads the leaves they are in, and
const PROBE: &str = "
(claim (:v/n natural) :eg.v/n)
(claim (:v/f float) :eg.v/f)
(claim (:v/i integer) :eg.v/i)
(claim (:v/s text) :eg.v/s)
(claim (:v/b natural) :eg.v/b)
(claim (:v/g natural) :eg.v/g)
(claim (:v/m* natural) :eg.v/m)
(claim (:v/d* natural) :eg.v/d)
(deduce (?x :v/d* ?b) (?x :v/b ?b))
";
struct R(u64);
impl R {
    fn n(&mut self, m: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % m
    }
}
fn value(r: &mut R, the: &str, size: u64) -> Value {
    match the {
        "n" | "b" => Value::UnsignedInt(r.n(size) as u128),
        "m" | "g" => Value::UnsignedInt(r.n(7) as u128),
        "i" => Value::SignedInt(r.n(size) as i128 - (size / 2) as i128),
        "f" => match r.n(30) {
            0 => Value::Float(f64::INFINITY),
            1 => Value::Float(f64::NEG_INFINITY),
            2 => Value::Float(-0.0),
            3 => Value::Float(0.0),
            4 => Value::UnsignedInt(r.n(size) as u128),
            5 => Value::Float(1.0e300),
            _ => Value::Float(r.n(size * 4) as f64 / 4.0 - (size / 2) as f64),
        },
        _ => Value::String(format!("t{:05}", r.n(size))),
    }
}
/// Rounds of writes that leave older candidates standing, and take some away.
fn rounds(seed: u64, size: u64, layers: usize) -> Result<(Changes, Vec<Changes>)> {
    let mut r = R(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut held: Vec<(usize, &str, u64, Value)> = vec![];
    let mut all = vec![];
    for round in 0..4 {
        let mut c = Changes::new();
        for of in 0..size {
            for the in ["n", "f", "i", "s", "b", "g", "m"] {
                if round > 0 && r.n(5) > 0 {
                    continue;
                }
                if round == 0 && r.n(12) == 0 {
                    continue;
                }
                // The first commit goes to the primary, by one that knows no layer.
                let at = if round == 0 {
                    0
                } else {
                    r.n(layers as u64) as usize
                };
                let is = value(&mut r, the, size);
                let one = r.n(3) == 0;
                let cardinality = match one {
                    true => Cardinality::One,
                    false => Cardinality::Many,
                };
                held.push((at, the, of, is.clone()));
                c.associate_in(
                    layer(at)?,
                    format!("eg.v/{the}").parse()?,
                    entity(of as usize)?,
                    is,
                    cardinality,
                );
            }
        }
        if round > 1 {
            for _ in 0..size / 4 {
                let (at, the, of, is) = held[r.n(held.len() as u64) as usize].clone();
                c.dissociate_in(
                    layer(at)?,
                    format!("eg.v/{the}").parse()?,
                    entity(of as usize)?,
                    is,
                );
            }
        }
        all.push(c);
    }
    let first = all.remove(0);
    Ok((first, all))
}
fn asked(r: &mut R, size: u64) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    let h = size / 2;
    let bound = |r: &mut R, the: &str, at: u64| match the {
        "n" | "b" => format!("{at}"),
        "i" => format!("{}", at as i64 - h as i64),
        "f" => match r.n(6) {
            0 => "0.0".into(),
            1 => "-0.0".into(),
            2 => "1.0e300".into(),
            3 => "-1.0e300".into(),
            _ => format!("{}.25", at as i64 - h as i64),
        },
        _ => format!("\"t{at:05}\""),
    };
    for the in ["n", "i", "f", "s"] {
        for width in [1, 8, size / 30, size / 6, size / 2, size * 9 / 10] {
            let from = r.n(size - width.min(size - 1));
            let (lo, hi) = (["<", "<="][r.n(2) as usize], ["<", "<="][r.n(2) as usize]);
            let (a, b) = (bound(r, the, from), bound(r, the, from + width));
            let range = match r.n(4) {
                0 => format!("(?v {hi} {b})"),
                1 => format!("({a} {lo} ?v)"),
                _ => format!("({a} {lo} ?v) (?v {hi} {b})"),
            };
            let beside = [
                "",
                "",
                "(?p :v/g ?g)",
                "(unless (?p :v/g 3))",
                "(unless (?p :v/m* _))",
                "(?p :v/m* ?m)",
                "(?p :v/g 3)",
                "(?p :v/d* ?d)",
                "(unless (?p :v/d* 3))",
                "(?q :v/b ?v)",
                "(?p :v/b ?w) (?w < 40)",
                "(unless (?p :v/b _))",
            ];
            for k in [0, 1 + r.n(beside.len() as u64 - 1) as usize] {
                if beside[k].contains("?q") && the == "s" {
                    continue;
                }
                out.push(format!("(select (?p :v/{the} ?v) {range} {})", beside[k]));
            }
        }
    }
    for q in [
        "(select (?p :v/g 3))",
        "(select (?p :v/g 3) (?p :v/n ?v))",
        "(select (?p :v/g 3) (?p :v/m* 3))",
        "(select (?p :v/g 3) (unless (?p :v/m* 3)))",
        "(select (?p :v/g ?g) (?q :v/b ?g))",
        "(select (?p :v/f 0.0))",
        "(select (?p :v/f -0.0))",
        "(select (?p :v/f ?v) ({:of 1.0 :by 0.0} math-quotient ?i) (?v < ?i))",
        "(select (?p :v/f ?v) ({:of 1.0 :by 0.0} math-quotient ?i) (?i <= ?v))",
        "(select (?p :v/f ?v) ({:of -1.0 :by 0.0} math-quotient ?i) (?i < ?v) (?v < 5.0))",
        "(select (?p :v/n ?v) (?p :v/b ?w) (?v < ?w) (?w < 90))",
        "(select (?p :v/n ?v :in memory:) (?v < 100))",
        "(select (?p :v/n ?v :in ?l) (?v < 100))",
    ] {
        out.push(q.into());
    }
    out
}
#[tokio::test(start_paused = true)]
async fn zz_ranges() -> Result<()> {
    let _alone = simulation::counting().await;
    let get = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    for n in get("FROM", 1)..=get("TO", 4) {
        let size = [60, 400, 1_500, 4_000][(n % 4) as usize];
        for layers in [1usize, 3] {
            let (first, rest) = rounds(n, size, layers)?;
            let site = site_of(
                Seed::new(70_000 + n * 10 + layers as u64),
                PROBE,
                layers,
                |own, at| {
                    if at == 0 {
                        own.merge(first.clone());
                    }
                    Ok(())
                },
                &rest,
            )
            .await?;
            let mut r = R((n * 77 + layers as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let warm = Replica::of(&site, false).await?;
            let mut asks = asked(&mut r, size);
            asks.dedup();
            for ask in asks {
                let mut said: Option<Vec<String>> = None;
                let mut costs = vec![];
                for mode in ["demand", "ahead", "warm", "again"] {
                    let fresh;
                    let replica = match mode {
                        "demand" => {
                            fresh = Replica::of(&site, false).await?;
                            &fresh
                        }
                        "ahead" => {
                            fresh = Replica::of(&site, true).await?;
                            &fresh
                        }
                        _ => &warm,
                    };
                    let got = match replica.read(&ask).await {
                        Ok(got) => got,
                        Err(e) => {
                            println!(
                                "ZREFUSED {ask} {}",
                                format!("{e:?}").lines().next().unwrap_or("")
                            );
                            break;
                        }
                    };
                    costs.push(format!("{}/{}", got.1.trips, got.1.blocks));
                    match &said {
                        None => said = Some(got.0),
                        Some(s) => {
                            if *s != got.0 {
                                println!(
                                    "ZDIFF n {n} layers {layers} {mode} {ask} {} rows, {} on demand",
                                    got.0.len(),
                                    s.len()
                                );
                            }
                        }
                    }
                }
                for wanted in [1, 20] {
                    for ahead in [false, true] {
                        if said.is_none() {
                            continue;
                        }
                        let c = Replica::of(&site, ahead)
                            .await?
                            .read_first(&ask, wanted)
                            .await?;
                        costs.push(format!("{}/{}", c.trips, c.blocks));
                    }
                }
                let Some(said) = said else { continue };
                let mut hash = 0xcbf2_9ce4_8422_2325u64;
                for b in said.join("\n").bytes() {
                    hash = (hash ^ b as u64).wrapping_mul(0x100_0000_01b3);
                }
                println!(
                    "ZR n {n} size {size} layers {layers} {ask} => rows {} hash {hash:x} cost {}",
                    said.len(),
                    costs.join(" ")
                );
            }
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn zz_big() -> Result<()> {
    let _alone = simulation::counting().await;
    let sizes = std::env::var("BIG").unwrap_or("50000,350000".into());
    for size in sizes.split(',').map(|s| s.parse::<usize>().unwrap()) {
        for layers in [1usize, 3] {
            let per = size / layers;
            let fill = |at: usize| -> Result<Changes> {
                let mut c = Changes::new();
                for k in 0..per {
                    let number = k * layers + at;
                    c.associate_in(
                        layer(at)?,
                        "eg.v/n".parse()?,
                        entity((number * 7_919) % size)?,
                        Value::UnsignedInt(number as u128),
                        Cardinality::Many,
                    );
                }
                Ok(c)
            };
            let site = site_of(
                Seed::new(90_000 + layers as u64),
                PROBE,
                layers,
                |own, at| {
                    own.merge(fill(at)?);
                    Ok(())
                },
                &[],
            )
            .await?;
            for ask in [
                "(select (?p :v/n 777))".to_string(),
                format!(
                    "(select (?p :v/n ?v) (?v >= {}) (?v < {}))",
                    size / 2,
                    size / 2 + 1
                ),
                format!(
                    "(select (?p :v/n ?v) (?v >= {}) (?v < {}))",
                    size / 2,
                    size / 2 + 20
                ),
            ] {
                for ahead in [false, true] {
                    let (rows, c) = Replica::of(&site, ahead).await?.read(&ask).await?;
                    println!(
                        "ZB size {size} layers {layers} ahead {ahead} {ask} rows {} cost {}/{}",
                        rows.len(),
                        c.trips,
                        c.blocks
                    );
                }
            }
        }
    }
    Ok(())
}

/// No rule, one relation, one layer: a replica that read the relation's first
/// and last leaf, and then looks for one row.
#[tokio::test(start_paused = true)]
async fn zz_edges() -> Result<()> {
    let _alone = simulation::counting().await;
    let claims = "(claim (:v/n natural) :eg.v/n)";
    for size in [6_000usize, 20_000, 50_000] {
        let site = site_of(
            Seed::new(95_000),
            claims,
            1,
            |own, _| {
                for number in 0..size {
                    own.associate_in(
                        layer(0)?,
                        "eg.v/n".parse()?,
                        entity((number * 7_919) % size)?,
                        Value::UnsignedInt(number as u128),
                        Cardinality::One,
                    );
                }
                Ok(())
            },
            &[],
        )
        .await?;
        let ask = format!(
            "(select (?p :v/n ?v) (?v >= {}) (?v < {}))",
            size / 2,
            size / 2 + 1
        );
        let cold = Replica::of(&site, false).await?.read(&ask).await?.1;
        println!(
            "ZE size {size} nothing read before: {}/{}",
            cold.trips, cold.blocks
        );
        // What a page shows first and last: found by the entity, and by the
        // values at both ends.
        let (first, last) = (0, size - 1);
        let place = |of: usize| (0..size).find(|n| (n * 7_919) % size == of).unwrap();
        for (how, before) in [
            (
                "two entities",
                vec![
                    format!("(select (p:{} :v/n ?v))", 1_000_000 + first),
                    format!("(select (p:{} :v/n ?v))", 1_000_000 + last),
                ],
            ),
            (
                "two values",
                vec![
                    format!("(select (?p :v/n {}))", place(first)),
                    format!("(select (?p :v/n {}))", place(last)),
                ],
            ),
        ] {
            let replica = Replica::of(&site, false).await?;
            let mut costs = vec![];
            for b in &before {
                let c = replica.read(b).await?.1;
                costs.push(format!("{}/{}", c.trips, c.blocks));
            }
            let (rows, c) = replica.read(&ask).await?;
            println!(
                "ZE size {size} after {how} ({}): rows {} cost {}/{}",
                costs.join(" "),
                rows.len(),
                c.trips,
                c.blocks
            );
        }
    }
    Ok(())
}
