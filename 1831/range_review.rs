#![cfg(not(target_arch = "wasm32"))]
#![allow(dead_code, unused_imports)]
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

/// A served repository of `seed` that says `claims`, each of its `layers`
/// layers holding the facts that `entries` gives for it.
async fn site_of(
    seed: Seed,
    claims: &'static str,
    layers: usize,
    entries: impl Fn(&mut Changes, usize) -> Result<()>,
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
    async fn read(&self, asked: &str) -> Result<(usize, Cost)> {
        let checked = check(&self.analyzer, StoredRules::None, asked, &self.session).await?;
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

use std::collections::BTreeMap;

const CLAIMS: &str = "
(concept :v/n :the eg.v/n :as natural)
(concept :v/raw :the eg.v/n :as any)
(concept :v/i :the eg.v/i :as integer)
(concept :v/f :the eg.v/f :as float)
(concept :v/t :the eg.v/t :as text)
(concept :v/a :the eg.v/a :as any)
(concept :v/o :the eg.v/o :as natural)
(concept :v/pad :the eg.v/pad :as text)
";
const RELATIONS: [&str; 6] = ["n", "i", "f", "t", "a", "o"];

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}
fn entity(at: usize) -> Result<Entity> {
    Ok(format!("p:{}", 1_000_000 + at).parse()?)
}
/// A value for `name`: one in twelve is of another type, as a peer writes.
fn value(rng: &mut Rng, name: &str, size: usize) -> Value {
    let number = rng.below(size);
    let odd = rng.below(12) == 0;
    let kind = if odd {
        ["n", "i", "f", "t"][rng.below(4)]
    } else if name == "a" {
        ["n", "f", "t", "i"][rng.below(4)]
    } else {
        name
    };
    match kind {
        "n" | "o" => Value::UnsignedInt(number as u128),
        "i" => Value::SignedInt(number as i128 - (size / 2) as i128),
        "f" => Value::Float(number as f64 + [0.0, 0.5][rng.below(2)]),
        _ => Value::String(match rng.below(3) {
            0 => "open".into(),
            1 => "done".into(),
            _ => format!("w{number:0>6}"),
        }),
    }
}
/// Writes, replacements and retractions of `share` of the cells.
fn write(
    rng: &mut Rng,
    known: &mut Vec<(usize, &'static str, usize, Value)>,
    size: usize,
    layers: usize,
    count: usize,
) -> Result<Changes> {
    let mut changes = Changes::new();
    for _ in 0..count {
        if !known.is_empty() && rng.below(6) == 0 {
            let (at, name, of, is) = known[rng.below(known.len())].clone();
            changes.dissociate_in(layer(at)?, format!("eg.v/{name}").parse()?, entity(of)?, is);
            continue;
        }
        let name = RELATIONS[rng.below(RELATIONS.len())];
        let (at, of, is) = (rng.below(layers), rng.below(size), value(rng, name, size));
        let how = if rng.below(8) == 0 {
            Cardinality::Many
        } else {
            Cardinality::One
        };
        changes.associate_in(
            layer(at)?,
            format!("eg.v/{name}").parse()?,
            entity(of)?,
            is.clone(),
            how,
        );
        known.push((at, name, of, is));
    }
    Ok(changes)
}

async fn rows(replica: &Replica, asked: &str) -> Result<(Vec<String>, Cost)> {
    let checked = check(
        &replica.analyzer,
        StoredRules::None,
        asked,
        &replica.session,
    )
    .await?;
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{asked}: {:?}",
        checked.refusals().next()
    );
    simulation::lockstep(true);
    simulation::reset_tally();
    let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
    let answers = answer(&replica.stack, &checked, &replica.session).await;
    let cost = Cost {
        trips: simulation::longest_chain() - chain,
        blocks: simulation::get_ledger().since(&gets).unique_blocks(),
    };
    simulation::lockstep(false);
    let form = answers.forms.into_iter().next().context("one form")?;
    let mut rows: Vec<String> = form
        .answered
        .map_err(|e| anyhow::anyhow!("{asked}: {e:?}"))?
        .iter()
        .map(|r| r.to_string())
        .collect();
    rows.sort();
    Ok((rows, cost))
}

fn rules(checked: &dialog_notation::Checked) -> Vec<dialog_query::DeductiveRule> {
    checked
        .steps()
        .iter()
        .flat_map(|step| match step {
            Step::Query(q) => q.rules().iter().cloned().collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}
fn select(replica_checked: &dialog_notation::Checked) -> Option<dialog_query::ConceptQuery> {
    replica_checked.steps().iter().find_map(|step| match step {
        Step::Query(q) => Some(q.select.clone()),
        _ => None,
    })
}

/// The number a printed row ends with.
fn last(row: &str) -> String {
    row.trim_end_matches(')')
        .rsplit(' ')
        .next()
        .unwrap_or("")
        .to_string()
}

#[tokio::test(start_paused = true)]
async fn random_stores() -> Result<()> {
    let (mut stores, mut said) = (0, 0);
    let _alone = simulation::counting().await;
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let (from, to) = (env("FROM", 1), env("TO", 6));
    let mut wrong = 0;
    for seed in from..to {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            rng.below(3);
        }
        let layers = [1, 3][rng.below(2)];
        let size = [30, 300, 1500, 4000][rng.below(4)];
        let mut known = Vec::new();
        let mut first = vec![Changes::new(); layers];
        for of in 0..size {
            for name in RELATIONS {
                if rng.below(10) == 0 {
                    continue;
                }
                let (at, is) = (rng.below(layers), value(&mut rng, name, size));
                first[at].associate_in(
                    layer(at)?,
                    format!("eg.v/{name}").parse()?,
                    entity(of)?,
                    is.clone(),
                    Cardinality::One,
                );
                known.push((at, name, of, is));
            }
            if rng.below(3) == 0 {
                let pad = format!("{of:0>200}");
                first[0].associate_in(
                    layer(0)?,
                    "eg.v/pad".parse()?,
                    entity(of)?,
                    Value::String(pad),
                    Cardinality::One,
                );
            }
        }
        let site = site_of(Seed::new(7_000 + seed), CLAIMS, layers, |own, at| {
            first[at].clone().assert(own);
            Ok(())
        })
        .await?;
        // Two writers, neither seeing the other's, merged by turns.
        let upstream = site
            .repository
            .branch("main")
            .open()
            .perform(&site.operator)
            .await?;
        let mut other = Replica::of(&site, false).await?;
        let share = (size / 4).max(5);
        for _ in 0..2 {
            upstream.refresh(&site.operator).await?;
            let mine = upstream.stack().perform(&site.operator).await?;
            let mut known_other = known.clone();
            mine.assert(write(&mut rng, &mut known, size, layers, share)?)
                .perform(&site.operator)
                .await?;
            other.stack = other.branch.stack().perform(&other.session).await?;
            other
                .stack
                .assert(write(&mut rng, &mut known_other, size, layers, share)?)
                .perform(&other.session)
                .await?;
            known.extend(known_other);
            mine.sync(Download::MinimalRanges)
                .perform(&site.operator)
                .await?;
            other
                .stack
                .sync(Download::MinimalRanges)
                .perform(&other.session)
                .await?;
            mine.sync(Download::MinimalRanges)
                .perform(&site.operator)
                .await?;
        }
        // What each relation holds, read plainly, on a replica of its own.
        let session_rows = write(&mut rng, &mut known.clone(), size, 1, share / 4 + 2)?;
        let lay = async |replica: &Replica, with: bool| -> Result<()> {
            if with {
                replica.branch.overlay().apply(session_rows.clone())?;
            }
            Ok(())
        };
        for with in [false, true] {
            let plain = Replica::of(&site, false).await?;
            lay(&plain, with).await?;
            if let Ok(who) = std::env::var("DUMP") {
                for asked in [
                    "(select (?p :v/raw* ?v))",
                    "(select (?p :v/raw ?v))",
                    "(select (?p :v/n* ?v))",
                    "(select (?p :v/n ?v))",
                    "(select (?p :v/n 3))",
                ] {
                    for row in rows(&plain, asked).await?.0 {
                        if row.contains(&who) {
                            println!("DUMP {with} {asked} {row}");
                        }
                    }
                }
                for write in &known {
                    if format!("{}", entity(write.2)?).contains(&who) && write.1 == "n" {
                        println!("DUMP wrote {write:?}");
                    }
                }
                continue;
            }
            let mut asked: Vec<(String, String, Box<dyn Fn(&str) -> bool>)> = Vec::new();
            for name in ["n", "i", "f"] {
                for wide in [1usize, 4, size / 8, size / 2, size * 2] {
                    let base = if name == "i" { -((size / 2) as i64) } else { 0 };
                    let low = base + rng.below(size) as i64;
                    let high = low + wide as i64 + 1;
                    for (whose, layer) in [
                        ("", ""),
                        (":in _", ":in _"),
                        (":in memory:layer-1", ":in memory:layer-1"),
                    ] {
                        if layers == 1 && !layer.is_empty() && layer != ":in _" {
                            continue;
                        }
                        let all = format!("(select (?p :v/{name} ?v {whose}))");
                        let one = format!(
                            "(select (?p :v/{name} ?v {layer}) ({low} <= ?v) (?v < {high}))"
                        );
                        asked.push((
                            all,
                            one,
                            Box::new(move |v: &str| {
                                v.parse::<f64>()
                                    .is_ok_and(|v| v >= low as f64 && v < high as f64)
                            }),
                        ));
                    }
                }
            }
            for word in ["open", "done", "w000003"] {
                let quoted = format!("\"{word}\"");
                asked.push((
                    "(select (?p :v/t ?v))".into(),
                    format!("(select (?p :v/t \"{word}\"))"),
                    Box::new(move |v: &str| v == quoted),
                ));
            }
            for number in [0, 3, size / 2] {
                asked.push((
                    "(select (?p :v/n ?v))".into(),
                    format!("(select (?p :v/n {number}))"),
                    Box::new(move |v: &str| v == number.to_string()),
                ));
            }
            let mut held: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for ahead in [false, true] {
                let warm = Replica::of(&site, ahead).await?;
                lay(&warm, with).await?;
                for (all, one, keeps) in &asked {
                    if !held.contains_key(all) {
                        held.insert(all.clone(), rows(&plain, all).await?.0);
                    }
                    let expected: Vec<String> = held[all]
                        .iter()
                        .filter(|row| keeps(&last(row)))
                        .cloned()
                        .collect();
                    let cold = Replica::of(&site, ahead).await?;
                    lay(&cold, with).await?;
                    let (now, cost) = rows(&cold, one).await?;
                    let (again, _) = rows(&cold, one).await?;
                    let (mixed, warmed) = rows(&warm, one).await?;
                    let (local, _) = rows(&plain, one).await?;
                    for (what, found) in [
                        ("cold", &now),
                        ("again", &again),
                        ("mixed", &mixed),
                        ("held", &local),
                    ] {
                        if *found != expected {
                            wrong += 1;
                            let extra: Vec<_> = found
                                .iter()
                                .filter(|r| !expected.contains(r))
                                .take(3)
                                .collect();
                            let less: Vec<_> = expected
                                .iter()
                                .filter(|r| !found.contains(r))
                                .take(3)
                                .collect();
                            println!(
                                "WRONG {seed} layers={layers} size={size} with={with} ahead={ahead} {what} {one}: {} for {}, extra {extra:?} missing {less:?}",
                                found.len(),
                                expected.len()
                            );
                        }
                    }
                    println!(
                        "COST {seed} {layers} {size} {with} {ahead} {one} | {} | {} {} | {} {}",
                        now.len(),
                        cost.trips,
                        cost.blocks,
                        warmed.trips,
                        warmed.blocks
                    );
                }
            }
        }
        let mut live_rows = 0;
        let (mut polls, mut full) = (0, 0);
        // A live query beside writes in the range, beside it and from a peer.
        for ahead in [false, true] {
            let replica = Replica::of(&site, ahead).await?;
            let stack = replica.branch.stack().perform(&replica.session).await?;
            let low = rng.below(size);
            let mut live = Vec::new();
            for high in [low + 2, low + size / 6 + 1, size * 2] {
                for more in ["", "(?p :v/o ?o)", "(unless (?p :v/o 3))"] {
                    let one = format!("(select (?p :v/n ?v) ({low} <= ?v) (?v < {high}) {more})");
                    let checked =
                        check(&replica.analyzer, StoredRules::None, &one, &replica.session).await?;
                    for rule in rules(&checked) {
                        replica.branch.overlay().assert(&rule)?;
                    }
                    let query = select(&checked).with_context(|| one.clone())?;
                    live.push((one, query.clone(), stack.subscription(query), Vec::new()));
                }
            }
            let one = "(select (?p :v/t \"open\"))".to_string();
            let checked =
                check(&replica.analyzer, StoredRules::None, &one, &replica.session).await?;
            for rule in rules(&checked) {
                replica.branch.overlay().assert(&rule)?;
            }
            let query = select(&checked).context("a query")?;
            live.push((one, query.clone(), stack.subscription(query), Vec::new()));
            for step in 0..14 {
                for (one, query, live, kept) in &mut live {
                    if let Some(delta) = live
                        .poll(&replica.session)
                        .await
                        .map_err(|e| anyhow::anyhow!("{one}: {e:?}"))?
                    {
                        for gone in &delta.retracted {
                            let Some(at) = kept.iter().position(|row| row == gone) else {
                                wrong += 1;
                                println!(
                                    "WRONG live {seed} step {step} {one}: retracts what it had not"
                                );
                                continue;
                            };
                            kept.swap_remove(at);
                        }
                        for new in delta.asserted {
                            if kept.contains(&new) {
                                wrong += 1;
                                println!("WRONG live {seed} step {step} {one}: twice");
                            }
                            kept.push(new);
                        }
                    }
                    let layer = stack.query();
                    let fresh = dialog_query::query::Output::try_vec(
                        layer.select(query.clone()).perform(&replica.session),
                    )
                    .await?;
                    live_rows += fresh.len();
                    polls += 1;
                    full += usize::from(!fresh.is_empty());
                    if fresh.len() != kept.len() || fresh.iter().any(|row| !kept.contains(row)) {
                        wrong += 1;
                        println!(
                            "WRONG live {seed} {layers} {size} ahead={ahead} step {step} {one}: keeps {} for {}",
                            kept.len(),
                            fresh.len()
                        );
                    }
                }
                let few = 1 + rng.below(4);
                // Mostly of the relation the queries read.
                let mut changes = write(&mut rng, &mut known, size, layers, few)?;
                for _ in 0..few {
                    let (at, of) = (rng.below(layers), rng.below(size));
                    let is = value(&mut rng, "n", size);
                    changes.associate_in(
                        layer(at)?,
                        "eg.v/n".parse()?,
                        entity(of)?,
                        is,
                        Cardinality::One,
                    );
                }
                match step % 3 {
                    0 => {
                        stack.assert(changes).perform(&replica.session).await?;
                    }
                    1 => {
                        upstream.refresh(&site.operator).await?;
                        let mine = upstream.stack().perform(&site.operator).await?;
                        mine.assert(changes).perform(&site.operator).await?;
                        mine.sync(Download::MinimalRanges)
                            .perform(&site.operator)
                            .await?;
                        stack
                            .sync(Download::MinimalRanges)
                            .perform(&replica.session)
                            .await?;
                    }
                    _ => {
                        let mut session = Changes::new();
                        let of = rng.below(size);
                        session.associate(
                            ["eg.v/n", "eg.v/t"][rng.below(2)].parse()?,
                            entity(of)?,
                            value(&mut rng, "n", size),
                            Cardinality::One,
                        );
                        replica.branch.overlay().apply(session)?;
                    }
                }
            }
        }
        stores += 1;
        said += usize::from(full * 4 > polls);
        println!("LIVE {seed} rows={live_rows} polls={polls} with rows={full}");
        println!("DONE {seed} layers={layers} size={size} wrong={wrong}");
    }
    assert!(
        said * 2 > stores,
        "live queries had rows in {said} of {stores} stores"
    );
    assert_eq!(wrong, 0);
    Ok(())
}

async fn first(replica: &Replica, asked: &str, wanted: usize) -> Result<(usize, Cost, u64)> {
    let checked = check(
        &replica.analyzer,
        StoredRules::None,
        asked,
        &replica.session,
    )
    .await?;
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{asked}: {:?}",
        checked.refusals().next()
    );
    let query = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(q) => Some(q),
            _ => None,
        })
        .context("a query")?;
    let mut layer = replica.stack.query();
    for rule in query.rules().iter() {
        layer = layer.with(rule.clone());
    }
    simulation::lockstep(true);
    simulation::reset_tally();
    let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
    let mut found = 0;
    {
        let mut read = pin!(layer.select(query.select.clone()).perform(&replica.session));
        while found < wanted {
            match read.next().await {
                Some(row) => {
                    row?;
                    found += 1;
                }
                None => break,
            }
        }
    }
    let cost = Cost {
        trips: simulation::longest_chain() - chain,
        blocks: simulation::get_ledger().since(&gets).unique_blocks(),
    };
    let bytes = simulation::tally().total().1;
    simulation::lockstep(false);
    Ok((found, cost, bytes))
}

#[tokio::test(start_paused = true)]
async fn costs() -> Result<()> {
    let _alone = simulation::counting().await;
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let told: &'static str =
        Box::leak(std::fs::read_to_string(std::env::var("TOLD")?)?.into_boxed_str());
    for seed in env("FROM", 1)..env("TO", 3) {
        let sizes = std::env::var("SIZES")
            .unwrap_or("300:1 2000:1 2000:3 6000:1 6000:3 20000:1 3000:8".into());
        let sizes: Vec<(usize, usize)> = sizes
            .split(' ')
            .map(|s| {
                let (a, b) = s.split_once(':').unwrap();
                (a.parse().unwrap(), b.parse().unwrap())
            })
            .collect();
        for (size, layers) in sizes {
            if size as u64 > env("MOST", 100_000) {
                continue;
            }
            let stride = 7_919 + 2 * seed as usize * 30;
            let name = |at: usize| format!("p:{}", (at * (31 + 2 * seed as usize)) % 1_000_003);
            let site = site_of(
                Seed::new(9_000 + seed * 100 + size as u64 + layers as u64),
                told,
                layers,
                |own, at| {
                    for of in (at..size).step_by(layers) {
                        let entity: Entity = name(of).parse()?;
                        let far = (of * stride) % size;
                        for (the, is) in [
                            ("eg.v/n", Value::UnsignedInt(far as u128)),
                            ("eg.v/m", Value::UnsignedInt(of as u128)),
                            (
                                "eg.v/t",
                                Value::String(
                                    if far % 3 == 0 {
                                        "open"
                                    } else if far % 500 == 1 {
                                        "rare"
                                    } else {
                                        "done"
                                    }
                                    .into(),
                                ),
                            ),
                            ("eg.v/o", Value::String(format!("{of:0>60}"))),
                            ("eg.v/to", Value::Entity(name((of * 13) % size).parse()?)),
                            ("eg.v/tag", Value::String(format!("tag{}", of % 7))),
                        ] {
                            own.associate_in(
                                layer(at)?,
                                the.parse()?,
                                entity.clone(),
                                is,
                                if the == "eg.v/tag" {
                                    Cardinality::Many
                                } else {
                                    Cardinality::One
                                },
                            );
                        }
                    }
                    Ok(())
                },
            )
            .await?;
            let mid = size / 2;
            let mut asked = Vec::new();
            for rel in ["n", "m"] {
                for wide in [1, 20, size / 50, size / 8, size / 2, size * 2] {
                    asked.push(format!(
                        "(select (?p :v/{rel} ?v) ({mid} <= ?v) (?v < {}))",
                        mid + wide
                    ));
                }
                for wide in [20, size / 8, size * 2] {
                    let range = format!("(?p :v/{rel} ?v) ({mid} <= ?v) (?v < {})", mid + wide);
                    for more in [
                        "(?p :v/o ?o)",
                        "(?p :v/o ?o) (?p :v/t ?t)",
                        "(?p :v/tag* ?g)",
                        "(?p :v/to ?q) (?q :v/o ?o)",
                        "(?p :v/to ?q) (?q :v/big* ?o)",
                        "(?p :v/big* ?o)",
                        "(unless (?p :v/t \"open\"))",
                        "(unless (?p :v/tag* \"tag3\"))",
                        "(?q :v/m ?v)",
                        "(?q :v/to ?p)",
                        "(?p :v/o (option ?o))",
                    ] {
                        asked.push(format!("(select {range} {more})"));
                    }
                }
            }
            for text in ["open", "rare", "none"] {
                for more in [
                    "",
                    "(?p :v/o ?o)",
                    "(?p :v/n ?n) (?n < 40)",
                    "(?p :v/to ?q) (?q :v/t \"rare\")",
                ] {
                    asked.push(format!("(select (?p :v/t \"{text}\") {more})"));
                }
            }
            asked.push(format!(
                "(select (?p :v/big* ?v) ({mid} <= ?v) (?v < {}))",
                mid + 20
            ));
            asked.push(format!("(select (?a :v/m ?w) (?w < 30) (?p :v/n ?w))"));
            asked.push(format!(
                "(select (?p :v/n ?v :in memory:) ({mid} <= ?v) (?v < {}))",
                mid + 60
            ));
            if let Ok(file) = std::env::var("QUERIES") {
                asked = std::fs::read_to_string(file)?
                    .lines()
                    .map(|l| {
                        let mut l = l.to_string();
                        for (name, at) in [
                            ("{mid}", mid),
                            ("{20}", mid + 20),
                            ("{8th}", mid + size / 8),
                            ("{all}", size * 2),
                            ("{half}", mid + size / 2),
                        ] {
                            l = l.replace(name, &at.to_string());
                        }
                        l
                    })
                    .collect();
            }
            for ahead in [false, true] {
                for one in &asked {
                    for wanted in [1usize, 20, usize::MAX] {
                        if wanted == 20 && env("ALL", 0) == 0 {
                            continue;
                        }
                        let cold = Replica::of(&site, ahead).await?;
                        let (found, cost, bytes) = first(&cold, one, wanted).await?;
                        println!(
                            "COST {seed} {size} {layers} {ahead} {} {one} | {found} | {} {} {bytes}",
                            if wanted == usize::MAX { 0 } else { wanted },
                            cost.trips,
                            cost.blocks
                        );
                    }
                }
            }
            println!("DONE {seed} {size} {layers}");
        }
    }
    Ok(())
}

const LINKED: &str = "
(concept :v/n :the eg.v/n :as natural)
(concept :v/t :the eg.v/t :as text)
(concept :v/to :the eg.v/to :as entity)
(concept :v/up :the eg.v/up :as entity)
(rule (deduce (?p :v/up* ?q)) (?p :v/to ?q))
(rule (deduce (?p :v/up* ?q)) (?p :v/to ?m) (?m :v/up* ?q))
";

/// The entities a printed row names, in order.
fn named(row: &str) -> Vec<String> {
    row.split(|c: char| c.is_whitespace() || "()[]{}".contains(c))
        .filter(|word| word.starts_with("p:"))
        .map(str::to_string)
        .collect()
}
/// The first and the last entity of each row, each pair once.
fn pairs(rows: &[String]) -> std::collections::BTreeSet<(String, String)> {
    rows.iter()
        .filter_map(|row| {
            let of = named(row);
            Some((of.first()?.clone(), of.last()?.clone()))
        })
        .collect()
}

/// Joins by a text and by an entity, and a recursion that looks each entity it
/// derives up, against the same joined by hand from plain reads.
#[tokio::test(start_paused = true)]
async fn joins_by_value() -> Result<()> {
    use std::collections::BTreeSet;
    let _alone = simulation::counting().await;
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let (mut wrong, mut compared, mut full) = (0, 0, 0);
    for seed in env("FROM", 1)..env("TO", 6) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            rng.below(3);
        }
        let layers = [1, 3][rng.below(2)];
        let size = [30, 300, 1500, 5000][rng.below(4)];
        let held = |rng: &mut Rng, name: &str| -> Result<Value> {
            Ok(match (name, rng.below(12)) {
                ("to", 0) => Value::String("p:1000001".into()),
                ("to", _) => Value::Entity(entity(rng.below(size))?),
                ("t", 0) => Value::UnsignedInt(rng.below(size) as u128),
                ("t", 1) => Value::String(format!("{}{}", "long ".repeat(900), rng.below(3))),
                ("t", _) => Value::String(format!("w{}", rng.below(size / 2 + 1))),
                _ => Value::UnsignedInt(rng.below(size) as u128),
            })
        };
        let mut first = vec![Changes::new(); layers];
        for of in 0..size {
            for name in ["n", "t", "to"] {
                for _ in 0..[1, 1, 1, 1, 2][rng.below(5)] {
                    let (at, is) = (rng.below(layers), held(&mut rng, name)?);
                    let the = format!("eg.v/{name}").parse()?;
                    first[at].associate_in(layer(at)?, the, entity(of)?, is, Cardinality::Many);
                }
            }
        }
        let site = site_of(Seed::new(17_000 + seed), LINKED, layers, |own, at| {
            first[at].clone().assert(own);
            Ok(())
        })
        .await?;
        let upstream = site
            .repository
            .branch("main")
            .open()
            .perform(&site.operator)
            .await?;
        let change = |rng: &mut Rng, layers: usize| -> Result<Changes> {
            let mut changes = Changes::new();
            for _ in 0..size / 5 + 3 {
                let name = ["n", "t", "to"][rng.below(3)];
                let (at, of) = (rng.below(layers), rng.below(size));
                let the = format!("eg.v/{name}").parse()?;
                changes.associate_in(
                    layer(at)?,
                    the,
                    entity(of)?,
                    held(rng, name)?,
                    Cardinality::One,
                );
            }
            Ok(changes)
        };
        upstream.refresh(&site.operator).await?;
        let mine = upstream.stack().perform(&site.operator).await?;
        mine.assert(change(&mut rng, layers)?)
            .perform(&site.operator)
            .await?;
        mine.sync(Download::MinimalRanges)
            .perform(&site.operator)
            .await?;
        let session_rows = change(&mut rng, 1)?;
        for with in [false, true] {
            let fresh = async |ahead: bool| -> Result<Replica> {
                let replica = Replica::of(&site, ahead).await?;
                if with {
                    replica.branch.overlay().apply(session_rows.clone())?;
                }
                Ok(replica)
            };
            let plain = fresh(false).await?;
            let read = |rows: Vec<String>| -> Vec<(String, String)> {
                rows.iter()
                    .filter_map(|row| Some((named(row).first()?.clone(), last(row))))
                    .collect()
            };
            let numbers = read(rows(&plain, "(select (?p :v/n ?v))").await?.0);
            let to = read(rows(&plain, "(select (?p :v/to ?v))").await?.0);
            let texts: Vec<(String, String)> = rows(&plain, "(select (?p :v/t ?v))")
                .await?
                .0
                .iter()
                .filter_map(|row| {
                    Some((named(row).first()?.clone(), row.split_once('"')?.1.into()))
                })
                .collect();
            for wide in [1, 12, size / 4] {
                let low = rng.below(size);
                let range = format!("(?p :v/n ?k) ({low} <= ?k) (?k < {})", low + wide);
                let of: BTreeSet<&String> = numbers
                    .iter()
                    .filter(|(_, k)| k.parse::<usize>().is_ok_and(|k| k >= low && k < low + wide))
                    .map(|(p, _)| p)
                    .collect();
                let by_text: BTreeSet<_> = texts
                    .iter()
                    .filter(|(p, _)| of.contains(p))
                    .flat_map(|(_, v)| {
                        texts
                            .iter()
                            .filter(move |(_, w)| w == v)
                            .map(move |(q, w)| (q.clone(), w.clone()))
                    })
                    .collect();
                let by_entity: BTreeSet<_> = to
                    .iter()
                    .filter(|(_, p)| of.contains(p))
                    .map(|(q, p)| (q.clone(), p.clone()))
                    .collect();
                let mut asked = vec![
                    (
                        format!("(select (?q :v/t ?v) (?p :v/t ?v) {range})"),
                        by_text,
                    ),
                    (format!("(select (?q :v/to ?p) {range})"), by_entity),
                ];
                if wide < size / 4 || size < 1000 {
                    let mut reached = BTreeSet::new();
                    for p in &of {
                        let mut open = vec![(*p).clone()];
                        while let Some(at) = open.pop() {
                            for (q, _) in to.iter().filter(|(_, is)| *is == at) {
                                if reached.insert((q.clone(), (*p).clone())) {
                                    open.push(q.clone());
                                }
                            }
                        }
                    }
                    asked.push((format!("(select (?q :v/up* ?p) {range})"), reached));
                }
                for (one, expected) in asked {
                    for ahead in [false, true] {
                        let cold = fresh(ahead).await?;
                        let (now, cost) = rows(&cold, &one).await?;
                        let (again, _) = rows(&cold, &one).await?;
                        let (local, _) = rows(&plain, &one).await?;
                        for (what, found) in [("cold", now), ("again", again), ("held", local)] {
                            compared += 1;
                            full += usize::from(!expected.is_empty());
                            let by_text = one.starts_with("(select (?q :v/t ?v");
                            let pairs = |rows: &[String]| match by_text {
                                false => pairs(rows),
                                true => rows
                                    .iter()
                                    .filter_map(|row| {
                                        Some((named(row).first()?.clone(), row.split_once('"')?.1.into()))
                                    })
                                    .collect(),
                            };
                            if pairs(&found) != expected {
                                wrong += 1;
                                println!(
                                    "WRONG {seed} layers={layers} size={size} with={with} ahead={ahead} {what} {one}: {} for {}, first {:?}",
                                    pairs(&found).len(),
                                    expected.len(),
                                    found
                                        .first()
                                        .map(|row| row.chars().take(300).collect::<String>())
                                );
                            }
                        }
                        println!(
                            "COST {seed} {layers} {size} {with} {ahead} {one} | {} | {} {}",
                            expected.len(),
                            cost.trips,
                            cost.blocks
                        );
                    }
                }
            }
        }
        println!("DONE {seed} layers={layers} size={size} wrong={wrong}");
    }
    println!("COMPARED {compared} of them with rows {full}");
    assert!(full * 2 > compared);
    assert_eq!(wrong, 0);
    Ok(())
}

/// What a poll of a live query costs a replica that held nothing before its
/// first, after one local write that a row of it may hang on.
#[tokio::test(start_paused = true)]
async fn live_costs() -> Result<()> {
    let _alone = simulation::counting().await;
    let told: &'static str =
        Box::leak(std::fs::read_to_string(std::env::var("TOLD")?)?.into_boxed_str());
    let sizes = std::env::var("SIZES")?;
    for (size, layers) in sizes.split(' ').map(|s| {
        let (a, b) = s.split_once(':').unwrap();
        (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap())
    }) {
        let stride = 7_979;
        let name = |at: usize| format!("p:{}", (at * 33) % 1_000_003);
        let site = site_of(Seed::new(9_700 + size as u64 + layers as u64), told, layers, |own, at| {
            for of in (at..size).step_by(layers) {
                let entity: Entity = name(of).parse()?;
                let far = (of * stride) % size;
                let text = if far % 3 == 0 { "open" } else if far % 500 == 1 { "rare" } else { "done" };
                for (the, is) in [
                    ("eg.v/n", Value::UnsignedInt(far as u128)),
                    ("eg.v/m", Value::UnsignedInt(of as u128)),
                    ("eg.v/t", Value::String(text.into())),
                    ("eg.v/o", Value::String(format!("{of:0>60}"))),
                    ("eg.v/to", Value::Entity(name((of * 13) % size).parse()?)),
                ] {
                    own.associate_in(layer(at)?, the.parse()?, entity.clone(), is, Cardinality::One);
                }
            }
            Ok(())
        })
        .await?;
        let mid = size / 2;
        let range = |to: usize| format!("(?p :v/m ?v) ({mid} <= ?v) (?v < {})", mid + to);
        let queries = [
            "(select (?p :v/to ?q) (?q :v/t \"rare\"))".to_string(),
            "(select (?p :v/t \"rare\") (?q :v/to ?p))".to_string(),
            "(select (?p :v/t \"rare\") (?p :v/m ?v) (?q :v/n ?v))".to_string(),
            format!("(select {} (?q :v/n ?v))", range(20)),
            format!("(select {} (?q :v/n ?v) (?q :v/t ?t))", range(20)),
            format!("(select {} (?p :v/to ?q) (?q :v/o ?o))", range(20)),
            format!("(select {} (?q :v/to ?p))", range(20)),
            format!("(select {} (?q :v/to ?p) (?q :v/n ?n))", range(size / 8)),
            format!("(select {} (unless (?p :v/t \"open\")))", range(20)),
            format!("(select {} (?p :v/to ?q) (?q :v/t (option ?t)))", range(20)),
            format!("(select {} (?p :v/up* ?q))", range(2)),
            format!("(select {} (?p :v/big* ?o))", range(20)),
        ];
        // `p` of the range, and the entity it links to.
        let (p, q) = (mid + 3, ((mid + 3) * 13) % size);
        let writes: Vec<(&str, usize, &str, Value)> = vec![
            ("t of p", p, "eg.v/t", Value::String("rare".into())),
            ("t of q", q, "eg.v/t", Value::String("rare".into())),
            ("o of q", q, "eg.v/o", Value::String("new".into())),
            ("to of another", 1, "eg.v/to", Value::Entity(name(p).parse()?)),
            ("n of another", 1, "eg.v/n", Value::UnsignedInt((mid + 3) as u128)),
            ("m of another", 1, "eg.v/m", Value::UnsignedInt((mid + 3) as u128)),
        ];
        for ahead in [false, true] {
            for one in &queries {
                for (said, of, the, is) in &writes {
                    let cold = Replica::of(&site, ahead).await?;
                    let checked = check(&cold.analyzer, StoredRules::None, one, &cold.session).await?;
                    if let Some(no) = checked.refusals().next() {
                        println!("REFUSED {one} {no:?}");
                        break;
                    }
                    for rule in rules(&checked) {
                        cold.branch.overlay().assert(&rule)?;
                    }
                    let stack = cold.branch.stack().perform(&cold.session).await?;
                    let mut live = stack.subscription(select(&checked).context("a query")?);
                    let mut costs = Vec::new();
                    for step in 0..2 {
                        simulation::lockstep(true);
                        simulation::reset_tally();
                        let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
                        let delta = live.poll(&cold.session).await?;
                        let (up, down) = delta.map_or((0, 0), |d| (d.asserted.len(), d.retracted.len()));
                        costs.push((up, down, simulation::longest_chain() - chain, simulation::get_ledger().since(&gets).unique_blocks()));
                        simulation::lockstep(false);
                        if step == 0 {
                            let mut changes = Changes::new();
                            changes.associate_in(layer(of % layers)?, the.parse()?, name(*of).parse()?, is.clone(), Cardinality::One);
                            stack.assert(changes).perform(&cold.session).await?;
                        }
                    }
                    println!("LIVE {size} {layers} {ahead} {said} {one} | {:?} | {:?}", costs[0], costs[1]);
                }
            }
        }
    }
    Ok(())
}
