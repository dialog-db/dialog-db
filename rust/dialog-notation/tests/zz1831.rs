//! What a range of the values of a one-valued relation costs a replica that
//! holds none of the database, beside what reading the whole relation costs
//! it: the round trips it waits for one after another and the blocks it asks
//! for.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer on either
//! platform is pinned in `dialog-query` (`attribute/query/only/way_tests.rs`).
#![cfg(not(target_arch = "wasm32"))]
#![allow(clippy::all, unused)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, answer, apply, compiler::check};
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
static SIZES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(6000);
fn size() -> usize { SIZES.load(std::sync::atomic::Ordering::Relaxed) }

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
    (at * 7_919) % size()
}

fn entity(at: usize) -> Result<Entity> {
    Ok(format!("p:{}{}", 1_000_000 + at, "x".repeat(std::env::var("PAD").map_or(0, |p| p.parse().unwrap()))).parse()?)
}
/// The facts of layer `at` of `layers`, which hold the numbers in turn.
fn entries(changes: &mut Changes, at: usize, layers: usize) -> Result<()> {
    for number in (at..size()).step_by(layers) {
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
    bytes: u64,
    trips: u64,
    blocks: u64,
}

const NOTHING: Cost = Cost {
    bytes: 0,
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
            bytes: simulation::tally().total().1,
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
    let again = replica.read(asked).await?;
    assert_eq!(again.0, rows);
    if again.1 != NOTHING { println!("ZA again {} {ahead} {asked} {:?}", size(), again.1); }
    Ok(cost)
}


async fn first<const N: usize>(site: &Site, ahead: bool, fields: [&str; N], value: Value, taken: usize) -> Result<Cost> {
    use futures_util::TryStreamExt as _;
    use futures_util::StreamExt as _;
    use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
    let replica = Replica::of(site, ahead).await?;
    let with: serde_json::Map<_, _> = fields.iter().map(|f| (f.to_string(), serde_json::json!({ "the": format!("eg.v/{f}"),
        "as": if *f == "state" { "text:" } else { "natural:" }, "cardinality": "one" }))).collect();
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": with }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (at, f) in fields.iter().enumerate() {
        terms.insert(f.to_string(), if at == 0 { Term::Constant(value.clone()) } else { Term::var(*f) });
    }
    simulation::lockstep(true);
    simulation::reset_tally();
    let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
    let source = replica.stack.query();
    let rows: Vec<_> = source.select(ConceptQuery { predicate, terms }).perform(&replica.session).take(taken).try_collect().await?;
    let cost = Cost { bytes: simulation::tally().total().1, trips: simulation::longest_chain() - chain,
        blocks: simulation::get_ledger().since(&gets).unique_blocks() };
    simulation::lockstep(false);
    assert_eq!(rows.len(), taken);
    Ok(cost)
}
fn say(c: &str, a: Cost) { println!("ZR {c} | {} {} {}", a.trips, a.blocks, a.bytes / 1000); }

async fn costs(n: usize, layers: usize) -> Result<()> {
    let _alone = COUNTED.lock().await;
    SIZES.store(n, std::sync::atomic::Ordering::Relaxed);
    let site = site(layers).await?;
    for ahead in [false, true] {
        let p = format!("{n} x{layers} ahead={ahead}");
        for the in [":v/near", ":v/far"] {
            say(&format!("{p} {the} whole"), cold(&site, ahead, &format!("(select (?p {the} ?v :in _))"), n).await?);
            say(&format!("{p} {the} one value"), cold(&site, ahead, &format!("(select (?p {the} {} :in _))", n / 3), 1).await?);
            for rows in [1, 5, 10, 20, 50, 100, 150, 300, 600, 1500, 5950] {
                if rows > n { continue; }
                let from = (n - rows) / 2;
                let q = format!("(?p {the} ?v :in _) (?v >= {from}) (?v < {})", from + rows);
                say(&format!("{p} {the} range {rows}"), cold(&site, ahead, &format!("(select {q})"), rows).await?);
                if rows <= 300 { say(&format!("{p} {the} range {rows} + state"), cold(&site, ahead, &format!("(select {q} (?p :v/state ?s :in _))"), rows).await?); }
            }
        }
        for rows in [1, 5, 20, 50] {
            say(&format!("{p} join by value, {rows} of near"), cold(&site, ahead, &format!("(select (?p :v/near ?v :in _) (?v >= 100) (?v < {}) (?q :v/far ?v :in _))", 100 + rows), rows).await?);
        }
        for taken in [1, 10, 50] {
            say(&format!("{p} state open, first {taken}"), first(&site, ahead, ["state"], Value::String("open".into()), taken).await?);
            say(&format!("{p} state open + far, first {taken}"), first(&site, ahead, ["state", "far"], Value::String("open".into()), taken).await?);
        }
    }
    Ok(())
}
#[tokio::test(start_paused = true)] async fn zr_300() -> Result<()> { costs(300, 1).await }
#[tokio::test(start_paused = true)] async fn zr_2000() -> Result<()> { costs(2000, 1).await }
#[tokio::test(start_paused = true)] async fn zr_6000() -> Result<()> { costs(6000, 1).await }
#[tokio::test(start_paused = true)] async fn zr_6000_3() -> Result<()> { costs(6000, 3).await }
#[tokio::test(start_paused = true)] async fn zr_60000() -> Result<()> { costs(60000, 1).await }

fn status(name: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status").unwrap().lines().find_map(|l| l.strip_prefix(name)).unwrap()
        .split_whitespace().nth(0).unwrap().parse().unwrap()
}
#[tokio::test(start_paused = true)]
async fn zm_many() -> Result<()> {
    let _alone = COUNTED.lock().await;
    SIZES.store(6000, std::sync::atomic::Ordering::Relaxed);
    let site = site_with(1, &MORE).await?;
    let n: usize = std::env::var("MANY").unwrap().parse()?;
    let fields = MORE.map(|name| format!("(?p :v/{name} ?{name})")).join(" ");
    let replica = Replica::of(&site, false).await?;
    let checked = check(&replica.analyzer, &format!("(select (?p :v/near ?v) (?v < 5950) {fields})"));
    simulation::lockstep(true); simulation::reset_tally();
    let chain = simulation::longest_chain();
    std::fs::write("/proc/self/clear_refs", "5")?;
    let before = status("VmRSS:");
    let clock = std::time::Instant::now();
    let answers = futures_util::future::join_all((0..n).map(|_| answer(&replica.stack, &checked, &replica.session))).await;
    let took = clock.elapsed();
    println!("ZM {n} queries | trips {} | peak +{} MB | {took:?}", simulation::longest_chain() - chain, (status("VmHWM:") - before) / 1024);
    for a in answers { assert_eq!(a.forms.into_iter().next().unwrap().answered.unwrap().len(), 5950); }
    Ok(())
}

fn seven() -> dialog_query::ConceptQuery {
    use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
    let names = ["state", "near", "a", "b", "c", "d", "e", "f"];
    let with: serde_json::Map<_, _> = names.iter().map(|f| (f.to_string(), serde_json::json!({ "the": format!("eg.v/{f}"),
        "as": if *f == "state" { "text:" } else { "natural:" }, "cardinality": "one" }))).collect();
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": with })).unwrap();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for f in names { terms.insert(f.to_string(), if f == "state" { Term::Constant(Value::String("open".into())) } else { Term::var(f) }); }
    ConceptQuery { predicate, terms }
}
/// Rows are counted and let go, so what is held is the queries' own.
#[tokio::test(start_paused = true)]
async fn zq_queue() -> Result<()> {
    use futures_util::TryStreamExt as _;
    let _alone = COUNTED.lock().await;
    let site = site_with(1, &MORE).await?;
    let n: usize = std::env::var("MANY").unwrap().parse()?;
    let replica = Replica::of(&site, false).await?;
    for pass in ["cold", "held"] {
        drop(std::hint::black_box(Vec::<u8>::with_capacity(19088743)));
        let before = status("VmRSS:").min(0);
        let clock = std::time::Instant::now();
        let source = replica.stack.query();
        let counts = futures_util::future::join_all((0..n).map(|_| source.select(seven()).perform(&replica.session).try_fold(0usize, |c, _| async move { Ok(c + 1) }))).await;
        drop(std::hint::black_box(Vec::<u8>::with_capacity(19088745)));
        println!("ZQ pad {} {n} queries {pass} | peak +{} KB | {:?}", std::env::var("PAD").unwrap_or_default(), status("VmHWM:") - before, clock.elapsed());
        for c in counts { assert_eq!(c?, 3000); }
    }
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn zw_warm() -> Result<()> {
    let _alone = COUNTED.lock().await;
    let site = site(1).await?;
    let replica = Replica::of(&site, false).await?;
    for (name, asked, rows) in [
        ("one value", "(select (?p :v/far 2000))".to_string(), 1),
        ("range 10", "(select (?p :v/far ?v) (?v >= 3000) (?v < 3010))".into(), 10),
        ("range 1000", "(select (?p :v/far ?v) (?v >= 3000) (?v < 4000))".into(), 1000),
        ("range 5950", "(select (?p :v/far ?v) (?v < 5950))".into(), 5950),
        ("range 1000 + state", "(select (?p :v/far ?v) (?v >= 3000) (?v < 4000) (?p :v/state ?s))".into(), 1000),
        ("join by value 1000", "(select (?p :v/near ?v) (?v >= 100) (?v < 1100) (?q :v/far ?v))".into(), 1000),
        ("whole", "(select (?p :v/far ?v))".into(), 6000)] {
        let checked = check(&replica.analyzer, &asked);
        let mut best = std::time::Duration::MAX;
        for at in 0..if rows > 100 { 15 } else { 200 } {
            let clock = std::time::Instant::now();
            let a = answer(&replica.stack, &checked, &replica.session).await;
            best = best.min(clock.elapsed());
            assert_eq!(a.forms.into_iter().next().unwrap().answered.unwrap().len(), rows);
        }
        println!("ZW {name} | {best:?}");
    }
    Ok(())
}

struct Rng(u64);
impl Rng { fn below(&mut self, n: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 >> 11) as usize % n } }
fn some(rng: &mut Rng, span: usize) -> Value {
    let n = rng.below(span);
    match rng.below(10) { 0 => Value::SignedInt(n as i128), 1 => Value::Float(n as f64), 2 => Value::String(format!("t{}", n % 5)), 3 => Value::Float(n as f64 + 0.5), _ => Value::UnsignedInt(n as u128) }
}
/// Every way of reading answers what the author's own replica, which holds all of it, answers.
#[tokio::test(start_paused = true)]
async fn zv_values() -> Result<()> {
    let _alone = COUNTED.lock().await;
    let from: usize = std::env::var("FROM").map_or(0, |v| v.parse().unwrap());
    let many: usize = std::env::var("MANY").map_or(12, |v| v.parse().unwrap());
    let (mut reads, mut differ, mut rows, mut multi) = (0, 0, 0, 0);
    for seed in from..from + many {
        let mut rng = Rng((seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)); for _ in 0..5 { rng.below(9); }
        let layers = [1, 1, 2, 3][rng.below(4)];
        let n = [40, 300, 1200, 4000][rng.below(4)];
        let span = [6, 50, n, 4 * n][rng.below(4)];
        SIZES.store(1, std::sync::atomic::Ordering::Relaxed);
        let site = site(layers).await?;
        let up = site.repository.branch("main").open().perform(&site.operator).await?;
        let stack = up.stack().perform(&site.operator).await?;
        for turn in 0..3 {
            let mut changes = Changes::new();
            for _ in 0..if turn == 0 { n } else { n / 6 + 1 } {
                let at = layer(rng.below(layers))?; let of = entity(10 + rng.below(n))?;
                for the in ["eg.v/near", "eg.v/far", "eg.v/state"] {
                    if rng.below(4) == 0 { continue; }
                    let is = if the == "eg.v/state" && rng.below(8) > 0 { Value::String(["open", "done", "t1"][rng.below(3)].into()) } else { some(&mut rng, span) };
                    let how = if rng.below(3) == 0 { multi += 1; Cardinality::Many } else { Cardinality::One };
                    changes.associate_in(at.clone(), the.parse()?, of.clone(), is, how);
                }
            }
            stack.assert(changes).perform(&site.operator).await?;
        }
        stack.sync(Download::MinimalRanges).perform(&site.operator).await?;
        let mut told = Analyzer::new()?; let checked = check(&told, CLAIMS); told.applied(&checked);
        for ask in 0..14 {
            let the = [":v/near", ":v/far"][rng.below(2)]; let other = [":v/near", ":v/far"][rng.below(2)];
            let low = rng.below(span); let wide = [2, 20, span][rng.below(3)]; let high = low + 1 + rng.below(wide);
            let layered = [" :in _", "", " :in memory:layer-1"][rng.below(if layers > 1 { 3 } else { 2 })];
            let range = format!("(?p {the} ?v{layered}) (?v >= {low}) (?v < {high})");
            let q = match rng.below(9) {
                0 => format!("(select (?p {the} {low}{layered}))"),
                1 => format!("(select (?p :v/state \"open\"{layered}))"),
                2 => format!("(select {range} (?p :v/state ?s{layered}))"),
                3 => format!("(select {range} (?q {other} ?v{layered}))"),
                4 => format!("(select (?p :v/state \"open\"{layered}) (?p {the} ?v{layered}))"),
                5 => format!("(select {range} (?p :v/state ?s{layered}) (?q {other} ?v{layered}) (?q :v/state ?s{layered}))"),
                6 => format!("(select (?p {the} ?v{layered}) (?v >= {low}))"),
                _ => format!("(select {range})"),
            };
            let checked = check(&told, &q); if checked.refusals().next().is_some() { println!("ZV refused {q} {:?}", checked.refusals().next()); continue; }
            let say = |a: dialog_notation::Answers| -> Vec<String> { let mut v: Vec<String> = match a.forms.into_iter().next().unwrap().answered { Ok(rows) => rows.iter().map(|r| format!("{r:?}")).collect(), Err(e) => vec![format!("ERR {e:?}")] }; v.sort(); v };
            let want = say(answer(&stack, &checked, &site.operator).await);
            for ahead in [false, true] {
                let replica = Replica::of(&site, ahead).await?;
                for again in 0..2 {
                    let got = say(answer(&replica.stack, &check(&replica.analyzer, &q), &replica.session).await);
                    reads += 1; rows += got.len();
                    if got != want { differ += 1;
                        let (a, b): (Vec<_>, Vec<_>) = (want.iter().filter(|r| !got.contains(r)).take(2).collect(), got.iter().filter(|r| !want.contains(r)).take(2).collect());
                        println!("ZV DIFFERS seed {seed} n {n} span {span} layers {layers} ask {ask} ahead {ahead} again {again} {q}: {} wanted {} missing {a:?} extra {b:?}", got.len(), want.len()); }
                }
            }
        }
    }
    println!("ZV {many} databases {reads} reads {rows} rows, {multi} claims beside others, {differ} differ");
    Ok(())
}

/// Joins of several premises, their first rows and all of them, on demand and ahead.
#[tokio::test(start_paused = true)]
async fn zj_joins() -> Result<()> {
    use futures_util::{StreamExt as _, TryStreamExt as _};
    use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
    let _alone = COUNTED.lock().await;
    for (n, layers) in [(300usize, 1usize), (6000, 1), (6000, 3)] {
        SIZES.store(n, std::sync::atomic::Ordering::Relaxed);
        let site = site_with(layers, &MORE).await?;
        for ahead in [false, true] {
            // One concept of several fields, none pinned, or the state pinned.
            for (what, fields, pinned) in [("near far", vec!["near", "far"], false), ("near far a b", vec!["near", "far", "a", "b"], false),
                ("far near a b c d e f", vec!["far", "near", "a", "b", "c", "d", "e", "f"], false), ("state=open a b c", vec!["state", "a", "b", "c"], true), ("state=open far near a b c d", vec!["state", "far", "near", "a", "b", "c", "d"], true)] {
                for taken in [1usize, 5, 20, 100, 100_000] {
                    let replica = Replica::of(&site, ahead).await?;
                    let with: serde_json::Map<_, _> = fields.iter().map(|f| (f.to_string(), serde_json::json!({ "the": format!("eg.v/{f}"), "as": if *f == "state" { "text:" } else { "natural:" }, "cardinality": "one" }))).collect();
                    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": with }))?;
                    let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this"));
                    for f in &fields { terms.insert(f.to_string(), if *f == "state" && pinned { Term::Constant(Value::String("open".into())) } else { Term::var(*f) }); }
                    simulation::lockstep(true); simulation::reset_tally();
                    let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
                    let source = replica.stack.query();
                    let rows: Vec<_> = source.select(ConceptQuery { predicate, terms }).perform(&replica.session).take(taken).try_collect().await?;
                    let cost = Cost { bytes: simulation::tally().total().1, trips: simulation::longest_chain() - chain, blocks: simulation::get_ledger().since(&gets).unique_blocks() };
                    simulation::lockstep(false);
                    say(&format!("{n} x{layers} ahead={ahead} concept {what} first {taken} ({} rows)", rows.len()), cost);
                }
            }
            // Joins across entities, by a value one row binds, narrow and wide.
            for asked in [
                "(?p :v/near ?v) (?q :v/far ?v) (?q :v/a ?w)", "(?p :v/near ?v) (?v < 200) (?q :v/far ?v) (?q :v/a ?w) (?r :v/b ?w)",
                "(?p :v/state \"open\") (?p :v/near ?v) (?v < 400) (?q :v/far ?v)", "(?p :v/far ?v) (?v < 150) (?p :v/a ?a) (?p :v/b ?b) (?p :v/c ?c)",
                "(?p :v/a ?a) (?a < 90) (?q :v/b ?a) (?r :v/c ?a) (?s :v/d ?a)", "(?p :v/near 7) (?p :v/a ?w) (?q :v/b ?w) (?q :v/far ?z)"] {
                let q = format!("(select {})", asked.replace(") (?q", " :in _) (?q").replace(") (?p", " :in _) (?p"));
                for q in [format!("(select {asked})"), q] {
                    let replica = Replica::of(&site, ahead).await?;
                    if check(&replica.analyzer, &q).refusals().next().is_some() { continue; }
                    let (rows, cost) = replica.read(&q).await?;
                    say(&format!("{n} x{layers} ahead={ahead} {q} ({rows} rows)"), cost);
                }
            }
        }
    }
    Ok(())
}
