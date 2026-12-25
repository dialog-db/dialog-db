//! What the first page of a keyed list costs a replica that holds none of
//! the database: the round trips it waits for one after another and the
//! blocks it asks for, however the rule that reads the page is written.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result, ensure};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, answer, apply, check};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

/// The entries of each log, over every layer.
const ENTRIES: usize = 6_000;

/// The logs. One page is of each, so a rule of any page reads as many
/// windows.
const LOGS: usize = 2;

/// The entries of a window.
const WINDOW: usize = 50;

const CLAIMS: &str = "
(claim (:l/log {text entity}) :eg.l.log)
(claim (:l/name text) :eg.l/name)
(claim (:p/log entity) :eg.p/log)
(claim (:p/from text) :eg.p/from)
(claim (:p/to text) :eg.p/to)
(claim (:p/at natural) :eg.p/at)
(claim (:m/text text) :eg.m/text)
(claim (:l/alt {text entity}) :eg.l.alt)
(claim (:q/log entity) :eg.q/log)
(claim (:c/from text) :eg.c/from)
(claim (:c/to text) :eg.c/to)
(claim (:l/hot text) :eg.l/hot)
";

fn windows() -> Vec<(String, Vec<String>)> { std::fs::read_to_string(std::env::var("WINDOWS").unwrap()).unwrap().lines().filter(|l| !l.is_empty()).map(|l| { let mut p = l.split(" | "); (p.next().unwrap().to_string(), p.map(String::from).collect()) }).collect() }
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

/// The rule of the window `at`, its premises as listed or from the last.
fn rule(at: usize, reversed: bool) -> String {
    let all = windows(); let (name, premises) = &all[at];
    let mut premises = premises.to_vec();
    if reversed {
        premises.reverse();
    }
    format!(
        "(concept (?m :q/{name}{}* {{:k ?k :x ?x}}) {})\n",
        if reversed { "-reversed" } else { "" },
        premises.join(" ")
    )
}

fn rules() -> String {
    (0..windows().len())
        .flat_map(|at| [rule(at, false), rule(at, true)])
        .collect()
}

/// The entries of the logs that the layer `at` of `layers` holds: every
/// `layers`th, so each layer holds a part of every window.
fn entries(changes: &mut Changes, at: usize, layers: usize) -> Result<()> {
    for log in 0..LOGS {
        for entry in (at..ENTRIES).step_by(layers) {
            let member: Entity = format!("m:{log}-{entry}").parse()?;
            changes.associate_in(
                layer(at)?,
                format!("eg.l.log/n{}", 1_000_000 + entry).parse()?,
                format!("log:{log}").parse()?,
                Value::Entity(member.clone()),
                Cardinality::One,
            );
            changes.associate_in(
                layer(at)?,
                "eg.m/text".parse()?,
                member,
                Value::String(format!("{entry:0>100}")),
                Cardinality::One,
            );
        }
    }
    Ok(())
}

/// A served repository of `layers` layers, which hold the logs between them.
async fn site(layers: usize) -> Result<Site> {
    let seed = Seed::new(1_380 + layers as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("key-range-trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("key-range-trips"));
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
    let mut document = CLAIMS.to_string() + &rules();
    for log in 0..LOGS {
        document.push_str(&format!(
            "(assert (log:{log} :l/name \"log {log}\"))
             (assert (page:{log} :p/log log:{log} :p/at 3000
                      :p/from \"n1003000\" :p/to \"n1003050\"))\n"
        ));
    }
    let checked = check(&author, &document);
    { let r: Vec<_> = checked.refusals().map(|r| r.message.clone()).collect(); assert!(r.is_empty(), "{r:?}"); }
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    entries(&mut own, 0, layers)?;
    let mut put = |a: &str, e: String, v: Value| -> Result<()> { own.associate_in(layer(0)?, a.parse()?, e.parse()?, v, Cardinality::One); Ok(()) };
    for q in 0..6_000 { put("eg.q/log", format!("q:{q}"), Value::Entity(format!("log:{q}").parse()?))?; }
    put("eg.c/from", "cfg:0".into(), Value::String("n1003000".into()))?; put("eg.c/to", "cfg:0".into(), Value::String("n1003050".into()))?;
    put("eg.l/hot", "log:0".into(), Value::String("yes".into()))?;
    for e in 0..3_000 { put(&format!("eg.l.alt/n{}", 1_000_000 + e * 2), "log:0".into(), Value::Entity(format!("m:0-{e}").parse()?))?; }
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

/// What a read costs: the round trips it waits for one after another, the
/// requests and the blocks they are for.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Cost {
    trips: u64,
    requests: u64,
    blocks: u64,
}

/// What the window `at` costs a replica that pulled the head of `site` and
/// opened its stack, and what the same read then costs.
async fn cost(
    site: &Site,
    layers: usize,
    at: usize,
    reversed: bool,
    ahead: bool,
) -> Result<[Cost; 2]> {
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
    ensure!(stack.layers().len() >= layers, "{:?}", stack.layers());

    let mut analyzer = Analyzer::new()?;
    let told = check(&analyzer, &(CLAIMS.to_string() + &rules()));
    analyzer.applied(&told);
    let all = windows(); let (name, _) = &all[at];
    let checked = check(
        &analyzer,
        &format!(
            "(select (?m :q/{name}{}* ?v :in _))",
            if reversed { "-reversed" } else { "" }
        ),
    );
    { let r: Vec<_> = checked.refusals().map(|r| r.message.clone()).collect(); assert!(r.is_empty(), "{r:?}"); }
    let mut costs = Vec::new();
    for _ in 0..2 {
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, tally, gets) = (
            simulation::longest_chain(),
            simulation::tally(),
            simulation::get_ledger(),
        );
        let answers = answer(&stack, &checked, &session).await;
        costs.push(Cost {
            trips: simulation::longest_chain() - chain,
            requests: simulation::tally().since(&tally).total().0,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        });
        simulation::lockstep(false);
        let answered = answers.forms.into_iter().next().context("one form")?;
        let rows = answered
            .answered
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let mut said: Vec<String> = rows.iter().map(ToString::to_string).map(|r| r.replace("-reversed", "")).collect(); said.sort(); use std::hash::{Hash, Hasher}; let mut h = std::collections::hash_map::DefaultHasher::new(); said.hash(&mut h); ANS.with(|a| a.set((said.len(), h.finish())));
    }
    Ok([costs[0], costs[1]])
}

thread_local! { static ANS: std::cell::Cell<(usize, u64)> = const { std::cell::Cell::new((0, 0)) }; }
#[tokio::test(start_paused = true)]
async fn zz_trips() -> Result<()> {
    for layers in [1, 3] { let site = site(layers).await?;
        for (at, (name, _)) in windows().iter().enumerate() { for reversed in [false, true] { for ahead in [false, true] {
            match cost(&site, layers, at, reversed, ahead).await { Ok([c, w]) => { let (n, h) = ANS.with(|a| a.get()); println!("T {layers} {name} {} {} | {} {} {} | {} {} | {n} {h:x}", if reversed {"rev"} else {"fwd"}, if ahead {"ahead"} else {"demand"}, c.trips, c.requests, c.blocks, w.trips, w.requests) }, Err(e) => println!("T {layers} {name} {reversed} {ahead} | ERR {e:#}") } } } } }
    println!("ENDALL"); Ok(())
}
