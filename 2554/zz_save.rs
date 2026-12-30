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


const CLAIMS: &str = r#"(concept :l/at :the xyz.l.at :as {position entity}) (concept :l/seen :the xyz.l/seen :as entity) (concept :r/key :the xyz.r/key :as any) (concept :e/place :the xyz.e/place :as {:item entity :key text}) (concept :e/tidy :the xyz.e/tidy :as entity) (concept :e/hand :the xyz.e/hand :as {:item entity :key text}) (concept :p/key :the xyz.p/key :as {:item entity :key text}) (concept :c/note :the xyz.c/note :as text)"#;

/// What a save, and a command, costs a replica that holds nothing.
#[tokio::test(start_paused = true)]
async fn saves() -> Result<()> {
    let _alone = simulation::counting().await;
    let moves = r#"(rule (_ :e/place! {:item ?t}) (l:1 :l/at* {?k ?t}) (retract (l:1 :l/at* {?k ?t}))) (rule (_ :e/place! {:item ?t :key ?k}) (assert (l:1 :l/at* {?k ?t})))"#;
    let sees = r#"(rule (_ :e/tidy! ?x) (assert (l:2 :l/seen* ?x)))"#;
    let hands = r#"(rule (?e :e/hand! {:item ?t :key ?k}) (assert (?e :e/place! {:item ?t :key ?k})))"#;
    let concludes = r#"(rule (deduce (?e :p/key {:item ?t :key ?k})) (?e :e/hand! {:item ?t :key ?k})) (rule (deduce (?e :p/key {:item ?t :key ?k})) (?t :c/note ?k) (?e :e/hand! {:item ?t})) (rule (_ :p/key {:item ?t :key ?k}) (assert (l:1 :l/at* {?k ?t})))"#;
    for (name, rules) in [
        ("none", String::new()),
        ("sees", sees.to_string()),
        ("move", format!("{moves} {sees}")),
        ("hands on", format!("{moves} {hands} {sees}")),
        ("concludes", format!("{moves} {concludes} {sees}")),
    ] {
        for size in [20usize, 3000] {
            let claims: &'static str = Box::leak(format!("{CLAIMS} {rules}").into_boxed_str());
            let site = site_of(Seed::new(9_500 + size as u64), claims, 1, |own, at| {
                for of in 0..size {
                    let e: Entity = format!("t:{of}").parse()?;
                    own.associate_in(layer(at)?, "xyz.c/note".parse()?, e.clone(), Value::String(format!("N{of:0>40}")), Cardinality::One);
                    own.associate_in(layer(at)?, format!("xyz.l.at/N{:0>4}", 1000 + of).parse()?, "l:1".parse()?, Value::Entity(e), Cardinality::Many);
                }
                Ok(())
            }).await?;
            for ahead in [false, true] {
                for (what, text) in [
                    ("save", r#"(assert (t:77777 :c/note "x"))"#),
                    ("tidy", "(:e/tidy! x:1)"),
                    ("move", r#"(:e/place! {:item t:5 :key "N7"})"#),
                    ("hand", r#"(:e/hand! {:item t:5 :key "N7"})"#),
                    ("both", r#"(assert (t:77777 :c/note "x")) (:e/place! {:item t:5 :key "N7"})"#),
                    ("bad", r#"(:e/place! {:item t:5 :key "zz"})"#),
                ] {
                    let mut cold = Replica::of(&site, ahead).await?;
                    simulation::lockstep(true);
                    simulation::reset_tally();
                    let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
                    let checked = check(&cold.analyzer, &cold.branch, text, &cold.session).await?;
                    let done = apply(&mut cold.analyzer, &cold.branch, &checked, &cold.session).await;
                    let (trips, blocks) = (simulation::longest_chain() - chain, simulation::get_ledger().since(&gets).unique_blocks());
                    simulation::lockstep(false);
                    println!("COST {name} {size} {ahead} {what} | {} | {trips} {blocks}", match done { Ok(_) => "done".into(), Err(e) => e.to_string().chars().take(70).collect::<String>() });
                }
            }
        }
    }
    Ok(())
}
