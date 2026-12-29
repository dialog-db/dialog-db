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

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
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

async fn first(
    replica: &Replica,
    asked: &str,
    wanted: usize,
) -> Result<(usize, Cost, u64, Vec<String>)> {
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
    let mut seen = Vec::new();
    {
        let mut read = pin!(layer.select(query.select.clone()).perform(&replica.session));
        while found < wanted {
            match read.next().await {
                Some(row) => {
                    let row = row?;
                    let mut words: Vec<String> = row
                        .terms()
                        .iter()
                        .map(|(name, _)| format!("{name}={:?}", row.view(name)))
                        .collect();
                    words.sort();
                    seen.push(format!("{} {}", row.entity(), words.join(" ")));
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
    Ok((found, cost, bytes, seen))
}

use std::collections::{BTreeMap, BTreeSet, hash_map::DefaultHasher};
use std::hash::{Hash as _, Hasher as _};

fn hash(rows: &[String]) -> u64 {
    let mut h = DefaultHasher::new();
    rows.hash(&mut h);
    h.finish() % 1_000_000
}

const TOLD: &str = "
(concept :a/v :the eg.a/v :as any)
(concept :b/v :the eg.b/v :as any)
(concept :c/v :the eg.c/v :as any)
(concept :e/to :the eg.e/to :as entity)
(concept :e/n :the eg.e/n :as natural)
(concept :e/o :the eg.e/o :as text)
(concept :l/item :the eg.l/item :as natural)
(concept :m/both :the eg.m/both :as natural)
(concept :m/pair :the eg.m/pair :as natural)
(concept :m/rare :the eg.m/rare :as boolean)
(concept :r/up :the eg.r/up :as entity)
(concept :r/mark :the eg.r/mark :as boolean)
(rule (deduce (?p :m/both* ?k)) (?p :a/v* ?k) (?p :b/v* ?k))
(rule (deduce (?p :m/pair* ?k)) (?p :a/v* ?k) (?p :b/v* ?k) (?p :c/v* 5))
(rule (deduce (?p :m/rare true)) (?p :a/v* 4) (?p :b/v* 900))
(rule (deduce (?p :r/up* ?q)) (?p :e/to ?q) (?p :a/v* 77) (?p :b/v* 78))
(rule (deduce (?p :r/up* ?q)) (?p :r/up* ?m) (?m :e/to ?q) (?m :a/v* 77) (?m :b/v* 78))
(rule (deduce (?p :r/mark true)) (?p :a/v* 4) (?p :b/v* 900))
(rule (deduce (?p :r/mark true)) (?p :e/to ?q) (?q :r/mark true) (?p :a/v* 4) (?p :b/v* 6))
";
const GROUPS: usize = 40;

fn name(at: usize) -> String {
    format!("id:{at:0>5}")
}

/// What the entity `at` of `size` holds.
fn held(at: usize, size: usize) -> Vec<(&'static str, Value)> {
    let n = |n: usize| Value::from(n as u128);
    let t = |t: &str| Value::String(t.into());
    let own = at + 100;
    let mut held = vec![
        ("eg.a/v", t(&format!("t{own}"))),
        ("eg.b/v", t(&format!("t{own}"))),
        ("eg.a/v", n(own)),
        ("eg.b/v", n(own)),
        ("eg.e/n", n(at)),
        ("eg.e/o", t(&format!("{at:0>60}"))),
        (
            "eg.e/to",
            Value::Entity(name((at * 7 + 1) % size).parse().unwrap()),
        ),
    ];
    if at % 8 == 0 {
        held.extend([
            ("eg.a/v", n(4)),
            ("eg.b/v", n(4)),
            ("eg.c/v", n(5)),
            ("eg.a/v", t("most")),
            ("eg.b/v", t("most")),
        ]);
    }
    if at % 24 == 0 {
        held.push(("eg.b/v", n(6)));
        held.push(("eg.a/v", n(6)));
    }
    if at % 56 == 0 {
        held.push(("eg.b/v", n(7)));
        held.push(("eg.a/v", n(7)));
    }
    if at % 3 == 0 {
        held.push(("eg.a/v", n(77)));
    }
    if at % 40 == 3 {
        held.push(("eg.b/v", n(78)));
    }
    // Groups: the first is common in `a` and rare in `b`, each other the
    // other way about.
    let base = 1_000_000;
    if at % 8 == 1 {
        held.push(("eg.a/v", n(base)));
    }
    if at % (size / 4) == 1 {
        held.push(("eg.b/v", n(base)));
    }
    let group = 1 + at % (GROUPS - 1);
    held.push(("eg.b/v", n(base + group)));
    if at / (GROUPS - 1) % (size / 160) == 0 {
        held.push(("eg.a/v", n(base + group)));
    }
    held
}

fn queries(size: usize) -> Vec<String> {
    let mut asked: Vec<String> = Vec::new();
    if std::env::var("WRITTEN").is_ok() {
        for set in [
            vec!["(?p :a/v* 4)", "(?p :b/v* 900)"],
            vec!["(?p :a/v* 4)", "(?p :b/v* 7)", "(?p :c/v* 5)"],
            vec![
                "(?p :a/v* 4)",
                "(?p :b/v* 900)",
                "(?p :c/v* 5)",
                "(?p :e/n ?n)",
            ],
            vec!["(?p :a/v* 4)", "(?p :b/v* 7)", "(?q :e/to ?p)"],
            vec!["(?p :a/v* 4)", "(?p :e/to ?q)", "(?q :b/v* 7)"],
            vec![
                "(?p :a/v* 7)",
                "(?q :b/v* 4)",
                "(?p :e/n ?n)",
                "(?q :e/n ?n)",
            ],
            vec!["(?p :a/v* 4)", "(?p :b/v* 4)", "(?p :e/o ?o)"],
        ] {
            let mut orders: Vec<Vec<&str>> = vec![vec![]];
            for _ in 0..set.len() {
                orders = orders
                    .into_iter()
                    .flat_map(|order| {
                        set.iter()
                            .filter(|one| !order.contains(one))
                            .map(|one| [order.clone(), vec![*one]].concat())
                            .collect::<Vec<_>>()
                    })
                    .collect();
            }
            asked.extend(
                orders
                    .iter()
                    .map(|order| format!("(select {})", order.join(" "))),
            );
        }
        return asked;
    }
    let mid = size / 2;
    let pairs = [
        ("4", "900"),
        ("900", "4"),
        ("4", "6"),
        ("6", "4"),
        ("4", "7"),
        ("7", "4"),
        ("6", "7"),
        ("7", "6"),
        ("4", "4"),
        ("4", "3"),
        ("3", "4"),
        ("\"most\"", "\"t900\""),
        ("\"t900\"", "\"most\""),
        ("\"most\"", "4"),
        ("4", "\"most\""),
        ("\"none\"", "4"),
        ("4", "\"none\""),
        ("77", "78"),
        ("1000000", "1000000"),
        ("1000001", "1000001"),
    ];
    for (a, b) in pairs {
        for more in ["", "(?p :c/v* 5)", "(?p :e/n ?n) (?p :e/o ?o)"] {
            asked.push(format!("(select (?p :a/v* {a}) (?p :b/v* {b}) {more})"));
        }
    }
    for (a, b) in [
        ("4", "900"),
        ("900", "4"),
        ("4", "7"),
        ("7", "4"),
        ("\"most\"", "\"t900\""),
        ("6", "7"),
        ("4", "4"),
    ] {
        for more in [
            format!("(?p :e/n ?n) ({mid} <= ?n) (?n < {})", mid + 20),
            format!("(?p :e/n ?n) (10 <= ?n) (?n < {})", size - 10),
            "(?p :e/to ?q) (?q :e/o ?o)".into(),
            format!("(?p :e/to ?q) (?q :e/n ?n) (10 <= ?n) (?n < {})", size - 10),
            format!("(?p :e/n ?n) (10 <= ?n) (?n < {}) (?q :e/n ?n)", size - 10),
            "(unless (?p :c/v* 5))".into(),
            "(unless (?p :a/v* 6))".into(),
            "(unless (?p :m/both* 6))".into(),
            "(?p :m/rare true)".into(),
            "(?p :e/o (option ?o))".into(),
            "(?q :e/to ?p)".into(),
        ] {
            asked.push(format!("(select (?p :a/v* {a}) (?p :b/v* {b}) {more})"));
        }
        // Two entities, joined or not at all.
        asked.push(format!(
            "(select (?p :a/v* {a}) (?p :e/to ?q) (?q :b/v* {b}))"
        ));
        asked.push(format!(
            "(select (?p :a/v* {a}) (?q :b/v* {b}) (?q :e/to ?p))"
        ));
        asked.push(format!(
            "(select (?p :a/v* {a}) (?q :b/v* {b}) (?p :e/n ?n) (?q :e/n ?n))"
        ));
        asked.push(format!(
            "(select (?x :c/v* 5) (unless (?x :a/v* {a}) (?x :b/v* {b})))"
        ));
    }
    asked.extend(
        [
            "(select (?p :a/v* 900) (?q :b/v* 4))",
            "(select (?p :a/v* 900) (?q :b/v* 7))",
            "(select (?p :a/v* 4) (?q :b/v* 900))",
            "(select (id:list :l/item* ?k) (?p :m/both* ?k))",
            "(select (id:list :l/item* ?k) (?p :m/pair* ?k))",
            "(select (id:short :l/item* ?k) (?p :m/both* ?k))",
            "(select (id:list :l/item* ?k) (unless (_ :m/both* ?k)))",
            "(select (?p :m/both* 4))",
            "(select (?p :m/both* 1000000))",
            "(select (?p :m/both* 1000003))",
            "(select (?p :m/pair* 6))",
            "(select (?p :m/rare true))",
            "(select (?p :m/rare true) (?p :e/o ?o))",
            "(select (?p :r/up* ?q))",
            "(select (id:00003 :r/up* ?q))",
            "(select (?p :r/mark true))",
            "(select (?p :r/mark true) (?p :b/v* 7) (?p :a/v* 4))",
        ]
        .map(String::from),
    );
    // Values only a last small commit wrote, still buffered above the leaves.
    for (a, b) in [
        ("900", "\"late\""),
        ("\"late\"", "900"),
        ("7", "\"late\""),
        ("\"late\"", "7"),
    ] {
        asked.push(format!("(select (?p :a/v* {a}) (?p :b/v* {b}))"));
        asked.push(format!(
            "(select (?p :a/v* {a}) (?p :b/v* {b}) (?p :e/o ?o))"
        ));
    }
    // Values this session alone says.
    for (a, b) in [
        ("900", "\"mine\""),
        ("\"mine\"", "900"),
        ("7", "\"mine\""),
        ("\"mine\"", "7"),
    ] {
        asked.push(format!("@(select (?p :a/v* {a}) (?p :b/v* {b}))"));
    }
    asked
}

fn env(name: &str, or: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(or)
}

#[tokio::test(start_paused = true)]
async fn costs() -> Result<()> {
    let _alone = simulation::counting().await;
    let sizes = std::env::var("SIZES").unwrap_or("2000:1 16000:1 16000:3".into());
    let told: &'static str = TOLD;
    for part in sizes.split(' ') {
        let (size, layers) = part.split_once(':').unwrap();
        let (size, layers): (usize, usize) = (size.parse()?, layers.parse()?);
        let site = site_of(
            Seed::new(9_000 + env("SEED", 0) * 1_000_000 + size as u64 + layers as u64),
            told,
            layers,
            |own, at| {
                for of in (at..size).step_by(layers) {
                    for (the, is) in held(of, size) {
                        let how = if the.starts_with("eg.e") {
                            Cardinality::One
                        } else {
                            Cardinality::Many
                        };
                        own.associate_in(layer(at)?, the.parse()?, name(of).parse()?, is, how);
                    }
                }
                if at == 0 {
                    for k in 0..GROUPS {
                        own.associate_in(
                            layer(0)?,
                            "eg.l/item".parse()?,
                            "id:list".parse()?,
                            Value::from(1_000_000 + k as u128),
                            Cardinality::Many,
                        );
                        if k < 4 {
                            own.associate_in(
                                layer(0)?,
                                "eg.l/item".parse()?,
                                "id:short".parse()?,
                                Value::from(1_000_000 + k as u128),
                                Cardinality::Many,
                            );
                        }
                    }
                }
                Ok(())
            },
        )
        .await?;
        let upstream = site
            .repository
            .branch("main")
            .open()
            .perform(&site.operator)
            .await?;
        let stack = upstream.stack().perform(&site.operator).await?;
        let mut late = Changes::new();
        for of in (0..size).step_by(size / env("LATE", 1000) as usize) {
            for the in ["eg.a/v", "eg.b/v"] {
                late.associate_in(
                    layer(0)?,
                    the.parse()?,
                    name(of).parse()?,
                    Value::String("late".into()),
                    Cardinality::Many,
                );
            }
        }
        stack.assert(late).perform(&site.operator).await?;
        stack
            .sync(Download::MinimalRanges)
            .perform(&site.operator)
            .await?;
        for (_, ahead) in (0..env("REPEAT", 1)).flat_map(|n| [(n, false), (n, true)]) {
            for one in queries(size) {
                if let Ok(only) = std::env::var("ONLY") {
                    if !only.split(';').any(|only| one.contains(only)) {
                        continue;
                    }
                }
                for wanted in [1usize, 20, usize::MAX] {
                    let cold = Replica::of(&site, ahead).await?;
                    if one.starts_with('@') {
                        let mut mine = Changes::new();
                        for of in (0..size).step_by(size / 1000) {
                            for the in ["eg.a/v", "eg.b/v"] {
                                mine.associate(
                                    the.parse()?,
                                    name(of).parse()?,
                                    Value::String("mine".into()),
                                    Cardinality::Many,
                                );
                            }
                        }
                        cold.branch.overlay().apply(mine)?;
                    }
                    let read = first(&cold, one.trim_start_matches('@'), wanted).await;
                    let (found, cost, bytes, seen) = match read {
                        Ok(read) => read,
                        Err(e) => {
                            println!("FAILED {one}: {e:?}");
                            continue;
                        }
                    };
                    let mut sorted = seen.clone();
                    sorted.sort();
                    let kind = if wanted == usize::MAX { 0 } else { wanted };
                    println!(
                        "COST {size} {layers} {ahead} {kind} {one} | {found} {} {} | {} {} {bytes}",
                        hash(&sorted),
                        hash(&seen),
                        cost.trips,
                        cost.blocks
                    );
                }
            }
        }
        println!("DONE {size} {layers}");
    }
    Ok(())
}

/// The entity and the value of each row of `relation`, read plainly.
async fn plain(replica: &Replica, relation: &str) -> Result<BTreeSet<(String, String)>> {
    let rows = printed(replica, &format!("(select (?p :{relation}* ?v))")).await?;
    Ok(rows
        .iter()
        .map(|row| {
            let words: Vec<&str> = row
                .trim_matches(|c| c == '(' || c == ')')
                .split(' ')
                .collect();
            (words[0].to_string(), words[2..].join(" "))
        })
        .collect())
}

async fn printed(replica: &Replica, asked: &str) -> Result<Vec<String>> {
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
    let answers = answer(&replica.stack, &checked, &replica.session).await;
    let form = answers.forms.into_iter().next().context("one form")?;
    Ok(form
        .answered
        .map_err(|e| anyhow::anyhow!("{asked}: {e:?}"))?
        .iter()
        .map(|r| r.to_string())
        .collect())
}

/// The entity each row begins with.
fn who(rows: &[String]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.trim_start_matches('(')
                .split(' ')
                .next()
                .unwrap_or("")
                .to_string()
        })
        .collect()
}

const VALUES: [&str; 6] = ["1", "2", "3", "\"x\"", "\"y\"", "\"none\""];
fn random_value(rng: &mut Rng, relation: usize) -> Value {
    // How common a value is depends on the relation.
    let at = match (relation, rng.below(100)) {
        (0, 0..=49) | (1, 50..=59) | (2, 60..=89) => 0,
        (0, 50..=59) | (1, 0..=49) | (2, 0..=9) => 1,
        (_, 90..=92) => 2,
        (0, 60..=89) | (1, 60..=62) | (2, 10..=39) => 3,
        _ => 4,
    };
    match at {
        3 => Value::String("x".into()),
        4 => Value::String("y".into()),
        n => Value::from(n as u128 + 1),
    }
}

#[tokio::test(start_paused = true)]
async fn random_joins() -> Result<()> {
    let _alone = simulation::counting().await;
    let mut wrong = 0;
    let mut disordered = BTreeMap::<String, usize>::new();
    let mut reads = 0;
    let mut live_rows = 0;
    let (mut polls, mut full) = (0, 0);
    for seed in env("FROM", 1)..env("TO", 6) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            rng.below(3);
        }
        let layers = [1, 3][rng.below(2)];
        let size = [40, 700, 2500][rng.below(3)];
        const RELATIONS: [&str; 3] = ["eg.a/v", "eg.b/v", "eg.c/v"];
        let mut known: Vec<(usize, usize, usize, Value)> = Vec::new();
        let mut first_ = vec![Changes::new(); layers];
        for of in 0..size {
            first_[of % layers].associate_in(
                layer(of % layers)?,
                "eg.e/to".parse()?,
                name(of).parse()?,
                Value::Entity(name(rng.below(size)).parse()?),
                Cardinality::One,
            );
            for the in 0..3 {
                for _ in 0..1 + rng.below(2) {
                    let (at, is) = (rng.below(layers), random_value(&mut rng, the));
                    first_[at].associate_in(
                        layer(at)?,
                        RELATIONS[the].parse()?,
                        name(of).parse()?,
                        is.clone(),
                        Cardinality::Many,
                    );
                    known.push((at, the, of, is));
                }
            }
        }
        let site = site_of(Seed::new(7_000 + seed), TOLD, layers, |own, at| {
            first_[at].clone().assert(own);
            Ok(())
        })
        .await?;
        let upstream = site
            .repository
            .branch("main")
            .open()
            .perform(&site.operator)
            .await?;
        let more = |rng: &mut Rng,
                    known: &mut Vec<(usize, usize, usize, Value)>,
                    count: usize|
         -> Result<Changes> {
            let mut changes = Changes::new();
            for _ in 0..count {
                if rng.below(3) == 0 {
                    let (at, the, of, is) = known[rng.below(known.len())].clone();
                    changes.dissociate_in(
                        layer(at)?,
                        RELATIONS[the].parse()?,
                        name(of).parse()?,
                        is,
                    );
                } else {
                    let (at, the, of) = (rng.below(layers), rng.below(3), rng.below(size));
                    let is = random_value(rng, the);
                    changes.associate_in(
                        layer(at)?,
                        RELATIONS[the].parse()?,
                        name(of).parse()?,
                        is.clone(),
                        Cardinality::Many,
                    );
                    known.push((at, the, of, is));
                }
            }
            Ok(changes)
        };
        for _ in 0..2 {
            upstream.refresh(&site.operator).await?;
            let stack = upstream.stack().perform(&site.operator).await?;
            stack
                .assert(more(&mut rng, &mut known, size / 6 + 3)?)
                .perform(&site.operator)
                .await?;
            stack
                .sync(Download::MinimalRanges)
                .perform(&site.operator)
                .await?;
        }
        let mut mine = Changes::new();
        for _ in 0..size / 5 {
            let the = rng.below(3);
            mine.associate(
                RELATIONS[the].parse()?,
                name(rng.below(size)).parse()?,
                random_value(&mut rng, the),
                Cardinality::Many,
            );
        }
        for with in [false, true] {
            let held = Replica::of(&site, false).await?;
            if with {
                held.branch.overlay().apply(mine.clone())?;
            }
            let mut facts = Vec::new();
            for relation in ["a/v", "b/v", "c/v", "e/to"] {
                facts.push(plain(&held, relation).await?);
            }
            let of = |relation: usize, value: &str| -> BTreeSet<String> {
                facts[relation]
                    .iter()
                    .filter(|(_, v)| v == value)
                    .map(|(p, _)| p.clone())
                    .collect()
            };
            for a in VALUES {
                for b in VALUES {
                    let c = VALUES[rng.below(5)];
                    let (ha, hb, hc) = (of(0, a), of(1, b), of(2, c));
                    let both: BTreeSet<String> = ha.intersection(&hb).cloned().collect();
                    let to: BTreeMap<&String, &String> =
                        facts[3].iter().map(|(p, q)| (p, q)).collect();
                    let cases: Vec<(Vec<String>, BTreeSet<String>, &str)> = vec![
                        (
                            vec![format!("(?p :a/v* {a})"), format!("(?p :b/v* {b})")],
                            both.clone(),
                            "pair",
                        ),
                        (
                            vec![
                                format!("(?p :a/v* {a})"),
                                format!("(?p :b/v* {b})"),
                                format!("(?p :c/v* {c})"),
                            ],
                            both.intersection(&hc).cloned().collect(),
                            "three",
                        ),
                        (
                            vec![
                                format!("(?p :a/v* {a})"),
                                format!("(?p :b/v* {b})"),
                                format!("(unless (?p :c/v* {c}))"),
                            ],
                            both.difference(&hc).cloned().collect(),
                            "unless",
                        ),
                        (
                            vec![
                                format!("(?p :a/v* {a})"),
                                "(?p :e/to ?q)".into(),
                                format!("(?q :b/v* {b})"),
                            ],
                            ha.iter()
                                .filter(|p| to.get(p).is_some_and(|q| hb.contains(*q)))
                                .cloned()
                                .collect(),
                            "through",
                        ),
                    ];
                    for (parts, expected, kind) in cases {
                        let orders: Vec<Vec<usize>> = if parts.len() == 2 {
                            vec![vec![0, 1], vec![1, 0]]
                        } else {
                            if kind != "three" {
                                vec![vec![0, 1, 2], vec![0, 2, 1], vec![1, 0, 2]]
                            } else {
                                vec![vec![0, 1, 2], vec![2, 1, 0], vec![1, 0, 2]]
                            }
                        };
                        let mut sequences = BTreeSet::new();
                        for order in &orders {
                            for ahead in [false, true] {
                                // The entity each row is of is written first.
                                let text = format!(
                                    "(select {})",
                                    order
                                        .iter()
                                        .map(|at| parts[*at].clone())
                                        .collect::<Vec<_>>()
                                        .join(" ")
                                );
                                let cold = Replica::of(&site, ahead).await?;
                                if with {
                                    cold.branch.overlay().apply(mine.clone())?;
                                }
                                for (state, replica) in
                                    [("cold", &cold), ("again", &cold), ("held", &held)]
                                {
                                    let (_, _, _, seen) = first(replica, &text, usize::MAX).await?;
                                    reads += 1;
                                    let ps: Vec<String> =
                                        seen.iter().map(|row| entity_of(row)).collect();
                                    sequences.insert(hash(&ps));
                                    let set: BTreeSet<String> = ps.iter().cloned().collect();
                                    if set != expected || set.len() != ps.len() {
                                        wrong += 1;
                                        if wrong < 20 {
                                            println!(
                                                "WRONG {seed} {layers} {size} with={with} ahead={ahead} {state} {text}: {} rows of {} for {}; {:?}",
                                                ps.len(),
                                                set.len(),
                                                expected.len(),
                                                seen.first()
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        if sequences.len() > 1 {
                            *disordered
                                .entry(format!("{kind} layers={layers}"))
                                .or_default() += 1;
                        }
                    }
                }
            }
        }
        // Live queries while the counts move across what decides.
        for ahead in [false, true] {
            let replica = Replica::of(&site, ahead).await?;
            let stack = replica.branch.stack().perform(&replica.session).await?;
            let mut live = Vec::new();
            for (a, b) in [
                ("1", "2"),
                ("2", "1"),
                ("1", "3"),
                ("3", "1"),
                ("\"x\"", "\"x\""),
                ("\"x\"", "3"),
                ("1", "\"none\""),
            ] {
                for more in ["", "(?p :e/to ?q)", "(unless (?p :c/v* 1))", "(?p :c/v* 1)"] {
                    let one = format!("(select (?p :a/v* {a}) (?p :b/v* {b}) {more})");
                    let checked =
                        check(&replica.analyzer, StoredRules::None, &one, &replica.session).await?;
                    for rule in rules(&checked) {
                        replica.branch.overlay().assert(&rule)?;
                    }
                    let query = select(&checked).with_context(|| one.clone())?;
                    live.push((one, query.clone(), stack.subscription(query), Vec::new()));
                }
            }
            for step in 0..9 {
                for (one, query, live, kept) in &mut live {
                    if let Some(delta) = live
                        .poll(&replica.session)
                        .await
                        .map_err(|e| anyhow::anyhow!("{one}: {e:?}"))?
                    {
                        for gone in &delta.retracted {
                            match kept.iter().position(|row| row == gone) {
                                Some(at) => {
                                    kept.swap_remove(at);
                                }
                                None => {
                                    wrong += 1;
                                    println!("WRONG live {seed} {one}: gone twice");
                                }
                            }
                        }
                        for new in delta.asserted {
                            if kept.contains(&new) {
                                wrong += 1;
                                println!("WRONG live {seed} {one}: twice");
                            }
                            kept.push(new);
                        }
                    }
                    let layer = stack.query();
                    let fresh = dialog_query::query::Output::try_vec(
                        layer.select(query.clone()).perform(&replica.session),
                    )
                    .await?;
                    reads += 1;
                    if fresh.len() != kept.len() || fresh.iter().any(|row| !kept.contains(row)) {
                        wrong += 1;
                        println!(
                            "WRONG live {seed} step {step} {one}: {} for {}",
                            kept.len(),
                            fresh.len()
                        );
                    }
                }
                let count = [3, size / 10 + 1, size / 3 + 1][step % 3];
                let changes = more(&mut rng, &mut known, count)?;
                if step % 2 == 0 {
                    stack.assert(changes).perform(&replica.session).await?;
                } else {
                    upstream.refresh(&site.operator).await?;
                    let theirs = upstream.stack().perform(&site.operator).await?;
                    theirs.assert(changes).perform(&site.operator).await?;
                    theirs
                        .sync(Download::MinimalRanges)
                        .perform(&site.operator)
                        .await?;
                    stack
                        .sync(Download::MinimalRanges)
                        .perform(&replica.session)
                        .await?;
                }
            }
        }
        for ahead in [false, true] {
            let replica = Replica::of(&site, ahead).await?;
            let stack = replica.branch.stack().perform(&replica.session).await?;
            let mut live = Vec::new();
            for one in [
                "(select (?p :a/v* 1) (?p :b/v* \"y\"))",
                "(select (?p :b/v* \"y\") (?p :a/v* 1))",
                "(select (?p :a/v* 2) (?p :b/v* 3) (?p :c/v* 1))",
                "(select (?p :a/v* 1) (?p :b/v* 2) (unless (?p :c/v* 3)))",
                "(select (?p :a/v* 1) (?p :e/to ?q) (?q :b/v* 2))",
                "(select (?p :a/v* 1) (?q :b/v* 2) (?q :e/to ?p))",
                "(select (?p :a/v* \"none\") (?p :b/v* 1))",
            ] {
                let checked =
                    check(&replica.analyzer, StoredRules::None, one, &replica.session).await?;
                for rule in rules(&checked) {
                    replica.branch.overlay().assert(&rule)?;
                }
                let query = select(&checked).context("a query")?;
                live.push((one, query.clone(), stack.subscription(query), Vec::new()));
            }
            for step in 0..10 {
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
                    if fresh.len() != kept.len() || fresh.iter().any(|row| !kept.contains(row)) {
                        wrong += 1;
                        println!(
                            "WRONG live {seed} ahead={ahead} step {step} {one}: keeps {} for {}",
                            kept.len(),
                            fresh.len()
                        );
                    }
                    live_rows += fresh.len();
                    polls += 1;
                    full += usize::from(!fresh.is_empty());
                }
                let changes = more(&mut rng, &mut known, 1 + size / 20)?;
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
                        let the = rng.below(3);
                        session.associate(
                            RELATIONS[the].parse()?,
                            name(rng.below(size)).parse()?,
                            random_value(&mut rng, the),
                            Cardinality::Many,
                        );
                        replica.branch.overlay().apply(session)?;
                    }
                }
            }
        }
        println!("LIVE {seed} rows={live_rows} polls={polls} with rows={full}");
        println!(
            "DONE {seed} layers={layers} size={size} reads={reads} wrong={wrong} disordered={disordered:?}"
        );
    }
    assert!(
        full * 4 > polls,
        "live queries had rows in {full} of {polls} polls"
    );
    assert_eq!(wrong, 0);
    Ok(())
}

/// The entity a row binds `p` to, by its debug form.
fn entity_of(row: &str) -> String {
    row.split(' ').next().unwrap_or("").to_string()
}
