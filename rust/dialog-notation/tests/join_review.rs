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


    /// What the first `wanted` rows cost.
    async fn first(&self, asked: &str, wanted: usize) -> Result<(usize, u64, u64)> {
        let checked = check(&self.analyzer, StoredRules::None, asked, &self.session).await?;
        let query = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(q) => Some(q),
                _ => None,
            })
            .context("a query")?;
        let mut layer = self.stack.query();
        for rule in query.rules().iter() {
            layer = layer.with(rule.clone());
        }
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
        let mut found = 0;
        {
            let mut read = std::pin::pin!(layer.select(query.select.clone()).perform(&self.session));
            while found < wanted {
                match futures_util::StreamExt::next(&mut read).await {
                    Some(row) => {
                        row?;
                        found += 1;
                    }
                    None => break,
                }
            }
        }
        let trips = simulation::longest_chain() - chain;
        let blocks = simulation::get_ledger().since(&gets).unique_blocks();
        simulation::lockstep(false);
        Ok((found, trips, blocks))
    }

    /// The rows, sorted, or that it failed, with the trips and the requests.
    async fn ask(&self, asked: &str, fail: std::ops::Range<u64>) -> Result<(Option<Vec<String>>, u64, u64)> {
        let form = match asked.strip_prefix("CONCEPT ") {
            Some(json) => Err(serde_json_query(json)?),
            None => {
                let checked = check(&self.analyzer, StoredRules::None, asked, &self.session).await?;
                assert_eq!(checked.refusals().next(), None, "{asked}");
                Ok(checked)
            }
        };
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, gets) = (simulation::longest_chain(), simulation::get_ledger());
        let failing = !fail.is_empty();
        if failing {
            simulation::fail_gets(fail);
        }
        let found: Option<Vec<String>> = match form {
            Ok(checked) => {
                let answers = answer(&self.stack, &checked, &self.session).await;
                let form = answers.forms.into_iter().next().context("one form")?;
                match form.answered {
                    Ok(rows) => Some(rows.iter().map(ToString::to_string).collect()),
                    Err(error) if failing => {
                        let _ = error;
                        None
                    }
                    Err(error) => anyhow::bail!("{asked}: {error:?}"),
                }
            }
            Err(query) => {
                use dialog_query::query::Output as _;
                match self.stack.query().select(query).perform(&self.session).try_vec().await {
                    Ok(rows) => Some(rows.iter().map(|row| {
                        let of = |name: &&str| row.get::<u128>(name).ok();
                        format!("{} {:?}", row.entity(), NAMES.iter().map(|name| of(name)).collect::<Vec<_>>())
                    }).collect()),
                    Err(_) if failing => None,
                    Err(error) => anyhow::bail!("{asked}: {error:?}"),
                }
            }
        };
        let trips = simulation::longest_chain() - chain;
        let blocks = simulation::get_ledger().since(&gets).unique_blocks();
        if failing {
            simulation::fail_gets(0..0);
        }
        simulation::lockstep(false);
        let found = found.map(|mut rows| {
            rows.sort();
            rows
        });
        Ok((found, trips, blocks))
    }
}

/// `a b? c?` as a read of a concept of these fields.
fn serde_json_query(fields: &str) -> Result<dialog_query::ConceptQuery> {
    let mut terms = dialog_query::Parameters::new();
    terms.insert("this".into(), dialog_query::Term::var("this"));
    let mut with = Vec::new();
    for field in fields.split(' ') {
        let name = field.trim_end_matches('?');
        with.push(format!(
            "\"{name}\":{{\"the\":\"eg.v/{name}\",\"as\":\"natural:\",\"cardinality\":\"one\"{}}}",
            if field.ends_with('?') { ",\"optional\":true" } else { "" }
        ));
        terms.insert(name.into(), dialog_query::Term::var(name));
    }
    let checked = ipld(&format!("{{\"with\":{{{}}}}}", with.join(",")))?;
    Ok(dialog_query::ConceptQuery { predicate: checked, terms })
}
fn ipld(text: &str) -> Result<dialog_query::ConceptDescriptor> {
    Ok(serde_json::from_str(text)?)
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

const NAMES: [&str; 13] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m"];

fn told() -> String {
    let mut text = String::new();
    if let Ok(told) = std::env::var("TOLD") {
        return told;
    }
    if std::env::var("VALUES").is_ok() {
        for name in ["a", "b", "c", "d", "g", "h", "n", "r", "s"] {
            text += &format!("(concept :v/{name} :the eg.v/{name} :as natural)\n");
        }
        text += "(concept :v/e :the eg.v/e :as text)\n(concept :v/f :the eg.v/f :as text)\n";
        text += "(concept :v/to :the eg.v/to :as entity)\n(concept :v/up :the eg.v/up :as entity)\n";
        // One derived beside what is stored of it, one that joins two written
        // values itself, and a recursion that does.
        text += "(rule (deduce (?p :v/r* ?x)) (?p :v/c* ?x) (?p :v/d* 1))\n";
        text += "(rule (deduce (?p :v/s* ?x)) (?p :v/a* 1) (?p :v/b* 3) (?p :v/c* ?x))\n";
        text += "(rule (deduce (?p :v/up* ?q)) (?p :v/to ?q) (?p :v/a* 1) (?p :v/b* 2))\n";
        text += "(rule (deduce (?p :v/up* ?q)) (?p :v/up* ?m) (?m :v/to ?q) (?m :v/a* 1) (?m :v/b* 2))\n";
        return text;
    }
    for name in NAMES {
        text += &format!("(concept :v/{name} :the eg.v/{name} :as natural)\n");
    }
    text += "(concept :v/r :the eg.v/r :as natural)\n(concept :v/out :the out.v/x :as any)\n";
    // One relation that a rule derives.
    text += "(rule (deduce (?p :v/r ?x)) (?p :v/c ?x))\n";
    text
}

/// A random body: required reads, optional ones, what is computed.
fn body(rng: &mut Rng, size: usize) -> String {
    let mut parts = Vec::new();
    let mut bound = Vec::new();
    let mut names: Vec<&str> = NAMES.to_vec();
    names.push("r");
    let required = 1 + rng.below(3);
    let optional = match rng.below(4) {
        0 => 0,
        1 => 1 + rng.below(3),
        2 => 4 + rng.below(4),
        _ => 10,
    };
    let thing = if rng.below(8) == 0 { format!("p:{}", 1_000_000 + rng.below(size)) } else { "?p".into() };
    for at in 0..required + optional {
        if names.is_empty() { break; }
        let name = names.remove(rng.below(names.len()));
        if at < required {
            if at == 0 && rng.below(5) == 0 {
                parts.push(format!("({thing} :v/{name} {})", rng.below(size)));
                continue;
            }
            parts.push(format!("({thing} :v/{name} ?{name}{name})"));
            bound.push((format!("?{name}{name}"), false));
        } else {
            parts.push(format!("({thing} :v/{name} (option ?{name}{name}))"));
            bound.push((format!("?{name}{name}"), true));
        }
    }
    let computed = rng.below(3);
    for at in 0..computed {
        if bound.is_empty() { break; }
        let of = bound[rng.below(bound.len())].clone();
        let with = bound[rng.below(bound.len())].clone();
        let part = match rng.below(5) {
            _ if of.1 => format!("({{:source {} :fallback {}}} coalesce ?z{at})", of.0, rng.below(9)),
            0 if !with.1 => format!("({{:of {} :with {}}} math-sum ?z{at})", of.0, with.0),
            1 if !with.1 => format!("({} <= {})", of.0, with.0),
            2 if !with.1 => format!("(unless ({} <= {}))", of.0, with.0),
            3 => format!("({} < {})", of.0, rng.below(size)),
            _ => format!("({{:of {} :with 1}} math-sum ?z{at})", of.0),
        };
        parts.push(part);
    }
    if rng.below(8) == 0 && thing == "?p" {
        parts.push(format!("(unless (?p :v/{} _))", NAMES[rng.below(NAMES.len())]));
    }
    parts.join(" ")
}

/// Which value a thing has of a relation: 1 every second one, 2 one in eight,
/// 3 one in 200, 4 one in 2,000, or a number of its own.
fn level(of: usize, nth: usize, seed: u64) -> usize {
    let mut rng = Rng((of as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (nth as u64 + 3).wrapping_mul(0xD1B5_4A32) ^ seed.wrapping_mul(0xABCD_EF01_2345));
    for _ in 0..4 {
        rng.below(3);
    }
    match rng.below(2_000) {
        0 => 4,
        1..=10 => 3,
        11..=260 => 2,
        261..=1260 => 1,
        _ => 100 + of,
    }
}

fn joined(rng: &mut Rng, size: usize) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut names: Vec<&str> = vec!["a", "b", "c", "d", "e", "f"];
    let value = |rng: &mut Rng, name: &str| {
        let value = [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 3, 3, 4, 5, 100 + rng.below(size)][rng.below(16)];
        if matches!(name, "e" | "f") { format!("\"v{value}\"") } else { value.to_string() }
    };
    let star = |rng: &mut Rng| if rng.below(4) == 0 { "" } else { "*" };
    let pinned = 2 + rng.below(6) / 5;
    let mut free = 0;
    for _ in 0..pinned {
        let name = names.remove(rng.below(names.len()));
        let (value, star) = (value(rng, name), star(rng));
        parts.push(format!("(?p :v/{name}{star} {value})"));
    }
    for _ in 0..rng.below(4) {
        let name = names[rng.below(names.len())];
        let read = value(rng, name);
        free += 1;
        let part = match rng.below(14) {
            0 => format!("(?p :v/r* {})", [1, 1, 2, 3, 4, 5][rng.below(6)]),
            1 => format!("(?p :v/r* ?x{free})"),
            2 => format!("(?p :v/{name} (option ?x{free}))"),
            3 => format!("(?p :v/g (option ?x{free})) (?p :v/h (option ?y{free}))"),
            4 => format!("(unless (?p :v/{name}* {read}))"),
            5 => format!("(unless (?p :v/r* {}))", [1, 2, 3][rng.below(3)]),
            6 => format!("(?p :v/to ?q) (?q :v/{name}* {read})"),
            7 => format!("(?q :v/to ?p) (?q :v/{name}* {read})"),
            8 => "(?q :v/to ?p)".to_string(),
            9 => format!("(?p :v/n ?n) (?q :v/n ?n) (?q :v/{name}* {read})"),
            10 => format!("(?p :v/n ?m{free}) (?m{free} < {})", rng.below(size)),
            11 => "(?p :v/up* ?z)".to_string(),
            12 => format!("(?p :v/s* {})", [1, 2, 3, 5][rng.below(4)]),
            _ => format!("(?p :v/{name}* ?x{free})"),
        };
        if !parts.contains(&part) {
            parts.push(part);
        }
    }
    // In any order, after one that a select may show.
    for at in (1..parts.len()).rev() {
        parts.swap(at, rng.below(at + 1));
    }
    let shown = |part: &String| !part.starts_with("(unless") && !part.contains('<') && !part.contains("option");
    let first = parts.iter().position(shown).unwrap_or(0);
    parts.swap(0, first);
    parts.join(" ")
}

fn bodies(rng: &mut Rng, size: usize) -> Vec<String> {
    let count = std::env::var("BODIES").ok().and_then(|n| n.parse().ok()).unwrap_or(60);
    if let Ok(asked) = std::env::var("QUERY") {
        return asked.split(';').map(|one| format!("(select {})", one.trim())).collect();
    }
    if std::env::var("VALUES").is_ok() {
        return (0..count).map(|_| format!("(select {})", joined(rng, size))).collect();
    }
    let mut asked = vec![
        "CONCEPT a b? c? d? e? f? g? h? i? j? k? l? m?".to_string(),
        "CONCEPT j a? b? c? d? e? f? g? h? i? k? l? m?".to_string(),
        "CONCEPT h a? b? c?".to_string(),
        "CONCEPT a h j?".to_string(),
        "CONCEPT a l? m?".to_string(),
    ];
    while asked.len() < count {
        if std::env::var("CONCEPTS").is_ok() {
            let mut names: Vec<&str> = NAMES.to_vec();
            let required = 1 + rng.below(3);
            let optional = rng.below(5);
            let mut fields = Vec::new();
            for at in 0..required + optional {
                let name = names.remove(rng.below(names.len()));
                fields.push(if at < required { name.to_string() } else { format!("{name}?") });
            }
            let fields = fields.join(" ");
            asked.push(format!("CONCEPT {fields}"));
            // The same by the notation, and by a rule's premises.
            let reads: Vec<String> = fields.split(' ').map(|field| match field.strip_suffix('?') {
                Some(name) => format!("(?p :v/{name} (option ?{name}{name}))"),
                None => format!("(?p :v/{field} ?{field}{field})"),
            }).collect();
            asked.push(format!("(select {})", reads.join(" ")));
            continue;
        }
        asked.push(format!("(select {})", body(rng, size)));
    }
    asked
}

#[tokio::test(start_paused = true)]
async fn joins() -> Result<()> {
    let _alone = simulation::counting().await;
    let env = |name: &str, or: u64| {
        std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or)
    };
    let told: &'static str = Box::leak(told().into_boxed_str());
    let failures = env("FAIL", 0);
    let sizes = std::env::var("SIZES").unwrap_or("20:1 600:1 2000:1 2000:3".into());
    for seed in env("FROM", 1)..env("TO", 3) {
        for one in sizes.split(' ') {
            let (size, layers) = one.split_once(':').context("size:layers")?;
            let (size, layers): (usize, usize) = (size.parse()?, layers.parse()?);
            let mut rng = Rng(0x9E37_79B9 ^ (seed * 7_919 + size as u64 * 31 + layers as u64));
            for _ in 0..9 { rng.below(7); }
            // One thing in how many has a field; `a` is had by every one.
            let every: Vec<(usize, usize)> = (0..NAMES.len())
                .map(|at| match at {
                    0 | 1 => (1, 0),
                    _ => ([1, 1, 2, 3, 7, 50, 400, usize::MAX][rng.below(8)], rng.below(5)),
                })
                .collect();
            // Fields may stand in more than one layer.
            let twice = rng.below(3) == 0;
            let made = |own: &mut Changes, at: usize| -> Result<()> {
                for of in 0..size {
                    if of % layers != at && !(twice && of % 5 == at) { continue; }
                    if std::env::var("VALUES").is_ok() {
                        let mut tell = |name: &str, value: Value| -> Result<()> {
                            own.associate_in(layer(at)?, format!("eg.v/{name}").parse()?, format!("p:{}", 1_000_000 + of).parse()?, value, Cardinality::Many);
                            Ok(())
                        };
                        for (nth, name) in ["a", "b", "c", "d", "e", "f"].iter().enumerate() {
                            // Some have a second value beside.
                            for again in 0..=(of % 3 == 1) as usize {
                                let value = level(of, nth + 10 * again, seed);
                                let text = nth >= 4;
                                tell(name, if text { Value::String(format!("v{value}")) } else { Value::UnsignedInt(value as u128) })?;
                            }
                        }
                        if of % 3 == 0 { tell("g", Value::UnsignedInt(of as u128))?; }
                        if of % 50 == 0 { tell("h", Value::UnsignedInt(of as u128))?; }
                        if of % 400 == 0 { tell("r", Value::UnsignedInt(3))?; }
                        tell("n", Value::UnsignedInt((of / 2) as u128))?;
                        tell("to", Value::Entity(format!("p:{}", 1_000_000 + (of * 7 + 1) % size).parse()?))?;
                        continue;
                    }
                    for (nth, name) in NAMES.iter().enumerate() {
                        let (every, from) = every[nth];
                        if every == usize::MAX || of % every != from % every { continue; }
                        own.associate_in(
                            layer(at)?,
                            format!("eg.v/{name}").parse()?,
                            format!("p:{}", 1_000_000 + of).parse()?,
                            Value::UnsignedInt(((of * (7 + 2 * nth) + at) % size) as u128),
                            Cardinality::One,
                        );
                    }
                }
                Ok(())
            };
            let site = site_of(Seed::new(9_000 + seed * 100 + size as u64 + layers as u64), told, layers, made).await?;
            for ahead in [false, true] {
                let mut rng = Rng(77 + seed * 1_000 + size as u64 + layers as u64);
                for one in bodies(&mut rng, size) {
                    let cold = Replica::of(&site, ahead).await?;
                    if !one.starts_with("CONCEPT") {
                        let checked = check(&cold.analyzer, StoredRules::None, &one, &cold.session).await?;
                        if let Some(refused) = checked.refusals().next() {
                            println!("SKIP {one} {}", refused.message);
                            continue;
                        }
                    }
                    let (found, trips, blocks) = cold.ask(&one, 0..0).await?;
                    let found = found.context("rows")?;
                    let mut hash = std::hash::DefaultHasher::new();
                    std::hash::Hash::hash(&found, &mut hash);
                    println!(
                        "COST {seed} {size} {layers} {ahead} {one} | {} | {trips} {blocks} {}",
                        std::hash::Hasher::finish(&hash) as u32,
                        found.len()
                    );
                    if std::env::var("FIRST").is_ok() {
                        for wanted in [1, 20] {
                            let cold = Replica::of(&site, ahead).await?;
                            let (rows, trips, blocks) = cold.first(&one, wanted).await?;
                            println!("COST {seed} {size} {layers} {ahead} FIRST{wanted} {one} | {rows} | {trips} {blocks} {rows}");
                        }
                    }
                    for at in 1..=failures.min(blocks) {
                        for wide in [1, 2, 1_000] {
                            let cold = Replica::of(&site, ahead).await?;
                            let (told, _, asked) = cold.ask(&one, at..at + wide).await?;
                            let what = match &told {
                                None => "error",
                                Some(rows) if *rows == found => "same",
                                Some(_) => "WRONG",
                            };
                            println!("FAIL {seed} {size} {layers} {ahead} {one} | {at}+{wide} | {what} {asked} rows {:?} of {}", told.as_ref().map(Vec::len), found.len());
                            // The read made again answers.
                            let (again, _, _) = cold.ask(&one, 0..0).await?;
                            if again.as_ref() != Some(&found) {
                                println!("FAIL {seed} {size} {layers} {ahead} {one} | {at}+{wide} | WRONGAGAIN rows {:?} of {}", again.map(|a| a.len()), found.len());
                            }
                        }
                    }
                }
            }
            println!("DONE {seed} {size} {layers}");
        }
    }
    Ok(())
}
