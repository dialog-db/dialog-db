//! Scratch: random recursions against a plain fixpoint worked out here, live over commits and cold, and the time of large ones.
#![cfg(not(target_arch = "wasm32"))]
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::Context as _;
use anyhow::{Result, ensure};
use dialog_capability::Provider;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_query::attribute::Relation;
use dialog_query::{AttributeStatement, Cardinality};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{InductiveRule, Parameters, Term};
use dialog_repository::{HeldCaches, RepositoryExt as _};
use dialog_repository::helpers::{Counting, Order};
use dialog_corpus::{FetchBudget, Speculation};
use dialog_credentials::SignerCredential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::Session;
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_repository::{Download, Repository, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use serde_json::{Value as Json, json};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9); z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb); z ^ (z >> 31) }
    fn below(&mut self, n: usize) -> usize { (self.next() % n as u64) as usize }
    fn pick<T: Copy>(&mut self, of: &[T]) -> T { of[self.below(of.len())] }
    fn one_in(&mut self, n: usize) -> bool { self.below(n) == 0 }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Is { Var(&'static str), Blank, Text(usize), Thing(usize) }
#[derive(Clone, Copy, PartialEq, Debug)]
struct Cond { the: &'static str, of: &'static str, is: Is, concept: bool }
#[derive(Clone, Debug)]
struct Rule { head: &'static str, when: Vec<Cond>, unless: Vec<Cond> }

type Pair = (String, String);
type World = BTreeMap<&'static str, BTreeSet<Pair>>;

const LINKS: [&str; 2] = ["g/link0", "g/link1"];
const TEXTS: [&str; 2] = ["g/kind", "g/text"];

fn textual(the: &str) -> bool { TEXTS.contains(&the) }
fn var(name: &str) -> Json { let name = match name { "a" => "this", "z" => "v", it => it }; json!({ "?": { "name": name } }) }
fn thing(at: usize) -> String { format!("t:{at}") }
fn kind(at: usize) -> String { format!("kind{at}") }

fn spelled(cond: &Cond) -> Json {
    let is = match cond.is { Is::Var(name) => var(name), Is::Blank => json!({ "?": {} }), Is::Text(at) => json!(kind(at)), Is::Thing(at) => json!({ "entity:": thing(at) }) };
    match cond.concept {
        true => json!({ "assert": { "with": { "v": { "the": cond.the, "as": if textual(cond.the) { "text:" } else { "entity:" }, "cardinality": "many" } } }, "where": { "this": var(cond.of), "v": is } }),
        false => json!({ "assert": { "the": { "symbol:": cond.the }, "cardinality": "many" }, "where": { "of": var(cond.of), "is": is } }),
    }
}
fn deduced(rule: &Rule) -> Json {
    let mut json = json!({
        "deduce": { "with": { "v": { "the": rule.head, "as": "entity:", "cardinality": "many" } } },
        "when": rule.when.iter().map(spelled).collect::<Vec<_>>()
    });
    if !rule.unless.is_empty() { json["unless"] = rule.unless.iter().map(spelled).collect::<Vec<_>>().into(); }
    json
}
fn every(the: &str, of: Option<usize>, is: Option<usize>) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({ "with": { "v": { "the": the, "as": "entity:", "cardinality": "many" } } }))?;
    let mut terms = Parameters::new();
    let term = |at: Option<usize>, name: &str| -> Result<Term<dialog_query::types::Any>> { Ok(match at { Some(at) => Term::Constant(Value::Entity(thing(at).parse()?)), None => Term::var(name) }) };
    terms.insert("this".into(), term(of, "this")?);
    terms.insert("v".into(), term(is, "v")?);
    Ok(ConceptQuery { predicate, terms })
}

fn matches(world: &World, conds: &[Cond], bound: &BTreeMap<&'static str, String>, found: &mut dyn FnMut(&BTreeMap<&'static str, String>)) {
    let Some((cond, rest)) = conds.split_first() else { return found(bound) };
    let Some(pairs) = world.get(cond.the) else { return };
    for (of, is) in pairs {
        if bound.get(cond.of).is_some_and(|held| held != of) { continue }
        let mut next = bound.clone();
        next.insert(cond.of, of.clone());
        match cond.is {
            Is::Blank => {}
            Is::Text(at) => if *is != kind(at) { continue },
            Is::Thing(at) => if *is != thing(at) { continue },
            Is::Var(name) => { if next.get(name).is_some_and(|held| held != is) { continue } next.insert(name, is.clone()); }
        }
        matches(world, rest, &next, found);
    }
}
/// The plain fixpoint: `d/n` first, which is not recursive, then the others until nothing is new.
fn fixpoint(base: &World, rules: &[Rule]) -> World {
    let mut world = base.clone();
    for only in [true, false] {
        loop {
            let mut new = Vec::new();
            for rule in rules.iter().filter(|rule| (rule.head == "d/n") == only) {
                matches(&world, &rule.when, &BTreeMap::new(), &mut |bound| {
                    let kept = !rule.unless.iter().any(|cond| {
                        let mut any = false;
                        matches(&world, std::slice::from_ref(cond), bound, &mut |_| any = true);
                        any
                    });
                    if kept { new.push((rule.head, (bound["a"].clone(), bound["z"].clone()))); }
                });
            }
            let mut grew = false;
            for (the, pair) in new { grew |= world.entry(the).or_default().insert(pair); }
            if !grew { break }
        }
    }
    world
}

fn program(rng: &mut Rng) -> Vec<Rule> {
    let mut rules = Vec::new();
    let concept = |rng: &mut Rng, form: usize| match form { 0 => false, 1 => true, _ => rng.one_in(2) };
    rng.below(3); let form = 1;
    let link = |rng: &mut Rng, of, is| Cond { the: rng.pick(&LINKS), of, is: Is::Var(is), concept: concept(rng, form) };
    let side = |rng: &mut Rng, of| match rng.below(6) {
        0 | 1 => Cond { the: "g/kind", of, is: Is::Text(rng.below(3)), concept: concept(rng, form) },
        2 => Cond { the: "g/text", of, is: Is::Blank, concept: concept(rng, form) },
        3 => Cond { the: "g/kind", of, is: Is::Var("k"), concept: concept(rng, form) },
        4 => Cond { the: rng.pick(&LINKS), of, is: Is::Blank, concept: concept(rng, form) },
        _ => Cond { the: rng.pick(&LINKS), of, is: Is::Thing(rng.below(6)), concept: concept(rng, form) },
    };
    let derived = |rng: &mut Rng, the, of, is| Cond { the, of, is: Is::Var(is), concept: concept(rng, form) };
    if rng.one_in(2) { let when = vec![link(rng, "a", "z"), side(rng, "z")]; rules.push(Rule { head: "d/n", when, unless: vec![] }); }
    let mutual = rng.one_in(2);
    let heads: &[&'static str] = if mutual { &["d/p", "d/q"] } else { &["d/p"] };
    for (at, head) in heads.iter().enumerate() {
        let other = heads[(at + 1) % heads.len()];
        let mut when = vec![link(rng, "a", "z")];
        if rng.one_in(2) { when.push(side(rng, "a")); }
        rules.push(Rule { head, when, unless: vec![] });
        for _ in 0..1 + rng.below(2) {
            let mut when = match rng.below(6) {
                0 => vec![link(rng, "a", "y"), derived(rng, other, "y", "z")],
                1 => vec![derived(rng, other, "a", "y"), link(rng, "y", "z")],
                2 => vec![derived(rng, head, "a", "y"), derived(rng, other, "y", "z")],
                3 => vec![link(rng, "a", "z"), derived(rng, other, "z", "y")],
                4 => vec![derived(rng, other, "z", "a")],
                _ => vec![link(rng, "a", "y"), derived(rng, other, "y", "w"), derived(rng, head, "w", "z")],
            };
            for _ in 0..rng.below(4) { let names: &[&'static str] = if when.iter().any(|it| it.of == "y" || it.is == Is::Var("y")) { &["a", "z", "y"] } else { &["a", "z"] }; let of = rng.pick(names); when.push(side(rng, of)); }
            if rng.one_in(4) { when.push(link(rng, "a", "z")); }
            for at in (1..when.len()).rev() { let to = rng.below(at + 1); when.swap(at, to); }
            let mut unless = Vec::new();
            if rng.one_in(3) { let of = rng.pick(&["a", "z"]); unless.push(side(rng, of)); if unless[0].is == Is::Var("k") { unless[0].is = Is::Text(0); } }
            if rules[0].head == "d/n" && rng.one_in(2) { unless.push(derived(rng, "d/n", "a", "z")); }
            rules.push(Rule { head, when, unless });
        }
    }
    rules
}

fn stated(the: &str, (of, is): &Pair) -> Result<AttributeStatement> {
    let is = if textual(the) { Value::String(is.clone()) } else { Value::Entity(is.parse()?) };
    Ok(AttributeStatement { the: Relation::from(the.parse::<CorpusRelation>()?), of: of.parse()?, is, cause: None, cardinality: Some(Cardinality::Many), pick: None })
}
/// A space served from a folder, and new replicas of it that hold its head and none of its blocks.
type Operator = dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, Session>;
struct Upstream { operator: Operator, repository: Repository<SignerCredential>, address: SiteAddress, at: std::sync::atomic::AtomicU64 }
type Env = Counting<Operator>;
impl Upstream {
    async fn new() -> Result<Self> {
        let seed = Seed::new(2703);
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile.space(unique_name("rec")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
        let location = Location::new(Directory::Temp, unique_name("rec"));
        let site = FileSystem::open(&location).await?;
        repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let origin = contact(seed.signer("origin").await?.did());
        origin.clone().add_address(address.clone()).name("origin").perform(&operator).await?;
        Ok(Self { operator, repository, address, at: std::sync::atomic::AtomicU64::new(9000) })
    }
    /// `changes`, each a commit, as the branch `name` of the remote.
    async fn write(&self, name: &str, rules: &[DeductiveRuleDescriptor], facts: &[(&str, Pair)]) -> Result<()> {
        let branch = self.repository.branch(name).open().perform(&self.operator).await?;
        let origin = contact(Seed::new(2703).signer("origin").await?.did());
        let remote = origin.connect().repository(self.repository.did()).open().perform(&self.operator).await?;
        let served = remote.branch(name).open().perform(&self.operator).await?;
        branch.set_upstream(served).perform(&self.operator).await?;
        { let mut t = branch.transaction(); for rule in rules { t = t.assert(&rule.clone().compile()?); } for (the, pair) in facts { t = t.assert(stated(the, pair)?); } t.commit().publish().perform(&self.operator).await?; }
        branch.push().perform(&self.operator).await?.context("push")?;
        Ok(())
    }
    async fn cold(&self, name: &str, ahead: bool) -> Result<(Env, dialog_repository::Branch)> {
        let (session, peer) = Seed::new(if std::env::var("ZSAME").is_ok() { 9000 } else { self.at.fetch_add(1, Ordering::SeqCst) }).session_with_peer().await;
        Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
        peer.access().save(self.repository.access().claim(&self.repository).delegate(peer.did()).perform(&self.operator).await?).perform(&session).await?;
        let replica = peer.space("replica").open().perform(&session).await?;
        let origin = contact(Seed::new(2703).signer("origin").await?.did());
        origin.clone().add_address(self.address.clone()).name("origin").perform(&session).await?;
        let remote = origin.connect().repository(self.repository.did()).open().perform(&session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = remote.branch(name).open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        branch.pull(Download::MinimalRanges).perform(&session).await?.context("the head")?;
        let env = Counting::new(session); env.reset();
        Ok((env, branch))
    }
}


#[tokio::test(flavor = "multi_thread")]
async fn zz_few() -> Result<()> {
    let at = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    for seed in at("ZFROM", 0)..at("ZTO", 20) {
        match tokio::time::timeout(std::time::Duration::from_secs(60), few(seed)).await { Err(_) => println!("ZF-LONG {seed}"), Ok(Err(error)) => println!("ZF-ERR {seed} {error:#}"), Ok(Ok(())) => {} }
    }
    Ok(())
}
async fn few(seed: u64) -> Result<()> {
    let mut rng = Rng(seed.wrapping_mul(6113) + 3);
    let things = rng.pick(&[1500, 3000, 6000]);
    let starts = rng.pick(&[1, 2, 4, 8, 20]);
    let shares = [rng.pick(&[2, 5, 12]), rng.pick(&[5, 12, 40]), rng.pick(&[5, 12, 200])];
    let hub = rng.pick(&[0, 0, 200, 800]);
    let mut rules = program(&mut rng);
    for rule in rules.iter_mut().filter(|rule| rule.head != "d/n" && !rule.when.iter().any(|cond| cond.the.starts_with("d/"))) {
        rule.when = vec![Cond { the: "g/start", of: "a", is: Is::Var("z"), concept: rule.when[0].concept }];
    }
    let mut facts: Vec<(&str, Pair)> = Vec::new();
    for one in 0..things {
        let of = shares.iter().position(|share| rng.below(*share) == 0).unwrap_or(9);
        facts.push(("g/kind", (thing(one), kind(of))));
        facts.push(("g/text", (thing(one), format!("text {one}"))));
        for the in LINKS { let to = if hub > 0 && rng.below(things) < hub { rng.below(6) } else { rng.below(things) }; facts.push((the, (thing(one), thing(to)))); }
    }
    for _ in 0..starts { facts.push(("g/start", (thing(rng.below(things)), thing(rng.below(things))))); }
    let told = rules.iter().map(|rule| Ok(serde_json::from_value::<DeductiveRuleDescriptor>(deduced(rule))?)).collect::<Result<Vec<_>>>()?;
    let up = Upstream::new().await?;
    up.write("main", &told, &facts).await?;
    let mut line = Vec::new(); let mut rows = 0;
    for _ in 0..6 {
        let (env, branch) = up.cold("main", true).await?;
        let source = branch.query();
        let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", None, None)?).perform(&env).try_vec()).await;
        rows = done?.len(); line.push(trips.len());
    }
    println!("ZF {seed} heads={} rows={rows} {line:?}", rules.iter().map(|it| it.head).collect::<BTreeSet<_>>().len());
    Ok(())
}
