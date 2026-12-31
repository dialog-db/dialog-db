//! Scratch: random recursions against a plain fixpoint worked out here, live over commits and cold, and the time of large ones.
#![cfg(not(target_arch = "wasm32"))]
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::{Result, ensure};
use dialog_capability::Provider;
use dialog_corpus::{Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_varsig::Principal as _;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_remote_fs::FsAddress;
use anyhow::Context as _;
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::{ConceptQuery, ZB_FAR, ZB_LOW, ZB_NEARS, ZB_OFF};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{InductiveRule, Parameters, Term};
use dialog_repository::{HeldCaches, RepositoryExt as _};
use dialog_repository::helpers::{Counting, Order};
use serde_json::{Value as Json, json};

type Vol = dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;
/// What is upstream, on a remote of its own, and replicas of it that hold none of its blocks.
struct Upstream { operator: Vol, repository: dialog_repository::Repository<dialog_credentials::SignerCredential>, address: dialog_repository::SiteAddress }
impl Upstream {
    async fn of(changes: Changes) -> Result<Self> {
        let seed = Seed::new(1396);
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile.space(unique_name("up")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
        let location = Location::new(Directory::Temp, unique_name("up"));
        let site = FileSystem::open(&location).await?;
        repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
        let address: dialog_repository::SiteAddress = dialog_repository::SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        upstream.transaction().integrate(changes).commit().publish().perform(&operator).await?;
        upstream.push().perform(&operator).await?.context("push")?;
        Ok(Self { operator, repository, address })
    }
    async fn cold(&self, ahead: bool) -> Result<(Counting<Vol>, dialog_repository::Branch)> {
        let keys = Seed::new(1441);
        let (session, peer) = keys.session_with_peer().await;
        Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
        peer.access().save(self.repository.access().claim(&self.repository).delegate(peer.did()).perform(&self.operator).await?).perform(&session).await?;
        let replica = peer.space(unique_name("replica")).create().with_credential(keys.signer("replica").await?).perform(&session).await?;
        let origin = connect("origin", self.address.clone(), self.repository.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        let env = Counting::new(session);
        branch.pull(dialog_repository::Download::MinimalRanges).perform(&env).await?.context("the head")?;
        env.reset();
        Ok((env, branch))
    }
}

async fn connect(name: &str, address: dialog_repository::SiteAddress, subject: dialog_capability::Did, env: &Vol) -> Result<dialog_repository::ConnectedReplica> {
    let origin = dialog_repository::contact(Seed::new(1396).signer("origin").await?.did());
    origin.clone().add_address(address).name(name).perform(env).await?;
    Ok(origin.connect().repository(subject).open().perform(env).await?)
}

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
fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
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
        "deduce": [{ "attribute": { "the": rule.head, "as": "entity:", "cardinality": "many" }, "of": var("a"), "is": var("z") }],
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
    let form = rng.below(3);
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

fn change(changes: &mut Changes, the: &str, (of, is): &Pair, add: bool) -> Result<()> {
    let is = if textual(the) { Value::String(is.clone()) } else { Value::Entity(is.parse()?) };
    match add { true => changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many), false => changes.dissociate(the.parse()?, of.parse()?, is) }
    Ok(())
}
fn draw(rng: &mut Rng, things: usize) -> (&'static str, Pair) {
    let the = match rng.below(12) { 0..=3 => "g/link0", 4..=6 => "g/link1", 7..=8 => "g/kind", 9..=10 => "g/text", _ => "d/p" };
    let of = thing(rng.below(things));
    (the, (of, if the == "g/kind" { kind(rng.below(3)) } else if the == "g/text" { format!("text{}", rng.below(4)) } else { thing(rng.below(things)) }))
}
fn pairs(rows: &[ConceptConclusion]) -> Vec<Pair> {
    rows.iter().map(|row| (row.entity().to_string(), match row.source().value_of("v") { Some(Value::Entity(is)) => is.to_string(), other => format!("{other:?}") })).collect()
}

async fn random(seed: u64) -> Result<()> {
    let mut rng = Rng(seed.wrapping_mul(7919) + 5);
    let big = std::env::var("ZBIG").is_ok();
    let things = if big { rng.pick(&[300, 800, 2000]) } else { rng.pick(&[4, 8, 14, 40]) };
    let rules = program(&mut rng);
    let (session, peer) = test_session_with_peer().await;
    let repo = peer.space(dialog_peer::helpers::unique_name("rec")).open().perform(&session).await?;
    let branch = repo.branch("main").open().perform(&session).await?;
    let mut world = World::new();
    let mut changes = Changes::new();
    for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
    for _ in 0..things * if big { rng.pick(&[1, 2]) } else { rng.pick(&[2, 4, 6]) } { let (the, pair) = draw(&mut rng, things); change(&mut changes, the, &pair, true)?; world.entry(the).or_default().insert(pair); }
    if rng.one_in(2) { for at in 0..1500 { changes.associate("b/fill".parse()?, thing(at).parse()?, Value::String(format!("{at:0>80}")), Cardinality::Many); } }
    let mut first = changes.clone();
    branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
    let mut live = Vec::new();
    for the in ["d/p", "d/q"] { for off in [true, false] { live.push((the, off, branch.subscribe(every(the, None, None)?), BTreeSet::new())); } }
    let mut wrong = 0; let mut rows = 0;
    if std::env::var("ZTRIPS").is_ok() { for rule in &rules { println!("ZR-RULE {seed} {rule:?}"); } }
    for turn in 0..if std::env::var("ZTRIPS").is_ok() { 0 } else { 6 } {
        if turn > 0 {
            let mut changes = Changes::new();
            for _ in 0..rng.pick(&[1, 1, 2, 5]) {
                let held: Vec<(&'static str, Pair)> = world.iter().flat_map(|(the, held)| held.iter().map(move |pair| (*the, pair.clone()))).collect();
                if rng.one_in(2) && !held.is_empty() { let (the, pair) = held[rng.below(held.len())].clone(); change(&mut changes, the, &pair, false)?; world.get_mut(the).expect("held").remove(&pair); }
                else { let (the, pair) = draw(&mut rng, things); change(&mut changes, the, &pair, true)?; world.entry(the).or_default().insert(pair); }
            }
            branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
        }
        let whole = fixpoint(&world, &rules);
        for (the, off, live, held) in &mut live {
            let expected = whole.get(*the).cloned().unwrap_or_default();
            rows = rows.max(expected.len());
            ZB_OFF.store(*off, Ordering::SeqCst);
            if let Some(delta) = live.poll(&session).await? {
                for gone in pairs(&delta.retracted) { held.remove(&gone); }
                held.extend(pairs(&delta.asserted));
            }
            if *held != expected { wrong += 1; println!("ZR-WRONG {seed} live off={off} turn {turn} {the}: {} for {}", held.len(), expected.len()); }
            let (of, is) = (rng.below(things), rng.below(things));
            for (what, query, kept) in [("all", every(the, None, None)?, None), ("of", every(the, Some(of), None)?, Some((true, thing(of)))), ("is", every(the, None, Some(is))?, Some((false, thing(is))))] {
                let source = branch.query();
                let found = source.select(query).perform(&session).try_vec().await?;
                let count = found.len();
                let mut found: BTreeSet<Pair> = found.iter().map(|row| (row.entity().to_string(), match row.source().value_of("v") { Some(Value::Entity(it)) => it.to_string(), _ => thing(is) })).collect();
                let expected: BTreeSet<Pair> = expected.iter().filter(|(a, b)| kept.as_ref().is_none_or(|(first, it)| if *first { a == it } else { b == it })).cloned().collect();
                if found != expected || count != expected.len() { wrong += 1; println!("ZR-WRONG {seed} {what} off={off} turn {turn} {the}: {count} for {}", expected.len()); }
                found.clear();
            }
        }
    }
    ZB_OFF.store(false, Ordering::SeqCst);
    println!("ZR {seed} things={things} rules={} rows={rows} wrong={wrong} kept={}", rules.len(), ZB_NEARS.load(Ordering::SeqCst));
    if wrong > 0 { for rule in &rules { println!("ZR-RULE {rule:?}"); } }
    if std::env::var("ZNOTRIPS").is_ok() { return Ok(()); }
    let up = Upstream::of(first.clone()).await?;
    let seen = |the: &str| json!({ "with": { "v": { "the": the, "as": "entity:", "cardinality": "many" } } });
    let effect: InductiveRule = serde_json::from_value(json!({
        "assert!": seen("log/seen"),
        "when": [{ "assert": seen("d/p"), "where": { "this": var("this"), "v": var("v") } }],
        "unless": [{ "assert": seen("log/seen"), "where": { "this": var("this"), "v": var("v") } }]
    }))?;
    effect.assert(&mut first);
    let saves = Upstream::of(first).await?;
    for ahead in [true, false] {
        for op in ["all", "of", "is", "poll", "save"] { for order in [Order::Together, Order::Alone] {
            let mut line = Vec::new();
            for off in [true, false] {
                let (env, branch) = if op == "save" { &saves } else { &up }.cold(ahead).await?;
                ZB_OFF.store(off, Ordering::SeqCst);
                if std::env::var("ZPLAN").is_ok() { println!("ZP == {op} ahead={ahead} {order:?} off={off}"); }
                let trips = match op {
                    "poll" => { let mut live = branch.subscribe(every("d/p", None, None)?); let (done, trips) = env.rounds(order, live.poll(&env)).await; done?; trips }
                    "save" => { let mut changes = Changes::new(); change(&mut changes, "g/link0", &(thing(1), thing(2)), true)?; change(&mut changes, "g/link1", &(thing(2), thing(3)), true)?; let (done, trips) = env.rounds(order, branch.transaction().integrate(changes).commit().publish().perform(&env)).await; done?; trips }
                    _ => { let query = every("d/p", (op == "of").then_some(1), (op == "is").then_some(1))?; let source = branch.query(); let (done, trips) = env.rounds(order, source.select(query).perform(&env).try_vec()).await; done?; trips }
                };
                ZB_OFF.store(false, Ordering::SeqCst);
                line.push(format!("{} {} {trips:?}", trips.len(), trips.iter().sum::<usize>()));
            }
            println!("ZT {seed} {} {op} {order:?} things={things} | {}", if ahead { "ahead" } else { "demand" }, line.join(" | "));
        } }
    }
    Ok(())
}

fn at(name: &str, or: u64) -> u64 { std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or) }

#[tokio::test(flavor = "multi_thread")]
async fn zz_random() -> Result<()> { ZB_LOW.store(at("ZLOW", 0) > 0, Ordering::SeqCst);
    for seed in at("ZFROM", 0)..at("ZTO", 20) { if let Err(error) = random(seed).await { println!("ZR-ERR {seed} {error:#}"); } }
    Ok(())
}

/// The recursions the time is taken of, by name.
fn shapes(concept: bool) -> Vec<(&'static str, Vec<Rule>)> {
    let c = |the, of, is| Cond { the, of, is, concept };
    let v = Is::Var;
    let rule = |head, when| Rule { head, when, unless: vec![] };
    vec![
        ("issue", vec![rule("d/p", vec![c("g/text", "a", Is::Blank), c("g/link1", "a", v("z")), c("g/link0", "z", Is::Blank)]), rule("d/p", vec![c("g/kind", "a", Is::Text(1)), c("g/link1", "a", v("z")), c("g/link0", "a", v("z")), c("d/p", "z", Is::Blank)])]),
        ("i-first", vec![rule("d/p", vec![c("g/text", "a", Is::Blank), c("g/link1", "a", v("z")), c("g/link0", "z", Is::Blank)])]),
        ("i-flat", vec![rule("d/p", vec![c("g/text", "a", Is::Blank), c("g/link1", "a", v("z"))])]),
        ("i-second", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), rule("d/p", vec![c("g/kind", "a", Is::Text(1)), c("g/link1", "a", v("z")), c("g/link0", "a", v("z")), c("d/p", "z", Is::Blank)])]),
        ("i-norest", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), rule("d/p", vec![c("g/kind", "a", Is::Text(1)), c("g/link1", "a", v("z")), c("d/p", "z", Is::Blank)])]),
        ("i-nokind", vec![rule("d/p", vec![c("g/text", "a", Is::Blank), c("g/link1", "a", v("z")), c("g/link0", "z", Is::Blank)]), rule("d/p", vec![c("g/link1", "a", v("z")), c("g/link0", "a", v("z")), c("d/p", "z", Is::Blank)])]),
        ("through", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), rule("d/p", vec![c("g/link1", "a", v("y")), c("g/kind", "a", Is::Text(1)), c("d/p", "y", v("z"))])]),
        ("right", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("g/up", "a", v("y")), c("d/p", "y", v("z"))])]),
        ("left", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("g/up", "y", v("z")), c("g/kind", "z", Is::Text(1))])]),
        ("hub", vec![rule("d/p", vec![c("g/link0", "a", v("z"))]), rule("d/p", vec![c("g/link0", "a", Is::Thing(0)), c("g/link0", "a", v("z")), c("g/link0", "a", v("y")), c("g/text", "a", Is::Blank), c("d/p", "y", v("z"))])]),
        ("hubone", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), rule("d/p", vec![c("g/link0", "a", Is::Thing(0)), c("g/link1", "a", v("y")), c("d/p", "y", v("z"))])]),
        ("rare", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("g/up", "a", v("y")), c("g/kind", "a", Is::Text(7)), c("d/p", "y", v("z"))])]),
        ("rarefar", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("g/up", "y", v("z")), c("g/kind", "z", Is::Text(7))])]),
        ("fan", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("g/kind", "a", Is::Text(8)), c("g/fan", "a", v("y")), c("d/p", "y", v("z"))])]),
        ("both", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("d/p", "y", v("z"))])]),
        ("mutual", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), rule("d/q", vec![c("g/kind", "a", Is::Text(1)), c("g/link0", "a", v("y")), c("d/p", "y", v("z"))]), rule("d/p", vec![c("g/kind", "a", Is::Text(2)), c("g/link1", "a", v("y")), c("d/q", "y", v("z"))])]),
        ("unless", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), Rule { head: "d/p", when: vec![c("g/link1", "a", v("y")), c("g/kind", "a", Is::Text(1)), c("d/p", "y", v("z"))], unless: vec![c("g/kind", "z", Is::Text(3))] }]),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn zz_time() -> Result<()> {
    let sizes = std::env::var("ZSIZES").unwrap_or("300,1000".into());
    let only = std::env::var("ZONLY").unwrap_or_default();
    for size in sizes.split(',') { let size: usize = size.parse()?;
        for concept in [false, true] { for (name, rules) in shapes(concept) {
            if !only.is_empty() && !only.split(',').any(|it| it == name) { continue }
            let mut rng = Rng(11);
            let (session, peer) = test_session_with_peer().await;
            let repo = peer.space(dialog_peer::helpers::unique_name("rec")).open().perform(&session).await?;
            let branch = repo.branch("main").open().perform(&session).await?;
            let mut changes = Changes::new();
            for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
            for one in 0..size {
                let up = one / 2;
                for (the, is) in [("g/kind", kind(if one % (size / 5).max(1) == 1 { 7 } else { rng.below(5) })), ("g/text", format!("text {one}")), ("g/link0", thing(rng.below(size))), ("g/link1", thing(rng.below(size))), ("g/up", thing(up))] {
                    if the == "g/up" && one == 0 { continue }
                    change(&mut changes, the, &(thing(one), is), true)?;
                }
            }
            for one in 0..size { change(&mut changes, "g/fan", &(thing(size), thing(one)), true)?; } change(&mut changes, "g/kind", &(thing(size), kind(8)), true)?;
            if let Ok(fill) = std::env::var("ZFILL") { let fill: usize = fill.parse()?; for at in 0..size { for n in 0..fill { changes.associate("b/fill".parse()?, thing(at).parse()?, Value::String(format!("{at:0>40}-{n:0>40}")), Cardinality::Many); } } }
            branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
            let mut line = Vec::new();
            for off in [true, false] {
                if off && std::env::var("ZNEW").is_ok() { continue }
                ZB_OFF.store(off, Ordering::SeqCst);
                let mut times = Vec::new(); let mut count = 0;
                for _ in 0..at("ZREPS", 1) { let began = Instant::now(); let source = branch.query(); count = source.select(every("d/p", None, None)?).perform(&session).try_vec().await?.len(); times.push(began.elapsed().as_millis()); }
                let mut live = branch.subscribe(every("d/p", None, None)?);
                let began = Instant::now(); let first = live.poll(&session).await?.map_or(0, |it| it.asserted.len()); let poll = began.elapsed().as_millis();
                ensure!(first == count, "{name}: {first} live, {count} asked");
                let mut changes = Changes::new(); change(&mut changes, "g/link1", &(thing(1), thing(7)), true)?; change(&mut changes, "g/up", &(thing(1), thing(7)), true)?;
                branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
                let began = Instant::now(); live.poll(&session).await?; let later = began.elapsed().as_millis();
                let mut changes = Changes::new(); change(&mut changes, "g/link1", &(thing(1), thing(7)), false)?; change(&mut changes, "g/up", &(thing(1), thing(7)), false)?;
                branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
                ZB_OFF.store(false, Ordering::SeqCst);
                line.push(format!("{} rows={count} asked={times:?} poll={poll} later={later}", if off { "off" } else { "on" }));
            }
            println!("ZM {size} {} {name} | {}", if concept { "concept" } else { "attribute" }, line.join(" | "));
        } }
    }
    Ok(())
}
#[allow(dead_code)]
fn _unused(_: Entity) {}

#[tokio::test(flavor = "multi_thread")]
async fn zz_trips() -> Result<()> {
    let sizes = std::env::var("ZSIZES").unwrap_or("30,300".into());
    let only = std::env::var("ZONLY").unwrap_or_default();
    for size in sizes.split(',') { let size: usize = size.parse()?;
        for concept in [false, true] { for (name, rules) in shapes(concept) {
            if !only.is_empty() && !only.split(',').any(|it| it == name) { continue }
            let mut rng = Rng(11);
            let (session, peer) = test_session_with_peer().await;
            let repo = peer.space(dialog_peer::helpers::unique_name("rec")).open().perform(&session).await?;
            let branch = repo.branch("main").open().perform(&session).await?;
            let mut changes = Changes::new();
            for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
            for one in 0..size {
                let hub = if rng.below(5) == 0 { 0 } else { rng.below(size) };
                for (the, is) in [("g/kind", kind(if one % (size / 5).max(1) == 1 { 7 } else { rng.below(5) })), ("g/text", format!("text {one}")), ("g/link0", thing(hub)), ("g/link1", thing(rng.below(size))), ("g/up", thing(one / 2))] {
                    if the == "g/up" && one == 0 { continue }
                    change(&mut changes, the, &(thing(one), is), true)?;
                }
            }
            for one in 0..size { change(&mut changes, "g/fan", &(thing(size), thing(one)), true)?; } change(&mut changes, "g/kind", &(thing(size), kind(8)), true)?;
            if let Ok(fill) = std::env::var("ZFILL") { let fill: usize = fill.parse()?; for at in 0..size { for n in 0..fill { changes.associate("b/fill".parse()?, thing(at).parse()?, Value::String(format!("{at:0>40}-{n:0>40}")), Cardinality::Many); } } }
            let up = Upstream::of(changes).await?; let _ = &branch;
            for ahead in [true, false] {
                let mut line = Vec::new();
                for off in [true, false] {
                    let (env, branch) = up.cold(ahead).await?;
                    ZB_OFF.store(off, Ordering::SeqCst);
                    let source = branch.query();
                    let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", at_opt("ZOF"), at_opt("ZIS"))?).perform(&env).try_vec()).await;
                    let rows = done?.len(); let began = Instant::now(); let again = branch.query(); again.select(every("d/p", None, None)?).perform(&env).try_vec().await?; let warm = began.elapsed().as_millis();
                    line.push(format!("{} rows={rows} trips={} blocks={} warm={warm}ms", if off { "off" } else { "on" }, trips.len(), trips.iter().sum::<usize>()));
                }
                println!("ZC {size} {} {name} {} | {}", if concept { "concept" } else { "attribute" }, if ahead { "ahead" } else { "demand" }, line.join(" | "));
            }
            ZB_OFF.store(false, Ordering::SeqCst);
        } }
    }
    Ok(())
}

fn at_opt(name: &str) -> Option<usize> { std::env::var(name).ok().and_then(|it| it.parse().ok()) }

/// Facts in three layers, of which one holds what another does too: each program live and asked, with rows kept and without.
#[tokio::test(flavor = "multi_thread")]
async fn zz_layers() -> Result<()> { ZB_LOW.store(at("ZLOW", 0) > 0, Ordering::SeqCst);
    for seed in at("ZFROM", 0)..at("ZTO", 20) { layered(seed).await?; }
    Ok(())
}
async fn layered(seed: u64) -> Result<()> {
    use dialog_repository::{LayerDeclaration, LayerType};
    let mut rng = Rng(seed.wrapping_mul(7919) + 77);
    let things = rng.pick(&[4, 8, 14, 40]);
    let rules = program(&mut rng);
    let (session, peer) = test_session_with_peer().await;
    let repo = peer.space(dialog_peer::helpers::unique_name("lay")).open().perform(&session).await?;
    let mut branch = repo.branch("main").open().perform(&session).await?;
    let layers: Vec<Entity> = vec!["memory:".parse()?, "memory:one".parse()?, "memory:two".parse()?];
    let mut declared = branch.transaction();
    for layer in &layers[1..] { declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch)); }
    let mut changes = Changes::new();
    for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
    declared.integrate(changes).commit().publish().perform(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    let mut worlds: Vec<World> = vec![World::new(), World::new(), World::new()];
    let mut live = Vec::new();
    for the in ["d/p", "d/q"] { for off in [true, false] { live.push((the, off, stack.subscribe(every(the, None, None)?), BTreeSet::new())); } }
    let (mut wrong, mut apart, mut rows) = (0, 0, 0);
    for turn in 0..5 {
        let mut each: Vec<Changes> = vec![Changes::new(), Changes::new(), Changes::new()];
        for _ in 0..if turn == 0 { things * rng.pick(&[2, 4, 6]) } else { rng.pick(&[1, 2, 5]) } {
            let layer = rng.below(3);
            let held: Vec<(&'static str, Pair)> = worlds[layer].iter().flat_map(|(the, held)| held.iter().map(move |pair| (*the, pair.clone()))).collect();
            if turn > 0 && rng.one_in(2) && !held.is_empty() { let (the, pair) = held[rng.below(held.len())].clone(); change(&mut each[layer], the, &pair, false)?; worlds[layer].get_mut(the).expect("held").remove(&pair); }
            else { let (the, pair) = draw(&mut rng, things); change(&mut each[layer], the, &pair, true)?; worlds[layer].entry(the).or_default().insert(pair); }
        }
        let mut written = stack.transaction();
        for (layer, changes) in layers.iter().zip(each) { written = written.assert(changes.at(layer.clone())); }
        written.commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;
        let mut whole = World::new();
        for world in &worlds { for (the, held) in world { whole.entry(the).or_default().extend(held.iter().cloned()); } }
        let whole = fixpoint(&whole, &rules);
        let mut seen: BTreeMap<&str, BTreeSet<Pair>> = BTreeMap::new();
        for (the, off, live, held) in &mut live {
            let expected = whole.get(*the).cloned().unwrap_or_default();
            rows = rows.max(expected.len());
            ZB_OFF.store(*off, Ordering::SeqCst);
            stack.settle(&session).await?; for delta in live.poll() {
                for gone in pairs(&delta.retracted) { held.remove(&gone); }
                held.extend(pairs(&delta.asserted));
            }
            let asked: BTreeSet<Pair> = pairs(&stack.query().select(every(the, None, None)?).perform(&session).try_vec().await?).into_iter().collect();
            if *off { seen.insert(the, asked.clone()); } else if seen[the] != asked { apart += 1; println!("ZL-APART {seed} turn {turn} {the}"); }
            if *held != asked || asked != expected { wrong += 1; println!("ZL-WRONG {seed} off={off} turn {turn} {the}: live {} asked {} for {}", held.len(), asked.len(), expected.len()); }
        }
    }
    ZB_OFF.store(false, Ordering::SeqCst);
    println!("ZL {seed} things={things} rows={rows} wrong={wrong} apart={apart}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn zz_hubs() -> Result<()> {
    let sizes = std::env::var("ZSIZES").unwrap_or("0".into());
    let only = std::env::var("ZONLY").unwrap_or_default();
    for size in sizes.split(',') { let size: usize = size.parse()?;
        for concept in [false, true] { let table = std::env::var("ZHUBS").unwrap_or("3000/40/100,3000/5/3000,3000/300/60".into()); for name in table.split(',') { let part: Vec<usize> = name.split('/').map(|it| it.parse().unwrap()).collect(); let (size, hubs, begins) = (part[0], part[1], part[2]); let mode = part.get(3).copied().unwrap_or(0); let c = |the, of, is| Cond { the, of, is, concept }; let v = Is::Var; let rules = vec![Rule { head: "d/p", when: vec![c("g/up", "a", v("z"))], unless: vec![] }, Rule { head: "d/p", when: vec![c("d/p", "a", v("y")), if mode == 2 || mode == 4 { c("g/link0", "z", v("y")) } else { c("g/link0", "y", v("z")) }, c("g/kind", "z", Is::Text(1))], unless: vec![] }];
            let _ = &only; let mut rules = rules;
            // Another rule that reads the same kind: of the same relation, of one it reads, or both.
            let second = at("ZSECOND", 0);
            let whole = |head| Rule { head, when: vec![c("g/kind", "a", Is::Text(1)), c("g/link0", "a", v("z"))], unless: vec![] };
            let onto = |head| Rule { head, when: vec![c("g/kind", "z", Is::Text(1)), c("g/link0", "a", v("z"))], unless: vec![] };
            if second & 1 > 0 { rules.push(whole("d/p")); }
            if second & 2 > 0 { rules.push(whole("d/q")); rules.push(Rule { head: "d/p", when: vec![c("d/q", "a", v("z"))], unless: vec![] }); }
            if second & 4 > 0 { rules.push(onto("d/p")); }
            for store in at("ZSTORE", 11)..at("ZSTORES", at("ZSTORE", 11) + 1) { let rules = rules.clone(); let mut rng = Rng(store);
            let (session, peer) = test_session_with_peer().await;
            let repo = peer.space(dialog_peer::helpers::unique_name("rec")).open().perform(&session).await?;
            let branch = repo.branch("main").open().perform(&session).await?;
            let mut changes = Changes::new();
            for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
            for one in 0..size {
                if mode == 0 { change(&mut changes, "g/link0", &(thing(one), thing(size + rng.below(hubs))), true)?; }
                // One thing that the rows reach links to all; and hubs of the kind that each link to many.
                if mode == 1 { change(&mut changes, "g/link0", &(thing(size + hubs), thing(one)), true)?; if one % (size / hubs) == 1 { change(&mut changes, "g/kind", &(thing(one), kind(1)), true)?; } if one < begins { change(&mut changes, "g/up", &(thing(one), thing(size + hubs)), true)?; } continue; }
                if mode == 2 { change(&mut changes, "g/link0", &(thing(size + rng.below(hubs)), thing(one)), true)?; }
                if mode == 3 { change(&mut changes, "g/link0", &(thing(one), thing(rng.below(size))), true)?; }
                if mode == 4 { change(&mut changes, "g/link0", &(thing(rng.below(size)), thing(one)), true)?; }
                if one < begins { change(&mut changes, "g/up", &(thing(one), thing(rng.below(size))), true)?; }
            }
            for hub in 0..hubs { let of = if mode > 2 { hub * (size / hubs) } else { size + hub }; change(&mut changes, "g/kind", &(thing(of), kind(1)), true)?; }
            if let Ok(fill) = std::env::var("ZFILL") { let fill: usize = fill.parse()?; for at in 0..size { for n in 0..fill { changes.associate("b/fill".parse()?, thing(at).parse()?, Value::String(format!("{at:0>40}-{n:0>40}")), Cardinality::Many); } } }
            let up = Upstream::of(changes).await?; let _ = &branch;
            for ahead in [true, false] {
                let mut line = Vec::new();
                for how in ["off", "rounds", "on", "keeps"] { let off = how == "off" || how == "rounds"; ZB_FAR.store(how == "off" || how == "keeps", Ordering::SeqCst);
                    let (env, branch) = up.cold(ahead).await?;
                    hold(&env, &branch, store, at("ZPART", 0) as usize, size, begins).await?; env.reset(); ZB_OFF.store(off, Ordering::SeqCst); let nears = ZB_NEARS.load(Ordering::SeqCst);
                    let source = branch.query();
                    let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", at_opt("ZOF"), at_opt("ZIS"))?).perform(&env).try_vec()).await;
                    let rows = done?.len(); let next = { let asked = branch.query(); let (done, next) = env.rounds(Order::Together, asked.select(kinds(None, Some(1))?).perform(&env).try_vec()).await; done?; next }; let nears = ZB_NEARS.load(Ordering::SeqCst) - nears; let began = Instant::now(); let again = branch.query(); again.select(every("d/p", None, None)?).perform(&env).try_vec().await?; let warm = began.elapsed().as_millis();
                    line.push(format!("{how} rows={rows} near={nears} trips={} blocks={} warm={warm}ms next={}/{}", trips.len(), trips.iter().sum::<usize>(), next.len(), next.iter().sum::<usize>()));
                }
                println!("ZC {store} {} {name} {} | {}", if concept { "concept" } else { "attribute" }, if ahead { "ahead" } else { "demand" }, line.join(" | "));
            }
            ZB_OFF.store(false, Ordering::SeqCst); ZB_FAR.store(false, Ordering::SeqCst);
        } } }
    }
    Ok(())
}

/// Reads by which a replica comes to hold a part of the index.
async fn hold(env: &Counting<Vol>, branch: &dialog_repository::Branch, seed: u64, part: usize, size: usize, begins: usize) -> Result<()> {
    let mut rng = Rng(seed * 31 + 7);
    let only = at_opt("ZPKIND");
    for _ in 0..part {
        let near = rng.below(begins.max(1)); let any = rng.below(size); let of = if rng.one_in(2) { near } else { any };
        let source = branch.query();
        let query = match only.unwrap_or_else(|| rng.below(6)) {
            0 => every("g/link0", Some(of), None)?, 1 => every("g/link0", None, Some(of))?, 2 => every("g/up", Some(near), None)?,
            3 => kinds(Some(of), None)?, 4 if rng.one_in(4) => kinds(None, Some(1))?, _ => kinds(Some(of), None)?,
        };
        source.select(query).perform(env).try_vec().await?;
    }
    Ok(())
}
fn kinds(of: Option<usize>, is: Option<usize>) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({ "with": { "v": { "the": "g/kind", "as": "text:", "cardinality": "many" } } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), match of { Some(at) => Term::Constant(Value::Entity(thing(at).parse()?)), None => Term::var("this") });
    terms.insert("v".into(), match is { Some(at) => Term::Constant(Value::String(kind(at))), None => Term::var("v") });
    Ok(ConceptQuery { predicate, terms })
}
/// Random programs, cold, with a part of the index held.
#[tokio::test(flavor = "multi_thread")]
async fn zz_part() -> Result<()> {
    for seed in at("ZFROM", 0)..at("ZTO", 20) {
        let mut rng = Rng(seed.wrapping_mul(7919) + 5);
        let things = rng.pick(&[300, 800, 2000]);
        let rules = program(&mut rng);
        let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
        for _ in 0..things * rng.pick(&[1, 2]) { let (the, pair) = draw(&mut rng, things); change(&mut changes, the, &pair, true)?; }
        let up = Upstream::of(changes).await?;
        for part in [3, 12] { for ahead in [true, false] { for op in ["all", "of"] {
            let mut line = Vec::new();
            for how in ["off", "rounds", "on", "keeps"] {
                ZB_FAR.store(how == "off" || how == "keeps", Ordering::SeqCst); ZB_OFF.store(how == "off" || how == "rounds", Ordering::SeqCst);
                let (env, branch) = up.cold(ahead).await?;
                hold(&env, &branch, seed + part, part as usize, things, 40).await?; env.reset();
                let nears = ZB_NEARS.load(Ordering::SeqCst);
                let source = branch.query();
                let (done, trips) = env.rounds(Order::Alone, source.select(every("d/p", (op == "of").then_some(1), None)?).perform(&env).try_vec()).await;
                line.push(format!("{how} rows={} near={} trips={} blocks={}", done?.len(), ZB_NEARS.load(Ordering::SeqCst) - nears, trips.len(), trips.iter().sum::<usize>()));
            }
            println!("ZC {seed} part={part} {} {op} | {}", if ahead { "ahead" } else { "demand" }, line.join(" | "));
        } } }
    }
    Ok(())
}

/// Random programs with many rows to start from, cold: the first answer whole, and a live query's first and next. The rows start from what is stored for `d/p`.
#[tokio::test(flavor = "multi_thread")]
async fn zz_starts() -> Result<()> {
    for seed in at("ZFROM", 0)..at("ZTO", 20) { for starts in [100usize, 300] {
        let mut rng = Rng(seed.wrapping_mul(7919) + 5);
        let things = rng.pick(&[600, 2000, 6000]);
        let mut rules = program(&mut rng);
        // Every second program: through a kind, with a premise between it and the tie or none.
        if rng.one_in(2) {
            let concept = false; let c = |the, of, is| Cond { the, of, is, concept }; let v = Is::Var;
            let mut when = vec![c("d/p", "a", v("y")), c("g/kind", "z", Is::Text(1))];
            match rng.below(4) {
                0 => when.push(c("g/link0", "z", v("y"))),
                1 => when.push(c("g/link0", "y", v("z"))),
                2 => { when.push(c("g/link1", "w", v("z"))); when.push(c("g/link0", "w", v("y"))); }
                _ => { when.push(c("g/link1", "z", v("w"))); when.push(c("g/link0", "w", v("y"))); }
            }
            rules.push(Rule { head: "d/p", when, unless: vec![] });
        }
        if std::env::var("ZRULES").is_ok() { println!("ZR-THINGS {seed} {things}"); for rule in &rules { println!("ZR-RULE {seed} {} :- {}{}", rule.head, rule.when.iter().map(|it| format!("{}({}, {:?}){}", it.the, it.of, it.is, if it.concept { "c" } else { "" })).collect::<Vec<_>>().join(", "), if rule.unless.is_empty() { String::new() } else { format!(" unless {:?}", rule.unless) }); } if at("ZRULES", 1) == 2 { break } }
        let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
        for _ in 0..things * rng.pick(&[1, 2]) { let (the, pair) = draw(&mut rng, things); if the != "d/p" && (the != "g/kind" || rng.one_in(3)) { change(&mut changes, the, &pair, true)?; } }
        for _ in 0..starts { change(&mut changes, "d/p", &(thing(rng.below(things)), thing(rng.below(things))), true)?; }
        let (one, two) = ((thing(rng.below(things)), thing(rng.below(things))), (thing(rng.below(things)), thing(rng.below(things))));
        let up = Upstream::of(changes).await?;
        for part in [0u64, 12] { for ahead in [true, false] {
            let (mut first, mut live, mut later) = (Vec::new(), Vec::new(), Vec::new());
            for how in ["off", "rounds", "on", "keeps"] {
                let set = || { ZB_FAR.store(how == "off" || how == "keeps", Ordering::SeqCst); ZB_OFF.store(how == "off" || how == "rounds", Ordering::SeqCst); };
                let shown = |rows: usize, near: usize, trips: &[usize]| format!("{how} rows={rows} near={near} trips={} blocks={}", trips.len(), trips.iter().sum::<usize>());
                let (env, branch) = up.cold(ahead).await?; set();
                hold(&env, &branch, seed + part, part as usize, things, 40).await?; env.reset(); let nears = ZB_NEARS.load(Ordering::SeqCst);
                let source = branch.query(); let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", None, None)?).perform(&env).try_vec()).await;
                first.push(shown(done?.len(), ZB_NEARS.load(Ordering::SeqCst) - nears, &trips));
                let (env, branch) = up.cold(ahead).await?; hold(&env, &branch, seed + part, part as usize, things, 40).await?; env.reset();
                let mut query = branch.subscribe(every("d/p", None, None)?); let (done, trips) = env.rounds(Order::Together, query.poll(&env)).await;
                live.push(shown(done?.map_or(0, |it| it.asserted.len()), 0, &trips));
                let mut more = Changes::new(); change(&mut more, "d/p", &one, true)?; change(&mut more, "g/link0", &two, true)?;
                branch.transaction().integrate(more).commit().publish().perform(&env).await?; env.reset();
                let (done, trips) = env.rounds(Order::Together, query.poll(&env)).await;
                later.push(shown(done?.map_or(0, |it| it.asserted.len()), 0, &trips));
            }
            ZB_FAR.store(false, Ordering::SeqCst); ZB_OFF.store(false, Ordering::SeqCst);
            for (op, line) in [("first", first), ("live", live), ("later", later)] { println!("ZC {seed} starts={starts} part={part} {} {op} | {}", if ahead { "ahead" } else { "demand" }, line.join(" | ")); }
        } }
    } }
    Ok(())
}

/// Random programs with many rows to start from, cold: the first answer whole, and a live query's first and next. The rows start from what is stored for `d/p`.
#[tokio::test(flavor = "multi_thread")]
async fn zz_dist() -> Result<()> {
    for seed in at("ZFROM", 0)..at("ZTO", 20) { for starts in [at("ZSTARTS", 100) as usize] {
        let mut rng = Rng(seed.wrapping_mul(7919) + 5);
        let things = rng.pick(&[600, 2000, 6000]);
        let mut rules = program(&mut rng);
        // Every second program: through a kind, with a premise between it and the tie or none.
        if rng.one_in(2) {
            let concept = false; let c = |the, of, is| Cond { the, of, is, concept }; let v = Is::Var;
            let mut when = vec![c("d/p", "a", v("y")), c("g/kind", "z", Is::Text(1))];
            match rng.below(4) {
                0 => when.push(c("g/link0", "z", v("y"))),
                1 => when.push(c("g/link0", "y", v("z"))),
                2 => { when.push(c("g/link1", "w", v("z"))); when.push(c("g/link0", "w", v("y"))); }
                _ => { when.push(c("g/link1", "z", v("w"))); when.push(c("g/link0", "w", v("y"))); }
            }
            rules.push(Rule { head: "d/p", when, unless: vec![] });
        }
        if std::env::var("ZRULES").is_ok() { println!("ZR-THINGS {seed} {things}"); for rule in &rules { println!("ZR-RULE {seed} {} :- {}{}", rule.head, rule.when.iter().map(|it| format!("{}({}, {:?}){}", it.the, it.of, it.is, if it.concept { "c" } else { "" })).collect::<Vec<_>>().join(", "), if rule.unless.is_empty() { String::new() } else { format!(" unless {:?}", rule.unless) }); } if at("ZRULES", 1) == 2 { break } }
        let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
        for _ in 0..things * rng.pick(&[1, 2]) { let (the, pair) = draw(&mut rng, things); if the != "d/p" && (the != "g/kind" || rng.one_in(3)) { change(&mut changes, the, &pair, true)?; } }
        for _ in 0..starts { change(&mut changes, "d/p", &(thing(rng.below(things)), thing(rng.below(things))), true)?; }
        let (one, two) = ((thing(rng.below(things)), thing(rng.below(things))), (thing(rng.below(things)), thing(rng.below(things))));
        let up = Upstream::of(changes).await?;
        for part in [at("ZPART", 0)] { for ahead in [at("ZAHEAD", 0) == 1] {
            let (mut first, mut live, mut later) = (Vec::new(), Vec::new(), Vec::new());
            for how in ["rounds", "on"].into_iter().cycle().take(2 * at("ZREP", 20) as usize) {
                let set = || { ZB_FAR.store(how == "off" || how == "keeps", Ordering::SeqCst); ZB_OFF.store(how == "off" || how == "rounds", Ordering::SeqCst); };
                let shown = |rows: usize, near: usize, trips: &[usize]| format!("{how} rows={rows} near={near} trips={} blocks={}", trips.len(), trips.iter().sum::<usize>());
                let (env, branch) = up.cold(ahead).await?; set();
                hold(&env, &branch, seed + part, part as usize, things, 40).await?; env.reset(); let nears = ZB_NEARS.load(Ordering::SeqCst);
                let source = branch.query(); let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", None, None)?).perform(&env).try_vec()).await;
                first.push(shown(done?.len(), ZB_NEARS.load(Ordering::SeqCst) - nears, &trips));
                let (env, branch) = up.cold(ahead).await?; hold(&env, &branch, seed + part, part as usize, things, 40).await?; env.reset();
                let mut query = branch.subscribe(every("d/p", None, None)?); let (done, trips) = env.rounds(Order::Together, query.poll(&env)).await;
                live.push(shown(done?.map_or(0, |it| it.asserted.len()), 0, &trips));
let _ = (&one, &two, &mut later);
            }
            ZB_FAR.store(false, Ordering::SeqCst); ZB_OFF.store(false, Ordering::SeqCst);
            for (op, line) in [("first", first), ("live", live), ("later", later)] { println!("ZC {seed} starts={starts} part={part} {} {op} | {}", if ahead { "ahead" } else { "demand" }, line.join(" | ")); }
        } }
    } }
    Ok(())
}
