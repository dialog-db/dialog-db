//! Scratch: random recursions against a plain fixpoint worked out here, live over commits and cold, and the time of large ones.
#![cfg(not(target_arch = "wasm32"))]
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::{Context as _, Result, ensure};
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
use dialog_capability::Provider;
use dialog_corpus::{Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::{ConceptQuery, ZB_OFF, ZB_WAYS};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{InductiveRule, Parameters, Term};
use dialog_repository::{HeldCaches, RepositoryExt as _};
use dialog_repository::helpers::{Counting, Order};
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
    branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
    let mut live = Vec::new();
    for the in ["d/p", "d/q"] { for off in [true, false] { live.push((the, off, branch.subscribe(every(the, None, None)?), BTreeSet::new())); } }
    let mut wrong = 0; let mut rows = 0;
    for turn in 0..if big { 0 } else { 6 } {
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
    println!("ZW {seed} {:?}", ways()); println!("ZR {seed} things={things} rules={} rows={rows} wrong={wrong}", rules.len());
    if wrong > 0 || std::env::var("ZSHOW").is_ok() { for rule in &rules { println!("ZR-RULE {rule:?}"); } }
    if std::env::var("ZANS").is_ok() { return Ok(()); }
    let head = branch.revision().expect("a head");
    let queue = Provider::<Speculation>::execute(&session, ()).await;
    for ahead in [true, false] {
        queue.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
        for op in if big { vec!["all", "of", "save"] } else { vec!["all", "of", "is", "poll", "save"] } { for order in if big { vec![Order::Together] } else { vec![Order::Together, Order::Alone] } {
            let mut line = Vec::new();
            let modes = match std::env::var("ZMODES").as_deref() { Ok("aa") => [true, true], Ok("bb") => [false, false], Ok("ba") => [false, true], _ => [true, false] };
            for (nth, off) in modes.into_iter().enumerate() {
                let name = format!("{nth}{op}-{ahead}-{order:?}-{off}");
                let plain = repo.branch(name.as_str()).open().perform(&session).await?;
                plain.reset(head.clone()).perform(&session).await?;
                if op == "save" {
                    let seen = |the: &str| json!({ "with": { "v": { "the": the, "as": "entity:", "cardinality": "many" } } });
                    let effect: InductiveRule = serde_json::from_value(json!({
                        "assert!": seen("log/seen"),
                        "when": [{ "assert": seen("d/p"), "where": { "this": var("this"), "v": var("v") } }],
                        "unless": [{ "assert": seen("log/seen"), "where": { "this": var("this"), "v": var("v") } }]
                    }))?;
                    let mut changes = Changes::new();
                    effect.assert(&mut changes);
                    plain.transaction().integrate(changes).commit().publish().perform(&session).await?;
                }
                let env = Counting::new(session.clone()).as_remote();
                HeldCaches::of(&session).clear();
                let branch = repo.branch(name.as_str()).open().perform(&env).await?;
                ZB_OFF.store(off, Ordering::SeqCst);
                let trips = match op {
                    "poll" => { let mut live = branch.subscribe(every("d/p", None, None)?); let (done, trips) = env.rounds(order, live.poll(&env)).await; done?; trips }
                    "save" => { let mut changes = Changes::new(); change(&mut changes, "g/link0", &(thing(1), thing(2)), true)?; change(&mut changes, "g/link1", &(thing(2), thing(3)), true)?; let (done, trips) = env.rounds(order, branch.transaction().integrate(changes).commit().publish().perform(&env)).await; done?; trips }
                    _ => { let query = every("d/p", (op == "of").then_some(1), (op == "is").then_some(1))?; let source = branch.query(); let (done, trips) = env.rounds(order, source.select(query).perform(&env).try_vec()).await; done?; trips }
                };
                if std::env::var("ZWAY").is_ok() { println!("ZY {op} off={off} {:?}", ways()); }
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
async fn zz_random() -> Result<()> {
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
        ("through", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), rule("d/p", vec![c("g/link1", "a", v("y")), c("g/kind", "a", Is::Text(1)), c("d/p", "y", v("z"))])]),
        ("right", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("g/up", "a", v("y")), c("d/p", "y", v("z"))])]),
        ("left", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("g/up", "y", v("z")), c("g/kind", "z", Is::Text(1))])]),
        ("both", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("d/p", "y", v("z"))])]),
        ("mutual", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), rule("d/q", vec![c("g/kind", "a", Is::Text(1)), c("g/link0", "a", v("y")), c("d/p", "y", v("z"))]), rule("d/p", vec![c("g/kind", "a", Is::Text(2)), c("g/link1", "a", v("y")), c("d/q", "y", v("z"))])]),
        ("unless", vec![rule("d/p", vec![c("g/link1", "a", v("z"))]), Rule { head: "d/p", when: vec![c("g/link1", "a", v("y")), c("g/kind", "a", Is::Text(1)), c("d/p", "y", v("z"))], unless: vec![c("g/kind", "z", Is::Text(3))] }]),
        ("rare", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("g/kind", "y", v("k")), c("g/kind", "z", v("k")), c("g/text", "z", Is::Text(777))])]),
        ("folder", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("g/hub", "z", v("y")), c("g/text", "z", Is::Text(777))])]),
        ("rarest", vec![rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("g/hub", "a", v("y")), c("g/text", "z", Is::Text(777)), c("g/hub", "z", v("y")), c("d/p", "z", v("w"))])]),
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
                for (the, is) in [("g/kind", kind(rng.below(5))), ("g/text", if one == 5 { kind(777) } else { format!("text {one}") }), ("g/link0", thing(rng.below(size))), ("g/link1", thing(rng.below(size))), ("g/up", thing(up)), ("g/hub", thing(one % 3))] {
                    if the == "g/up" && one == 0 { continue }
                    change(&mut changes, the, &(thing(one), is), true)?;
                }
            }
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
                line.push(format!("{} ways={:?} rows={count} asked={times:?} poll={poll} later={later}", if off { "off" } else { "on" }, ways()));
            }
            println!("ZM {size} {} {name} | {}", if concept { "concept" } else { "attribute" }, line.join(" | "));
        } }
    }
    Ok(())
}
#[allow(dead_code)]
fn _unused(_: Entity) {}

fn ways() -> Vec<usize> { ZB_WAYS.iter().skip(1).map(|it| it.swap(0, Ordering::SeqCst)).collect() }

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
    async fn write(&self, name: &str, changes: Vec<Changes>) -> Result<()> {
        let branch = self.repository.branch(name).open().perform(&self.operator).await?;
        let origin = contact(Seed::new(2703).signer("origin").await?.did());
        let remote = origin.connect().repository(self.repository.did()).open().perform(&self.operator).await?;
        let served = remote.branch(name).open().perform(&self.operator).await?;
        branch.set_upstream(served).perform(&self.operator).await?;
        for one in changes { branch.transaction().integrate(one).commit().publish().perform(&self.operator).await?; }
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

/// Few rows, and one thing of the kind that many link to. `ZN` things, `ZK` of the kind, `ZHUB` links to one of them, `ZROWS` rows to begin with.
#[tokio::test(flavor = "multi_thread")]
async fn zz_hub() -> Result<()> {
    let list = |name: &str, or: &str| std::env::var(name).unwrap_or(or.into()).split(',').map(|it| it.parse::<usize>().expect("a number")).collect::<Vec<_>>();
    for n in list("ZN", "3000") { for k in list("ZK", "250") { for hub in list("ZHUB", "0,300,700") { for rows in list("ZROWS", "5,20") { for concept in [false, true] {
        let c = |the: &'static str, of: &'static str, is: Is| Cond { the, of, is, concept };
        let v = Is::Var;
        let rule = |head, when| Rule { head, when, unless: vec![] };
        let shapes = [
            ("forward", vec![rule("d/p", vec![c("g/start", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("g/link0", "y", v("z")), c("g/kind", "z", Is::Text(1))])]),
            ("back", vec![rule("d/p", vec![c("g/start", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("g/link0", "z", v("y")), c("g/kind", "z", Is::Text(1))])]),
        ];
        let only = std::env::var("ZONLY").unwrap_or_default();
        for (name, rules) in shapes {
            if !only.is_empty() && only != name { continue }
            let mut rng = Rng(n as u64 + 11);
            let up = Upstream::new().await?;
            let mut changes = Changes::new();
            for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
            let step = n / k;
            for one in 0..n {
                change(&mut changes, "g/kind", &(thing(one), if one % step == 0 { kind(1) } else { kind(2) }), true)?;
                change(&mut changes, "g/text", &(thing(one), format!("text {one}")), true)?;
                let to = if one % step != 0 && one % (n / hub.max(1)).max(1) == 1 && hub > 0 { 0 } else { rng.below(n) };
                change(&mut changes, "g/link0", &(thing(one), thing(to)), true)?;
            }
            for row in 0..rows { change(&mut changes, "g/start", &(thing(rng.below(n)), thing(row * 7 + 2)), true)?; }
            up.write("main", vec![changes]).await?;
            for ahead in [true, false] {
                let mut line = Vec::new();
                for (nth, off) in [true, false, true, false].into_iter().enumerate() {
                    let _ = nth;
                    let (env, branch) = up.cold("main", ahead).await?;
                    ways(); ZB_OFF.store(off, Ordering::SeqCst);
                    let source = branch.query();
                    let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", None, None)?).perform(&env).try_vec()).await;
                    let found = done?.len();
                    line.push(format!("{} rows={found} trips={} blocks={} {:?}", if off { "off" } else { "on" }, trips.len(), trips.iter().sum::<usize>(), if off { vec![] } else { ways() }));
                    ZB_OFF.store(false, Ordering::SeqCst);
                }
                println!("ZH n={n} k={k} hub={hub} start={rows} {name} {} {} | {}", if concept { "concept" } else { "fact" }, if ahead { "ahead" } else { "demand" }, line.join(" | "));
            }
        }
    } } } } }
    Ok(())
}

/// A random recursion begun with a few facts over a large space, as an app reads: cold trips off and on, and the same answers. Lines `ZF`.
async fn few(seed: u64) -> Result<()> {
    let mut rng = Rng(seed.wrapping_mul(6113) + 3);
    let things = rng.pick(&[1500, 3000, 6000]);
    let starts = rng.pick(&[1, 2, 4, 8, 20]);
    // Of the kinds 0, 1 and 2 one in so many things each, the rest of none a rule names.
    let shares = [rng.pick(&[2, 5, 12]), rng.pick(&[5, 12, 40]), rng.pick(&[5, 12, 200])];
    let hub = rng.pick(&[0, 0, 200, 800]);
    let mut rules = program(&mut rng);
    for rule in rules.iter_mut().filter(|rule| rule.head != "d/n" && !rule.when.iter().any(|cond| cond.the.starts_with("d/"))) {
        rule.when = vec![Cond { the: "g/start", of: "a", is: Is::Var("z"), concept: rule.when[0].concept }];
    }
    let up = Upstream::new().await?;
    let mut changes = Changes::new();
    for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
    for one in 0..things {
        let of = shares.iter().position(|share| rng.below(*share) == 0).unwrap_or(9);
        change(&mut changes, "g/kind", &(thing(one), kind(of)), true)?;
        change(&mut changes, "g/text", &(thing(one), format!("text {one}")), true)?;
        for the in LINKS { let to = if hub > 0 && rng.below(things) < hub { rng.below(6) } else { rng.below(things) }; change(&mut changes, the, &(thing(one), thing(to)), true)?; }
    }
    let begun: Vec<Pair> = (0..starts).map(|_| (thing(rng.below(things)), thing(rng.below(things)))).collect();
    for pair in &begun { change(&mut changes, "g/start", pair, true)?; }
    let seen = |the: &str| json!({ "with": { "v": { "the": the, "as": "entity:", "cardinality": "many" } } });
    let effect: InductiveRule = serde_json::from_value(json!({ "assert!": seen("log/seen"), "when": [{ "assert": seen("d/p"), "where": { "this": var("this"), "v": var("v") } }], "unless": [{ "assert": seen("log/seen"), "where": { "this": var("this"), "v": var("v") } }] }))?;
    let mut told = Changes::new(); effect.assert(&mut told);
    up.write("main", vec![changes.clone()]).await?;
    up.write("effect", vec![changes, told]).await?;
    let later: Pair = (begun[0].0.clone(), thing(rng.below(things)));
    let from: usize = (0..things).find(|at| thing(*at) == begun[0].0).expect("a thing");
    for ahead in [true, false] {
        for op in ["all", "of", "poll", "after", "save"] {
            if std::env::var("ZOP").is_ok_and(|it| it != op) { continue }
            let mut line = Vec::new(); let mut answers = Vec::new();
            for (nth, off) in (match std::env::var("ZMODES").as_deref() { Ok("aa") => vec![true; 6], Ok("bb") => vec![false; 6], _ => vec![true, false] }).into_iter().enumerate() {
                ZB_OFF.store(off, Ordering::SeqCst);
                let _ = nth;
                let (env, branch) = up.cold(if op == "save" { "effect" } else { "main" }, ahead).await?;
                ways();
                let mut one = Changes::new(); change(&mut one, "g/start", &later, true)?;
                let trips = match op {
                    "poll" => { let mut live = branch.subscribe(every("d/p", None, None)?); let (done, trips) = env.rounds(Order::Together, live.poll(&env)).await; answers.push(done?.map(|it| pairs(&it.asserted).into_iter().collect::<BTreeSet<_>>()).unwrap_or_default()); trips }
                    // A live query's next answer, begun with nothing held.
                    "after" => {
                        let mut live = branch.subscribe(every("d/p", None, None)?); live.poll(&env).await?;
                        branch.transaction().integrate(one).commit().publish().perform(&env).await?;
                        let (done, trips) = env.rounds(Order::Together, live.poll(&env)).await; answers.push(done?.map(|it| pairs(&it.asserted).into_iter().collect::<BTreeSet<_>>()).unwrap_or_default()); trips
                    }
                    "save" => { let (done, trips) = env.rounds(Order::Together, branch.transaction().integrate(one).commit().publish().perform(&env)).await; done?; trips }
                    _ => { let source = branch.query(); let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", (op == "of").then_some(from), None)?).perform(&env).try_vec()).await; answers.push(pairs(&done?).into_iter().collect()); trips }
                };
                if std::env::var("ZWAY").is_ok() { println!("ZTRIPS {} {trips:?}", trips.len()); }
                line.push(format!("{} {} {:?}", trips.len(), trips.iter().sum::<usize>(), ways()));
            }
            ZB_OFF.store(false, Ordering::SeqCst);
            if answers.windows(2).any(|two| two[0] != two[1]) { println!("ZF-WRONG {seed} {op}: {} and {}", answers[0].len(), answers[1].len()); }
            println!("ZF {seed} {} {op} things={things} starts={starts} rows={} | {}", if ahead { "ahead" } else { "demand" }, answers.first().map_or(0, BTreeSet::len), line.join(" | "));
        }
    }
    if std::env::var("ZSHOW").is_ok() { for rule in &rules { println!("ZF-RULE {seed} {rule:?}"); } }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn zz_few() -> Result<()> {
    for seed in at("ZFROM", 0)..at("ZTO", 20) {
        match tokio::time::timeout(std::time::Duration::from_secs(90), few(seed)).await { Err(_) => { ZB_OFF.store(false, Ordering::SeqCst); println!("ZF-LONG {seed}") } Ok(Err(error)) => println!("ZF-ERR {seed} {error:#}"), Ok(Ok(())) => {} }
    }
    Ok(())
}

/// Cases by hand: the smallest, rules that find nothing, two relations, more rules than are read at once, and rules that each derive all there is.
#[tokio::test(flavor = "multi_thread")]
async fn zz_hand() -> Result<()> {
    let c = |the: &'static str, of: &'static str, is: Is| Cond { the, of, is, concept: true };
    let v = Is::Var;
    let rule = |head, when| Rule { head, when, unless: vec![] };
    let base = |head| rule(head, vec![c("g/start", "a", v("z"))]);
    let step = |link: &'static str| rule("d/p", vec![c("d/p", "a", v("y")), c(link, "y", v("z"))]);
    let with = |link: &'static str, k: usize| rule("d/p", vec![c("d/p", "a", v("y")), c(link, "y", v("z")), c("g/kind", "z", Is::Text(k))]);
    let all = at("ZN", 3000) as usize;
    let cases: Vec<(&str, usize, Vec<Rule>)> = vec![
        ("one rule, one fact, ends at once", 1, vec![base("d/p"), rule("d/p", vec![c("d/p", "a", v("y")), c("g/none", "y", v("z"))])]),
        ("one rule along a chain", 1, vec![base("d/p"), step("g/up")]),
        ("a relation read twice", 1, vec![base("d/p"), rule("d/p", vec![c("g/up", "a", v("z"))]), rule("d/p", vec![c("d/p", "a", v("y")), c("d/p", "y", v("z"))])]),
        ("two rules", 1, vec![base("d/p"), step("g/up"), with("g/link0", 1)]),
        ("two relations", 1, vec![base("d/p"), rule("d/q", vec![c("d/p", "a", v("y")), c("g/up", "y", v("z"))]), rule("d/p", vec![c("d/q", "a", v("y")), c("g/link0", "y", v("z")), c("g/kind", "z", Is::Text(1))])]),
        ("one finds, twelve find nothing", 1, [vec![base("d/p"), step("g/up")], (20..32).map(|k| with("g/link0", k)).collect()].concat()),
        ("twelve find nothing in other relations", 1, [vec![base("d/p"), step("g/up")], ["g/n0", "g/n1", "g/n2", "g/n3", "g/n4", "g/n5"].into_iter().map(step).collect(), ["g/n6", "g/n7", "g/n8", "g/n9", "g/na", "g/nb"].into_iter().map(step).collect()].concat()),
        ("forty rules", 1, [vec![base("d/p"), step("g/up")], (20..60).map(|k| with("g/link1", k)).collect()].concat()),
        ("order decides", 1, {
            let n = || vec![c("d/n", "a", v("z"))];
            vec![
                rule("d/n", vec![c("g/link0", "a", v("z")), c("g/text", "z", Is::Blank)]),
                base("d/p"),
                Rule { head: "d/p", when: vec![c("g/kind", "a", Is::Text(0)), c("d/p", "a", v("y")), c("g/link0", "a", v("z")), c("d/q", "y", v("z"))], unless: n() },
                base("d/q"),
                Rule { head: "d/q", when: vec![c("d/p", "y", v("w")), c("g/kind", "y", Is::Text(0)), c("d/q", "w", v("z")), c("g/link0", "a", v("y"))], unless: n() },
            ]
        }),
        ("order decides swapped", 1, {
            let n = || vec![c("d/n", "a", v("z"))];
            vec![
                rule("d/n", vec![c("g/link0", "a", v("z")), c("g/text", "z", Is::Blank)]),
                base("d/q"),
                Rule { head: "d/q", when: vec![c("g/kind", "a", Is::Text(0)), c("d/q", "a", v("y")), c("g/link0", "a", v("z")), c("d/p", "y", v("z"))], unless: n() },
                base("d/p"),
                Rule { head: "d/p", when: vec![c("d/q", "y", v("w")), c("g/kind", "y", Is::Text(0)), c("d/p", "w", v("z")), c("g/link0", "a", v("y"))], unless: n() },
            ]
        }),
        ("order decides other", 1, {
            let n = || vec![c("d/n", "a", v("z"))];
            vec![
                rule("d/n", vec![c("g/link0", "a", v("z")), c("g/text", "z", Is::Blank)]),
                base("d/p"),
                Rule { head: "d/p", when: vec![c("g/kind", "a", Is::Text(0)), c("d/p", "a", v("y")), c("g/link0", "a", v("z")), c("d/a", "y", v("z"))], unless: n() },
                base("d/a"),
                Rule { head: "d/a", when: vec![c("d/p", "y", v("w")), c("g/kind", "y", Is::Text(0)), c("d/a", "w", v("z")), c("g/link0", "a", v("y"))], unless: n() },
            ]
        }),
        ("given", 1, given()),
        ("twelve that each derive all", 4, [vec![base("d/p")], (0..12).map(|k| rule("d/p", vec![c("d/p", "a", v("y")), c("g/text", "z", Is::Blank), c("g/kind", "y", v("k")), c("g/kind", "a", Is::Var(["l0","l1","l2","l3","l4","l5","l6","l7","l8","l9","la","lb"][k]))])).collect()].concat()),
    ];
    let only = std::env::var("ZONLY").unwrap_or_default();
    for (name, starts, rules) in cases {
        if !name.contains(&only) { continue }
        let n = if name.contains("derive all") { 300 } else if name.contains("read twice") { all.min(1000) } else { all };
        let mut rng = Rng(77);
        let up = Upstream::new().await?;
        let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
        for one in 0..n {
            change(&mut changes, "g/kind", &(thing(one), kind(if std::env::var("ZCOMP").is_ok() { one % 5 } else { rng.below(5) })), true)?;
            change(&mut changes, "g/text", &(thing(one), format!("text {one}")), true)?;
            change(&mut changes, "g/up", &(thing(one), thing(one / 2)), true)?;
            let comp = std::env::var("ZCOMP").is_ok();
            for (by, the) in LINKS.into_iter().enumerate() { let to = if comp { (one * [7, 11][by] + 1) % n } else { rng.below(n) }; change(&mut changes, the, &(thing(one), thing(to)), true)?; }
        }
        for k in 0..starts { change(&mut changes, "g/start", &(thing(k), thing(n - 1 - k)), true)?; }
        up.write("main", vec![changes]).await?;
        for ahead in [true, false] {
            let mut line = Vec::new();
            for off in [true, false, true, false] {
                ZB_OFF.store(off, Ordering::SeqCst);
                let (env, branch) = up.cold("main", ahead).await?; ways();
                let source = branch.query();
                let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", None, None)?).perform(&env).try_vec()).await;
                let found = done?.len(); let w = ways();
                HeldCaches::of(&env).clear();
                let began = Instant::now(); let _ = branch.query().select(every("d/p", None, None)?).perform(&env).try_vec().await?; let took = began.elapsed();
                let began = Instant::now(); for _ in 0..5 { let _ = branch.query().select(every("d/p", None, None)?).perform(&env).try_vec().await?; } let warm = began.elapsed() / 5;
                line.push(format!("{} rows={found} {}:{} again {:.1}ms warm {:.2}ms {w:?}", if off { "off" } else { "on" }, trips.len(), trips.iter().sum::<usize>(), took.as_secs_f64() * 1000.0, warm.as_secs_f64() * 1000.0));
                if std::env::var("ZSHOW").is_ok() { println!("  {trips:?}"); }
            }
            ZB_OFF.store(false, Ordering::SeqCst);
            println!("ZX {} {name} | {}", if ahead { "ahead" } else { "demand" }, line.join(" | "));
        }
    }
    Ok(())
}

/// `head=the of is&the of is!the of is|head=...`, `is` a variable, `_` or `#kind`.
fn given() -> Vec<Rule> {
    let text: &'static str = Box::leak(std::env::var("ZPROG").unwrap_or_default().into_boxed_str());
    let conds = |text: &'static str| -> Vec<Cond> { text.split('&').filter(|it| !it.is_empty()).map(|it| {
        let part: Vec<&'static str> = it.split(' ').collect();
        let is = match part[2] { "_" => Is::Blank, kind if kind.starts_with('#') => Is::Text(kind[1..].parse().unwrap()), name => Is::Var(name) };
        Cond { the: part[0], of: part[1], is, concept: true }
    }).collect() };
    text.split('|').filter(|it| !it.is_empty()).map(|it| {
        let (head, body) = it.split_once('=').unwrap();
        let (when, unless) = body.split_once('!').unwrap_or((body, ""));
        Rule { head, when: conds(when), unless: conds(unless) }
    }).collect()
}

/// Concepts of some fields read by a number, by a link and unbound, whole and stopped early, with #2763 off and on.
#[tokio::test(flavor = "multi_thread")]
async fn zz_num() -> Result<()> {
    use dialog_corpus::Selector;
    use dialog_query::concept::query::{ZB_LEAD, ZB_STILL};
    use futures_util::{StreamExt as _, TryStreamExt as _};
    let n = at("ZN", 1000) as usize; let wide = at("ZWIDE", 60) as usize; let runs = at("ZRUNS", 2) as usize;
    let list = |name: &str, or: &str| std::env::var(name).unwrap_or(or.into()).split(',').map(str::to_owned).collect::<Vec<_>>();
    let name_of = |one: usize| format!("id:{:08x}", (one as u32).wrapping_mul(2_654_435_761));
    let up = Upstream::new().await?;
    let mut changes = Changes::new();
    for one in 0..n {
        let of = name_of(one);
        let mut put = |the: &str, is: Value| -> Result<()> { changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many); Ok(()) };
        put("cell/quarter", Value::UnsignedInt((one % 4) as u128))?;
        if std::env::var("ZBARE").is_ok() {
            put("cell/third", [Value::UnsignedInt(1), Value::Float(1.25), Value::Float(1.5)][one % 3].clone())?;
            put("cell/text", Value::String(format!("{one:0>wide$}")))?;
            continue;
        }
        put("cell/few", Value::UnsignedInt((one % 50) as u128))?;
        put("cell/kind", Value::String(format!("kind{}", one % 4)))?;
        put("cell/text", Value::String(format!("{one:0>wide$}")))?;
        put("cell/up", Value::Entity(name_of(one % 4).parse()?))?;
        if one % 10 == 0 { put("cell/rare", Value::String(format!("rare{one}")))?; }
    }
    up.write("main", vec![changes]).await?;
    let root = std::env::temp_dir().join(unique_name("num")); std::fs::create_dir_all(&root)?;
    let shapes: Vec<(&str, Vec<(&str, &str, &str, Option<Value>)>)> = vec![
        ("quarter+text", vec![("a", "cell/quarter", "integer:", Some(Value::UnsignedInt(1))), ("b", "cell/text", "text:", None)]),
        ("third+text", vec![("a", "cell/third", "integer:", Some(Value::UnsignedInt(1))), ("b", "cell/text", "text:", None)]),
        ("few+text", vec![("a", "cell/few", "integer:", Some(Value::UnsignedInt(1))), ("b", "cell/text", "text:", None)]),
        ("quarter+rare", vec![("a", "cell/quarter", "integer:", Some(Value::UnsignedInt(2))), ("b", "cell/rare", "text:", None)]),
        ("quarter+text+up", vec![("a", "cell/quarter", "integer:", Some(Value::UnsignedInt(1))), ("b", "cell/text", "text:", None), ("c", "cell/up", "entity:", None)]),
        ("quarter+few", vec![("a", "cell/quarter", "integer:", Some(Value::UnsignedInt(1))), ("b", "cell/few", "integer:", None)]),
        ("up+text", vec![("a", "cell/up", "entity:", Some(Value::Entity(name_of(1).parse()?))), ("b", "cell/text", "text:", None)]),
        ("kind+text", vec![("a", "cell/kind", "text:", Some(Value::String("kind1".into()))), ("b", "cell/text", "text:", None)]),
        ("text+up", vec![("b", "cell/text", "text:", None), ("c", "cell/up", "entity:", None)]),
        ("text+rare+up", vec![("b", "cell/text", "text:", None), ("d", "cell/rare", "text:", None), ("c", "cell/up", "entity:", None)]),
    ];
    let only = std::env::var("ZONLY").unwrap_or_default();
    for (shape, fields) in shapes { if !shape.contains(&only) { continue }
        for cardinality in list("ZCARD", "one,many") { for ahead in [false, true] { for held in list("ZHELD", "nothing,a,b,part") { for late in list("ZLATE", "no,yes") { for take in list("ZTAKE", "all,1,20") {
            let mut line = Vec::new(); let mut found: Vec<BTreeSet<String>> = Vec::new();
            for run in 0..runs * 2 {
                let still = match std::env::var("ZMODES").as_deref() { Ok("aa") => true, Ok("bb") => false, _ => run % 2 == 0 };
                let (session, peer) = filesystem_session_with_peer(&root).await?;
                Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
                peer.access().save(up.repository.access().claim(&up.repository).delegate(peer.did()).perform(&up.operator).await?).perform(&session).await?;
                let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
                let origin = contact(Seed::new(2703).signer("origin").await?.did());
                origin.clone().add_address(up.address.clone()).name("origin").perform(&session).await?;
                let remote = origin.connect().repository(up.repository.did()).open().perform(&session).await?;
                let branch = replica.branch("main").open().perform(&session).await?;
                let tracked = remote.branch("main").open().perform(&session).await?;
                branch.set_upstream(tracked).perform(&session).await?;
                branch.pull(Download::MinimalRanges).perform(&session).await?.context("the head")?;
                let env = Counting::new(session); let env = if late == "yes" { env.late() } else { env };
                let concept = |some: &[(&str, &str, &str, Option<Value>)]| -> Result<ConceptQuery> {
                    let mut with = serde_json::Map::new(); let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this"));
                    for (name, the, kind, is) in some {
                        with.insert((*name).into(), json!({ "the": the, "as": kind, "cardinality": cardinality }));
                        terms.insert((*name).into(), is.clone().map_or_else(|| Term::var(*name), Term::Constant));
                    }
                    Ok(ConceptQuery { predicate: serde_json::from_value(json!({ "with": with }))?, terms })
                };
                match held.as_str() {
                    "a" => { branch.query().select(concept(&fields[..1])?).perform(&env).try_vec().await?; }
                    "b" => { branch.query().select(concept(&fields[1..2])?).perform(&env).try_vec().await?; }
                    "part" => for one in (0..n).filter(|one| one % 97 == 0) { branch.claims().select(Selector::new().of(name_of(one).parse()?)).perform(&env).await?.try_collect::<Vec<_>>().await?; },
                    _ => {}
                }
                env.reset(); ZB_STILL.store(still, Ordering::SeqCst); for one in &ZB_LEAD { one.store(0, Ordering::SeqCst); }
                let most = match take.as_str() { "all" => usize::MAX, some => some.parse()? };
                let source = branch.query();
                let read = source.select(concept(&fields)?).perform(&env).take(most).try_collect::<Vec<_>>();
                let (rows, trips) = env.rounds(Order::Together, read).await;
                let rows = rows?;
                line.push(format!("{} {} {} {:?}", trips.len(), trips.iter().sum::<usize>(), env.count("hydrate::Hydrate"), ZB_LEAD.iter().map(|it| it.load(Ordering::SeqCst)).collect::<Vec<_>>()));
                found.push(rows.iter().map(|row| format!("{} {:?}", row.entity(), ["a", "b", "c", "d"].map(|name| row.source().value_of(name).cloned()))).collect());
                ZB_STILL.store(false, Ordering::SeqCst);
            }
            if found.windows(2).any(|two| two[0] != two[1]) { println!("ZN-WRONG {shape} {cardinality} {ahead} {held} {late} {take}: {:?}", found.iter().map(BTreeSet::len).collect::<Vec<_>>()); }
            println!("ZN {n} {shape} {cardinality} {} held={held} late={late} take={take} rows={} | {}", if ahead { "ahead" } else { "demand" }, found[0].len(), line.join(" | "));
        } } } } }
    }
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

async fn filesystem_session_with_peer(
    root: &std::path::Path,
) -> anyhow::Result<(dialog_peer::Peer<dialog_storage::provider::storage::NativeSpace, Session>, dialog_peer::Peer<dialog_storage::provider::storage::NativeSpace>)> {
    use dialog_capability::Subject;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::{onboard, test_grant, test_state, test_system, unique_name};
    use dialog_storage::provider::storage::CredentialStore;
    use dialog_varsig::Principal as _;

    let base = Directory::At(root.to_string_lossy().into_owned());
    let name = unique_name("peer");
    let storage = dialog_storage::provider::storage::Storage::<dialog_storage::provider::storage::NativeSpace>::default().owned_by(test_system().await.did());
    let credential = dialog_peer::OpenCredential::open(name.clone())
        .at(base.clone())
        .perform(&CredentialStore::<dialog_storage::provider::storage::NativeSpace>::default())
        .await?;
    let peer = dialog_peer::Peer::new(credential.clone())
        .at(Location::new(base.clone(), name))
        .with(storage)
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    onboard(&peer).await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    Ok((session, peer))
}
