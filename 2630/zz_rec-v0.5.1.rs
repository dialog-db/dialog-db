//! Scratch: random recursions against a plain fixpoint worked out here, live over commits and cold, and the time of large ones.
#![cfg(not(target_arch = "wasm32"))]
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Instant;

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

fn stated(the: &str, (of, is): &Pair) -> Result<AttributeStatement> {
    let is = if textual(the) { Value::String(is.clone()) } else { Value::Entity(is.parse()?) };
    Ok(AttributeStatement { the: Relation::from(the.parse::<CorpusRelation>()?), of: of.parse()?, is, cause: None, cardinality: Some(Cardinality::Many), pick: None })
}
fn draw(rng: &mut Rng, things: usize) -> (&'static str, Pair) {
    let the = match rng.below(12) { 0..=3 => "g/link0", 4..=6 => "g/link1", 7..=8 => "g/kind", 9..=10 => "g/text", _ => "d/p" };
    let of = thing(rng.below(things));
    (the, (of, if the == "g/kind" { kind(rng.below(3)) } else if the == "g/text" { format!("text{}", rng.below(4)) } else { thing(rng.below(things)) }))
}
fn pairs(rows: &[ConceptConclusion]) -> Vec<Pair> {
    rows.iter().map(|row| (row.entity().to_string(), match row.source().value_of("v") { Some(Value::Entity(is)) => is.to_string(), other => format!("{other:?}") })).collect()
}

fn at(name: &str, or: u64) -> u64 { std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or) }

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
        for concept in [true] { for (name, rules) in shapes(concept) {
            if !only.is_empty() && !only.split(',').any(|it| it == name) { continue }
            let mut rng = Rng(11);
            let (session, peer) = test_session_with_peer().await;
            let repo = peer.space(dialog_peer::helpers::unique_name("rec")).open().perform(&session).await?;
            let branch = repo.branch("main").open().perform(&session).await?;
            let mut transaction = branch.transaction();
            for rule in &rules { let rule = serde_json::from_value::<DeductiveRuleDescriptor>(deduced(rule))?.compile()?; transaction = transaction.assert(&rule); }
            for one in 0..size {
                let up = one / 2;
                for (the, is) in [("g/kind", kind(rng.below(5))), ("g/text", if one == 5 { kind(777) } else { format!("text {one}") }), ("g/link0", thing(rng.below(size))), ("g/link1", thing(rng.below(size))), ("g/up", thing(up)), ("g/hub", thing(one % 3))] {
                    if the == "g/up" && one == 0 { continue }
                    transaction = transaction.assert(stated(the, &(thing(one), is))?);
                }
            }
            transaction.commit().publish().perform(&session).await?;
            let mut line = Vec::new();
            for off in [false] {
                if off && std::env::var("ZNEW").is_ok() { continue }
                
                let mut times = Vec::new(); let mut count = 0;
                for _ in 0..at("ZREPS", 1) { let began = Instant::now(); count = branch.select(every("d/p", None, None)?).perform(&session).try_vec().await?.len(); times.push(began.elapsed().as_millis()); }
                let mut live = branch.subscribe(every("d/p", None, None)?);
                let began = Instant::now(); let first = live.poll(&session).await?.map_or(0, |it| it.asserted.len()); let poll = began.elapsed().as_millis();
                ensure!(first == count, "{name}: {first} live, {count} asked");
                branch.transaction().assert(stated("g/link1", &(thing(1), thing(7)))?).assert(stated("g/up", &(thing(1), thing(7)))?).commit().publish().perform(&session).await?;
                let began = Instant::now(); live.poll(&session).await?; let later = began.elapsed().as_millis();
                line.push(format!("{} rows={count} asked={times:?} poll={poll} later={later}", if off { "off" } else { "on" }));
            }
            println!("ZM {size} {} {name} | {}", if concept { "concept" } else { "attribute" }, line.join(" | "));
        } }
    }
    Ok(())
}
#[allow(dead_code)]
fn _unused(_: Entity) {}
