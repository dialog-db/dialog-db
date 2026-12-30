#![allow(clippy::all, dead_code, unused)]
use super::zz_cost_tests::Upstream;
use crate::helpers::{Order, arrive, test_repo};
use crate::{LayerDeclaration, LayerType};
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Premise, Proposition};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};
type Facts = BTreeMap<String, BTreeSet<(usize, u64)>>;
fn var(n: &str) -> Json { json!({"?": {"name": n}}) }
fn ev(name: &str, d: usize) -> usize { std::env::var(name).ok().and_then(|x| x.parse().ok()).unwrap_or(d) }
#[derive(Clone, Debug)]
enum T { A, V(&'static str), C(u64), Blank }
impl T { fn json(&self, n: usize) -> Json { match self { T::A => var("a"), T::V(v) => var(v), T::C(c) => json!(c), T::Blank => json!({"?": {}}) } } }
#[derive(Clone, Debug)]
struct Rule { head: String, when: String, more: Option<String>, unless: Vec<Vec<(String, T)>> }
fn reads(rel: &str, is: Json) -> Json { json!({"assert": {"the": {"symbol:": rel}, "cardinality": "many"}, "where": {"of": var("x"), "is": is}}) }
fn compile(r: &Rule) -> anyhow::Result<DeduceDescriptor> {
    let mut when = vec![reads(&r.when, var("a"))];
    if let Some(m) = &r.more { when.push(reads(m, var("b"))); }
    let unless: Vec<Json> = r.unless.iter().map(|fact| {
        let mut with = serde_json::Map::new(); let mut terms = serde_json::Map::new(); terms.insert("this".into(), var("x"));
        for (n, (rel, t)) in fact.iter().enumerate() { let again = fact[..n].iter().filter(|(r, _)| r == rel).count(); let name = format!("{}_{again}", rel.replace('/', "_")); with.insert(name.clone(), json!({"the": rel, "cardinality": "many"})); terms.insert(name, t.json(n)); }
        json!({"assert": {"with": with}, "where": terms})
    }).collect();
    Ok(serde_json::from_value(json!({"deduce": [{"attribute": {"the": r.head, "cardinality": "many"}, "of": var("x"), "is": var("a")}], "when": when, "unless": unless}))?)
}
fn solve(rules: &[Rule], order: &[String], facts: &mut Facts, things: usize) {
    for rel in order {
        let mut out = BTreeSet::new();
        for r in rules.iter().filter(|r| &r.head == rel) {
            let get = |n: &str| facts.get(n).cloned().unwrap_or_default();
            for (x, a) in get(&r.when) {
                let bs: Vec<Option<u64>> = match &r.more { None => vec![None], Some(m) => get(m).iter().filter(|(y, _)| *y == x).map(|(_, b)| Some(*b)).collect() };
                for b in bs {
                    let blocked = r.unless.iter().any(|fact| {
                        // free variables shared between fields
                        let mut frees: BTreeMap<&str, Option<BTreeSet<u64>>> = BTreeMap::new();
                        let mut ok = true;
                        for (rel, t) in fact {
                            let vals: BTreeSet<u64> = get(rel).iter().filter(|(y, _)| *y == x).map(|(_, v)| *v).collect();
                            match t { T::A => ok &= vals.contains(&a), T::C(c) => ok &= vals.contains(c), T::Blank => ok &= !vals.is_empty(),
                                T::V("b") if b.is_some() => ok &= vals.contains(&b.unwrap()),
                                T::V(v) => { let e = frees.entry(v).or_default(); *e = Some(match e.take() { None => vals, Some(o) => o.intersection(&vals).copied().collect() }); } }
                        }
                        ok && frees.values().all(|s| !s.as_ref().unwrap().is_empty())
                    });
                    if !blocked { out.insert((x, a)); }
                }
            }
        }
        facts.insert(rel.clone(), out);
    }
}

fn instruct(rel: &str, x: usize, v: u64, add: bool) -> Instruction {
    let f = Fact { the: rel.parse().unwrap(), of: format!("id:{x:05}").parse().unwrap(), is: Value::UnsignedInt(v as u128) };
    if add { Instruction::Assert(f, Cardinality::Many) } else { Instruction::Retract(f) }
}
fn layer_of(x: usize, v: u64, rel: &str, many: usize) -> usize { (x * 7 + v as usize * 3 + rel.len() + rel.as_bytes()[rel.len() - 1] as usize) % many }
fn ask(rel: &str) -> anyhow::Result<PremiseQuery> {
    if ev("ASFACT", 0) == 1 { return Ok(PremiseQuery::new(vec![Premise::Assert(serde_json::from_value(reads(rel, var("a")))?)], ["x", "a"])?); }
    let p: Proposition = serde_json::from_value(json!({"assert": {"with": {"a": {"the": rel, "cardinality": "many"}}}, "where": {"this": var("x"), "a": var("a")}}))?;
    Ok(PremiseQuery::new(vec![Premise::Assert(p)], ["x", "a"])?)
}
fn row(m: &PremiseRow) -> (usize, u64) {
    let x = match m.get("x").unwrap() { Value::Entity(e) => e.to_string()[3..].parse().unwrap(), o => panic!("{o:?}") };
    let a = match m.get("a").unwrap() { Value::UnsignedInt(n) => *n as u64, o => panic!("{o:?}") }; (x, a)
}
fn made(value: usize) -> (usize, Vec<String>, Vec<String>, Vec<Rule>, Facts, Box<dyn FnMut(usize) -> usize + Send>) {
    let mut seed = value as u64 * 7919 + 13;
    let mut d = move |n: usize| -> usize { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); ((seed >> 33) as usize) % n };
    let things = [3, 15, 16, 24, 60, 300][d(6)];
    let base: Vec<String> = (0..3).map(|i| format!("p/b{i}")).collect();
    let mut facts: Facts = BTreeMap::new();
    for b in &base { let dens = 1 + d(8); let per = 1 + d(3); let mut s = BTreeSet::new(); for x in 0..things { if d(8) < dens { for _ in 0..per { s.insert((x, d(4) as u64)); } } } facts.insert(b.clone(), s); }
    let derived = 1 + d(6);
    let mut order: Vec<String> = vec![]; let mut rules = vec![];
    for i in 0..derived {
        let head = format!("q/d{i}");
        for _ in 0..1 + d(2) {
            let mut pool: Vec<String> = base.clone(); pool.extend(order.iter().cloned()); pool.extend(order.iter().cloned());
            let pick = |d: &mut dyn FnMut(usize) -> usize| pool[d(pool.len())].clone();
            let when = pick(&mut d); let more = (d(3) == 0).then(|| pick(&mut d));
            let unless = (0..d(3)).map(|_| (0..1 + d(3)).map(|_| (pick(&mut d), match d(8) { 0..=3 => T::A, 4 => T::C(d(4) as u64), 5 | 6 => T::Blank, _ => if more.is_some() { T::V("b") } else { T::A } })).collect()).collect();
            rules.push(Rule { head: head.clone(), when, more, unless });
        }
        order.push(head);
    }
    (things, base, order, rules, facts, Box::new(d))
}
/// A stack of three durable layers: live and asked anew, after each write.
#[tokio::test]
async fn rv15b_live() -> anyhow::Result<()> {
    let mut wrong = 0; let mut right = 0;
    for value in ev("FROM", 1)..ev("FROM", 1) + ev("MANY", 40) {
        let (things, base, order, rules, facts, mut d) = made(value);
        let (env, peer) = test_session_with_peer().await;
        let branch = test_repo(&env, &peer).await.branch("main").open().perform(&env).await?;
        let layers: Vec<Entity> = vec!["memory:one".parse()?, "memory:two".parse()?];
        let mut tx = branch.transaction();
        for l in &layers { tx = tx.assert(LayerDeclaration::new(l.clone(), LayerType::Branch)); }
        tx.commit().publish().perform(&env).await?;
        let mut all = Changes::new(); let mut ok = true;
        for r in &rules { match compile(r)?.compile() { Ok(r) => r.assert(&mut all), Err(e) => ok = false } }
        if !ok { println!("L {value} refused"); continue; }
        arrive(&branch, &env, all).await?; branch.refresh(&env).await?;
        let stack = branch.stack().perform(&env).await?;
        let mut live = vec![]; for rel in &order { live.push((stack.subscribe(ask(rel)?), Vec::<(usize, u64)>::new())); }
        let mut held: Facts = BTreeMap::new(); let mut first = true;
        for step in 0..5 {
            let mut parts: Vec<Vec<Instruction>> = vec![vec![]; 3];
            for (rel, rows) in &facts { for (x, v) in rows {
                let has = held.get(rel).map_or(false, |h| h.contains(&(*x, *v)));
                let flip = if first { d(3) > 0 } else { d(8) == 0 };
                if flip { parts[layer_of(*x, *v, rel, 3)].push(instruct(rel, *x, *v, !has)); let h = held.entry(rel.clone()).or_default(); if has { h.remove(&(*x, *v)); } else { h.insert((*x, *v)); } }
            } }
            first = false;
            let mut parts = parts.into_iter().map(Changes::from_iter);
            let mut w = stack.assert(parts.next().unwrap());
            for (l, p) in layers.iter().zip(parts) { w = w.assert(p.at(l.clone())); }
            w.perform(&env).await?; stack.schedule_poll(); stack.settle(&env).await?;
            let mut want = held.clone(); solve(&rules, &order, &mut want, things);
            for (n, rel) in order.iter().enumerate() {
                let rows: Vec<PremiseRow> = stack.query().select(ask(rel)?).perform(&env).try_vec().await?;
                let mut got: Vec<_> = rows.iter().map(row).collect(); got.sort();
                let dup = got.len(); got.dedup(); let dup = dup - got.len();
                for delta in live[n].0.poll() { for g in &delta.retracted { let g = row(g); live[n].1.retain(|v| *v != g); } live[n].1.extend(delta.asserted.iter().map(row)); }
                let mut l = live[n].1.clone(); l.sort();
                let w: Vec<_> = want[rel].iter().copied().collect();
                if got == w && l == w && dup == 0 { right += 1; } else { wrong += 1; println!("L {value} {step} {rel} WRONG fresh {} (twice {dup}) live {} want {} rules {rules:?}", got.len(), l.len(), w.len()); }
            }
        }
    }
    println!("LIVE right {right} wrong {wrong}");
    Ok(())
}
/// What a cold replica answers, and in how many round trips.
#[tokio::test]
async fn rv15b_cold() -> anyhow::Result<()> {
    for value in ev("FROM", 1)..ev("FROM", 1) + ev("MANY", 40) {
        let (things, base, order, rules, facts, mut d) = made(value);
        for layered in [false, true] {
            let layers: Vec<Entity> = if layered { vec!["memory:one".parse()?, "memory:two".parse()?] } else { vec![] };
            let many = layers.len() + 1;
            let mut parts: Vec<Vec<Instruction>> = vec![vec![]; many];
            let mut want: Facts = facts.iter().map(|(rel, rows)| (rel.clone(), rows.iter().flat_map(|(x, v)| (0..ev("SCALE", 40)).map(move |k| (x + k * things, *v))).collect())).collect();
            for (rel, rows) in &want { for (x, v) in rows { parts[layer_of(*x, *v, rel, many)].push(instruct(rel, *x, *v, true)); } }
            let mut parts: Vec<Changes> = parts.into_iter().map(Changes::from_iter).collect();
            let mut ok = true;
            for r in &rules { match compile(r)?.compile() { Ok(r) => r.assert(&mut parts[0]), Err(_) => ok = false } }
            if !ok { continue; }
            solve(&rules, &order, &mut want, things);
            let up = Upstream::new(parts, &layers).await?;
            for rel in order.iter().rev().take(2) { for ahead in [false, true] {
                let (branch, env) = up.replica(ahead).await?;
                
                let (rows, rounds) = if layered { let stack = branch.stack().perform(&env).await?; let s = stack.query(); let r = s.select(ask(rel)?).perform(&env).try_vec(); env.rounds(Order::Together, r).await }
                    else { let s = branch.query(); let r = s.select(ask(rel)?).perform(&env).try_vec(); env.rounds(Order::Together, r).await };
                let got: BTreeSet<_> = rows?.iter().map(row).collect();
                println!("C {value} {layered} {rel} {ahead} {} rounds {} blocks {}", if got == want[rel] { "right" } else { "WRONG" }, rounds.len(), rounds.iter().sum::<usize>());
            } }
        }
    }
    Ok(())
}
fn text(r: &Rule) -> String { format!("{}|{}|{}|{}", r.head, r.when, r.more.clone().unwrap_or_default(), r.unless.iter().map(|f| f.iter().map(|(rel, t)| format!("{rel}={}", match t { T::A => "a".into(), T::V(_) => "b".into(), T::C(c) => c.to_string(), T::Blank => "_".into() })).collect::<Vec<_>>().join(",")).collect::<Vec<_>>().join(";")) }
fn parse(s: &str) -> Rule { let p: Vec<&str> = s.split('|').collect(); Rule { head: p[0].into(), when: p[1].into(), more: (!p[2].is_empty()).then(|| p[2].into()), unless: p[3].split(';').filter(|f| !f.is_empty()).map(|f| f.split(',').map(|t| { let (r, t) = t.split_once('=').unwrap(); (r.to_string(), match t { "a" => T::A, "b" => T::V("b"), "_" => T::Blank, c => T::C(c.parse().unwrap()) }) }).collect()).collect() } }
#[tokio::test]
async fn rv15b_print() { let v = ev("FROM", 23); let (things, _, order, rules, facts, _) = made(v); println!("P things={things} {}", facts.iter().map(|(r, f)| format!("{r}:{}", f.len())).collect::<Vec<_>>().join(" ")); for r in &rules { println!("P {}", text(r)); } }
/// PROGRAMS: a file, each line `seed#rel#rule#rule...`; the trips a cold read of `rel` takes.
#[tokio::test]
async fn rv15b_given() -> anyhow::Result<()> {
    for line in std::fs::read_to_string(std::env::var("PROGRAMS")?)?.lines() {
        let p: Vec<&str> = line.split('#').collect();
        let (things, base, _, _, facts, _) = made(p[0].parse()?);
        let rules: Vec<Rule> = p[2..].iter().map(|r| parse(r)).collect();
        let mut order: Vec<String> = rules.iter().map(|r| r.head.clone()).collect(); order.dedup();
        let mut want: Facts = facts.iter().map(|(rel, rows)| (rel.clone(), rows.iter().flat_map(|(x, v)| (0..ev("SCALE", 40)).map(move |k| (x + k * things, *v))).collect())).collect();
        let layers: Vec<Entity> = if ev("LAYERED", 0) == 1 { vec!["memory:one".parse()?, "memory:two".parse()?] } else { vec![] };
        let many = layers.len() + 1;
        let mut parts: Vec<Vec<Instruction>> = vec![vec![]; many]; for (rel, rows) in &want { for (x, v) in rows { parts[layer_of(*x, *v, rel, many)].push(instruct(rel, *x, *v, true)); } }
        let mut parts: Vec<Changes> = parts.into_iter().map(Changes::from_iter).collect(); for r in &rules { compile(r)?.compile()?.assert(&mut parts[0]); }
        solve(&rules, &order, &mut want, things * ev("SCALE", 40));
        let up = Upstream::new(parts, &layers).await?;
        let mut out = vec![];
        for (n, ahead) in [false, true].into_iter().enumerate() { if ev("AHEAD", n) != n { continue; } for (k, ord) in Order::ALL.into_iter().enumerate() {
            if ev("ORD", k) != k { continue; }
            let (branch, env) = up.replica(ahead).await?; 
            if !layers.is_empty() {
                let stack = branch.stack().perform(&env).await?; let s = stack.query(); let r = s.select(ask(p[1])?).perform(&env).try_vec();
                let (rows, rounds) = env.rounds(ord, r).await;
                let got: BTreeSet<_> = rows?.iter().map(row).collect(); out.push(format!("{}{}/{}", if got == want[p[1]] { "" } else { "WRONG" }, rounds.len(), rounds.iter().sum::<usize>()));
                continue;
            }
            let s = branch.query(); let r = s.select(ask(p[1])?).perform(&env).try_vec();
            let t = std::time::Instant::now();
            let done = if ev("PLAIN", 0) == 1 { tokio::time::timeout(std::time::Duration::from_secs(15), r).await.ok().map(|r| (r, vec![0usize])) } else { tokio::time::timeout(std::time::Duration::from_secs(15), env.rounds(ord, r)).await.ok() };
            let Some((rows, rounds)) = done else { println!("H ahead {ahead} {ord:?} HANGS"); out.push("HANGS".into()); continue; };
            let got: BTreeSet<_> = rows?.iter().map(row).collect(); out.push(format!("{}{}/{}", if got == want[p[1]] { "" } else { "WRONG" }, rounds.len(), rounds.iter().sum::<usize>()));
            if ev("SAY", 0) == 1 { println!("H ahead {ahead} {ord:?} {} us {}", out.last().unwrap(), t.elapsed().as_micros()); }
        } }
        println!("G {}", out.join(" "));
    }
    Ok(())
}

/// Each rule of the random programs, its body asked as a select. APART: each
/// relation under an `unless` in one of its own.
#[tokio::test]
async fn rv15b_select() -> anyhow::Result<()> {
    for value in ev("FROM", 1)..ev("FROM", 1) + ev("MANY", 40) {
        let (things, _, order, rules, facts, _) = made(value);
        for layered in [false, true] {
            let layers: Vec<Entity> = if layered { vec!["memory:one".parse()?, "memory:two".parse()?] } else { vec![] };
            let many = layers.len() + 1;
            let mut parts: Vec<Vec<Instruction>> = vec![vec![]; many];
            let mut want: Facts = facts.iter().map(|(rel, rows)| (rel.clone(), rows.iter().flat_map(|(x, v)| (0..ev("SCALE", 40)).map(move |k| (x + k * things, *v))).collect())).collect();
            for (rel, rows) in &want { for (x, v) in rows { parts[layer_of(*x, *v, rel, many)].push(instruct(rel, *x, *v, true)); } }
            let mut parts: Vec<Changes> = parts.into_iter().map(Changes::from_iter).collect();
            let mut ok = true;
            for r in &rules { match compile(r)?.compile() { Ok(r) => r.assert(&mut parts[0]), Err(_) => ok = false } }
            if !ok { continue; }
            solve(&rules, &order, &mut want, things);
            let up = Upstream::new(parts, &layers).await?;
            for (n, r) in rules.iter().enumerate().filter(|(_, r)| r.unless.iter().any(|f| f.len() > 1)) {
                let mut r = r.clone();
                if ev("APART", 0) == 1 { r.unless = r.unless.iter().flatten().map(|t| vec![t.clone()]).collect(); }
                r.head = "q/asked".into();
                let mut all = want.clone(); solve(&[r.clone()], &["q/asked".to_string()], &mut all, things);
                let body = serde_json::to_value(serde_json::json!({}))?; let _ = body;
                let mut premises = vec![Premise::Assert(serde_json::from_value(reads(&r.when, var("a")))?)];
                if let Some(m) = &r.more { premises.push(Premise::Assert(serde_json::from_value(reads(m, var("b")))?)); }
                for fact in &r.unless { premises.push(Premise::Unless(dialog_query::Negation(serde_json::from_value(negated(fact))?))); }
                for ahead in [false, true] {
                    let query = PremiseQuery::new(premises.clone(), ["x", "a"])?;
                    let (branch, env) = up.replica(ahead).await?;
                    let (rows, rounds) = if layered { let stack = branch.stack().perform(&env).await?; let s = stack.query(); let r = s.select(query).perform(&env).try_vec(); env.rounds(Order::Together, r).await }
                        else { let s = branch.query(); let r = s.select(query).perform(&env).try_vec(); env.rounds(Order::Together, r).await };
                    let got: BTreeSet<_> = rows?.iter().map(row).collect();
                    println!("S {value} {layered} {n} {ahead} {} rounds {} blocks {} {}", if got == all["q/asked"] { "right" } else { "WRONG" }, rounds.len(), rounds.iter().sum::<usize>(), text(&r).replace(' ', ""));
                }
            }
        }
    }
    Ok(())
}
fn negated(fact: &[(String, T)]) -> Json {
    let mut with = serde_json::Map::new(); let mut terms = serde_json::Map::new(); terms.insert("this".into(), var("x"));
    for (n, (rel, t)) in fact.iter().enumerate() { let again = fact[..n].iter().filter(|(r, _)| r == rel).count(); let name = format!("{}_{again}", rel.replace('/', "_")); with.insert(name.clone(), json!({"the": rel, "cardinality": "many"})); terms.insert(name, t.json(n)); }
    json!({"assert": {"with": with}, "where": terms})
}
