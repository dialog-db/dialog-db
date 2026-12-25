//! Random cold reads, printed: throwaway probe.
#![allow(deprecated)]
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};
use crate::scenario::{Kind, Scenario, Site, measured};
pub struct R(u64);
impl R { pub fn new(s: u64) -> R { R(s.wrapping_mul(0x9E3779B97F4A7C15) ^ 0xD1B54A32D192ED03) }
 fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
 fn n(&mut self, n: usize) -> usize { ((self.next() >> 20) % n as u64) as usize } fn p(&mut self, c: usize) -> bool { self.n(100) < c } }
const RELS: [(&str, &str, bool); 8] = [("r/a","many",true),("r/b","many",true),("r/c","many",true),("r/d","one",true),("r/f","one",true),("r/t","one",false),("r/u","many",false),("r/s","one",false)];
fn var(n: &str) -> Json { json!({ "?": { "name": n } }) }
fn read(rel: usize, of: Json, is: Json) -> Json { let (the, c, _) = RELS[rel]; json!({ "assert": { "the": { "symbol:": the }, "cardinality": c }, "where": { "of": of, "is": is } }) }
fn rule(rel: usize, head: (&str, &str), when: Vec<Json>) -> Result<DeductiveRule> { let (the, c, _) = RELS[rel];
 let d: DeduceDescriptor = serde_json::from_value(json!({ "deduce": [{ "attribute": { "the": the, "cardinality": c }, "of": var(head.0), "is": var(head.1) }], "when": when }))?; Ok(d.compile()?) }
fn other(at: usize) -> Result<DeductiveRule> { let d: DeduceDescriptor = serde_json::from_value(json!({ "deduce": [{ "attribute": { "the": format!("other/r{at}"), "cardinality": "one" }, "of": var("d"), "is": var("k") }], "when": [read(7, var("d"), var("k"))] }))?; Ok(d.compile()?) }
fn fact(rel: usize, of: usize, is: Value) -> Result<AttributeStatement> { Ok(AttributeStatement { the: Relation::from(RELS[rel].0.parse::<CorpusRelation>()?), of: format!("e:{of:04}").parse()?, is, cardinality: Some(if RELS[rel].1 == "one" { Cardinality::One } else { Cardinality::Many }) }) }
fn value(r: &mut R, rel: usize, n: usize) -> Result<Value> { Ok(if RELS[rel].2 { Value::Entity(format!("e:{:04}", r.n(n)).parse()?) } else { let v = r.n(9); Value::String(format!("v{v}{:0>90}", "")) }) }
fn query(r: &mut R, n: usize, layers: &[Entity]) -> (Vec<Json>, Vec<String>) {
 let mut vars: Vec<String> = vec!["x".into()]; let mut ps = Vec::new(); let mut fresh = 0; let mut ents = vec!["x".to_string()];
 for i in 0..1 + r.n(4) { let rel = r.n(8);
  let of = if i == 0 && r.p(25) { json!({"entity:": format!("e:{:04}", r.n(n))}) } else { let k = r.n(ents.len()); var(&ents[k].clone()) };
  let is = if r.p(12) { serde_json::to_value(&value(r, rel, n).unwrap()).unwrap() } else if RELS[rel].2 && r.p(20) { let k = r.n(ents.len()); var(&ents[k].clone()) } else { fresh += 1; let v = format!("y{fresh}"); vars.push(v.clone()); if RELS[rel].2 { ents.push(v.clone()); } var(&v) };
  let mut p = read(rel, of, is);
  match r.n(10) { 0 | 1 => { let v = format!("l{}", r.n(2)); if !vars.contains(&v) { vars.push(v.clone()); } p["where"]["in"] = var(&v); } 2 => p["where"]["in"] = json!({"?": {}}), 3 if !layers.is_empty() => { let k = r.n(layers.len()); p["where"]["in"] = json!({"entity:": layers[k].to_string()}); } _ => {} }
  if i > 0 && r.p(15) { p["assert"]["optional"] = json!(true); }
  ps.push(p); }
 let text = serde_json::to_string(&ps).unwrap(); vars.retain(|v| text.contains(&format!("\"{v}\""))); (ps, vars) }
fn compile(ps: &[Json], vars: &[String]) -> Result<PremiseQuery> { let ps = ps.iter().map(|p| Ok(Premise::Assert(serde_json::from_value::<Proposition>(p.clone())?))).collect::<Result<Vec<_>>>()?; Ok(PremiseQuery::new(ps, vars.to_vec())?) }
fn say(row: &PremiseRow) -> String { format!("{:?}", row.values()).replace(&"0".repeat(60), "") }
fn hash(rows: &[String]) -> String { use std::hash::{Hash as _, Hasher as _}; let mut h = std::collections::hash_map::DefaultHasher::new(); rows.hash(&mut h); let mut s = rows.to_vec(); s.sort(); let mut g = std::collections::hash_map::DefaultHasher::new(); s.hash(&mut g); format!("{} rows order {:08x} set {:08x}", rows.len(), h.finish() as u32, g.finish() as u32) }
fn files(d: &std::path::Path, o: &mut Vec<(std::path::PathBuf, u64)>) { for e in std::fs::read_dir(d).into_iter().flatten().flatten() { let p = e.path(); if p.is_dir() { files(&p, o) } else { o.push((p.clone(), e.metadata().map(|m| m.len()).unwrap_or(0))) } } }
fn sub_first() -> Vec<u64> { Vec::new() }
pub async fn run(seed: u64, queries: usize) -> Result<()> {
 let mut r = R::new(seed); let _e = entropy::seed(seed);
 let sc = Scenario { kind: Kind::Join, entities: 1, commits: 1, members: 1, network: None, network_label: "none".into(), vault_dir: std::env::temp_dir().join("zz-soak"), seed };
 let mut site = Site::seed(&sc).await?; let layers: Vec<Entity> = (0..r.n(4)).map(|i| format!("memory:l{i}").parse().unwrap()).collect();
 let n = [60, 250, 700][r.n(3)]; let mut rules = Vec::new(); let mut on = Vec::new();
 if r.p(45) { on.push("a"); rules.push(rule(0, ("x","z"), vec![read(1, var("x"), var("y")), read(2, var("y"), var("z"))])?); }
 if r.p(45) { on.push("d"); rules.push(rule(3, ("x","y"), vec![read(4, var("x"), var("y"))])?); }
 if r.p(45) { on.push("t"); rules.push(rule(5, ("x","n"), vec![read(3, var("x"), var("y")), read(7, var("y"), var("n"))])?); }
 if r.p(30) { on.push("b"); rules.push(rule(1, ("x","z"), vec![read(1, var("x"), var("y")), read(4, var("y"), var("z")), read(5, var("z"), var("q"))])?); }
 if let Ok(d) = std::env::var("DROP") { let keep: Vec<bool> = on.iter().map(|o| !d.contains(o)).collect(); let mut k = keep.iter(); rules.retain(|_| *k.next().unwrap()); } let many = [0, 0, 300][r.n(3)]; for i in 0..(if std::env::var("DROP").is_ok_and(|d| d.contains("other")) { 0 } else { many }) { rules.push(other(i)?); }
 println!("## seed {seed} n {n} layers {} rules {on:?} other {many}", layers.len());
 let ruled = site.branch.transact(async |mut t| { for l in &layers { t = t.assert(LayerDeclaration::new(l.clone(), LayerType::Branch)); } for rule in &rules { t = t.assert(rule); } Ok::<_, CommitError>(t) }).perform(&site.operator).await;
 if let Err(e) = ruled { println!("RULES REFUSED {}", format!("{e}").chars().take(120).collect::<String>()); return Ok(()); }
 let stack = site.branch.stack().perform(&site.operator).await?;
 for _ in 0..1 + r.n(3) { let mut t = stack.transaction(); for of in 0..n { for rel in 0..8 { if r.p(45) { let v = value(&mut r, rel, n)?; let f = fact(rel, of, v)?; t = if !layers.is_empty() && r.p(50) { let k = r.n(layers.len()); t.assert(f.at(layers[k].clone())) } else { t.assert(f) }; } } } t.commit().publish().perform(&site.operator).await?; }
 site.branch.push().perform(&site.operator).await?.context("pushed")?;
 let mut all = Vec::new(); files(&site.run_dir, &mut all); all.sort(); let hole = std::env::var("HOLE").is_ok();
 if std::env::var("RING").is_ok() {
  // One live query, its premises alike but for what the variables are called.
  let bodies: [(&str, &[(usize, usize, usize)], usize); 4] = [("ring of 4", &[(1,0,1),(1,1,2),(1,2,3),(1,3,0)], 4), ("ring of 3", &[(1,0,1),(1,1,2),(1,2,0)], 3), ("ring of 5", &[(1,0,1),(1,1,2),(1,2,3),(1,3,4),(1,4,0)], 5), ("star, two joined", &[(1,0,1),(1,0,2),(1,0,3),(1,2,3)], 4)];
  for (what, body, nv) in bodies { let mut perms: Vec<Vec<usize>> = vec![vec![]]; for _ in 1..nv { perms = perms.into_iter().flat_map(|p| (1..nv).filter(|v| !p.contains(v)).map(|v| { let mut q = p.clone(); q.push(v); q }).collect::<Vec<_>>()).collect(); } perms.truncate(24);
   let mut subs = Vec::new(); for p in &perms { let name = |v: usize| if v == 0 { "x".to_string() } else { format!("y{}", p[v - 1]) }; let ps: Vec<Json> = body.iter().map(|(r, a, b)| read(*r, var(&name(*a)), var(&name(*b)))).collect(); let vars: Vec<String> = (0..nv).map(&name).collect(); let mut vars = vars; vars.sort();
     let q = compile(&ps, &vars)?.this("x")?; let mut sub = stack.subscription(q).counting(); sub.poll(&site.operator).await?; subs.push((vars, sub, sub_first())); }
   for (_, sub, f) in subs.iter_mut() { f.push(sub.rows_read().unwrap_or(0) as u64); }
   let mut h = R::new(seed * 77); for _ in 0..4 { let mut t = stack.transaction(); for _ in 0..3 { t = t.assert(fact(1, h.n(n), Value::Entity(format!("e:{:04}", h.n(n)).parse()?))?); } t.commit().publish().perform(&site.operator).await?; for (_, sub, f) in subs.iter_mut() { let d = sub.poll(&site.operator).await?; let _ = d; f.push(sub.rows_read().unwrap_or(0) as u64); } }
   let all: std::collections::BTreeSet<Vec<u64>> = subs.iter().map(|s| s.2.clone()).collect(); println!("RING {what} names {} distinct {} {:?}", perms.len(), all.len(), all.iter().take(6).collect::<Vec<_>>()); }
  return Ok(()); }
 for q in 0..queries { let (mut ps, mut vars) = query(&mut r, n, &layers); if let Ok(f) = std::env::var("Q") { let t = std::fs::read_to_string(f)?; let l = t.lines().nth(q).unwrap(); ps = serde_json::from_str(l)?; vars = Vec::new(); for piece in l.split("\"name\":\"").skip(1) { let v = piece.split('"').next().unwrap().to_string(); if !vars.contains(&v) { vars.push(v) } } vars.sort(); } let mut h = R::new(seed * 1000 + q as u64);
  if let Ok(o) = std::env::var("ONLY") { if o.parse::<usize>()? != q { continue } } println!("q{q} {}", serde_json::to_string(&ps)?);
  let query = match compile(&ps, &vars) { Ok(q) => q, Err(e) => { println!("   REFUSED {}", format!("{e:#}").chars().take(100).collect::<String>()); continue } };
  for ahead in [false, true] { site.unshaped = !ahead; simulation::lockstep(true); simulation::reset_tally();
   let (client, op) = site.mount(&format!("zz{q}{ahead}")).await?; client.pull(Download::MinimalRanges).perform(&op).await?; let stack = client.stack().perform(&op).await?;
   let mut gone = Vec::new(); if hole { for (p, size) in &all { if *size > 0 && h.p(6) { let to = p.with_extension("gone"); if std::fs::rename(p, &to).is_ok() { gone.push((p.clone(), to)); } } } }
   let mut ph = Vec::new(); let k = 1 + h.n(4); let early = h.p(30);
   if early { let got = measured("early", &mut ph, async { let asked = stack.query(); let mut s = Box::pin(asked.select(query.clone()).perform(&op)); let mut got = Vec::new(); while got.len() < k { match s.next().await { Some(Ok(row)) => got.push(say(&row)), Some(Err(_)) => { got.push("ERR".into()); break } None => break } } drop(s); Ok(Ok(got)) }).await?; let p = ph.pop().unwrap(); match got { Ok(got) => { let _: &Vec<String> = &got; println!("   early {k} {} | {} {}", if hole { "".into() } else { hash(&got) }, p.round_trips.unwrap(), p.traffic.requests) } Err(e) => { let e: anyhow::Error = e; return Err(e) } } }
   for time in ["cold", "warm"] { let rows = measured(time, &mut ph, async { Ok(stack.query().select(query.clone()).perform(&op).try_vec().await) }).await?; let p = ph.pop().unwrap();
    match rows { Ok(rows) => { let rows: Vec<String> = rows.iter().map(say).collect(); println!("   {time} {} {} | {} {}", if ahead { "ahead" } else { "demand" }, hash(&rows), p.round_trips.unwrap(), p.traffic.requests); if std::env::var("SHOW").is_ok() { for r in rows.iter().take(std::env::var("SHOW").unwrap().parse().unwrap_or(8)) { println!("      {r}"); } } }
     Err(e) => println!("   {time} {} ERR {} | {} {}", if ahead { "ahead" } else { "demand" }, format!("{e:#}").chars().take(60).collect::<String>().replace(|c: char| c.is_ascii_digit(), "#"), p.round_trips.unwrap(), p.traffic.requests) } }
   if !hole && h.p(50) { let mut sub = stack.subscription(query.clone()); let d = |d: Option<_>| { d.map_or("none".into(), |d: dialog_repository::Delta<PremiseRow>| { let mut a: Vec<String> = d.asserted.iter().map(say).collect(); let mut b: Vec<String> = d.retracted.iter().map(say).collect(); a.sort(); b.sort(); format!("+{} -{}", hash(&a), hash(&b)) }) };
    match sub.poll(&op).await { Ok(x) => println!("   live 0 {}", d(x)), Err(e) => println!("   live 0 ERR {}", format!("{e}").chars().take(60).collect::<String>()) }
    for step in 1..=3 { for _ in 0..1 + h.n(5) { let named: Vec<usize> = (0..8).filter(|i| ps.iter().any(|p| p["assert"]["the"]["symbol:"] == RELS[*i].0)).collect(); let rel = if h.p(70) { named[h.n(named.len())] } else { h.n(8) }; let of = h.n(n); let v = value(&mut h, rel, n)?; let f = fact(rel, of, v)?; if !layers.is_empty() && h.p(40) { let k = h.n(layers.len()); stack.assert(f.at(layers[k].clone())).perform(&op).await?; } else { stack.assert(f).perform(&op).await?; } }
     match sub.poll(&op).await { Ok(x) => println!("   live {step} {} maintained {}", d(x), sub.maintenances()), Err(e) => println!("   live {step} ERR {}", format!("{e}").chars().take(60).collect::<String>()) } } }
   for (p, to) in gone { std::fs::rename(to, p)?; }
   simulation::lockstep(false); } }
 let _ = std::fs::remove_dir_all(&site.run_dir); Ok(()) }
