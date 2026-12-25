//! `DUMP=file`: compiles each `name\trule` line in every order, prints the facts of those accepted. `LOAD=file`: lands them as a peer's.
#![allow(deprecated)]
use anyhow::Result;
use dialog_corpus::{Changes, Entity, Instruction, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeStatement, Cardinality, Parameters, Relation, Term};
use serde_json::{Value as Json, json};
use crate::Branch;
use crate::helpers::{arrive, test_repo};
fn orders(p: &[Json]) -> Vec<Vec<Json>> { let Some((l, r)) = p.split_last() else { return vec![vec![]] }; let mut e = vec![]; for o in orders(r) { for at in 0..p.len() { let mut o = o.clone(); o.insert(at, l.clone()); e.push(o); } } e }
fn enc(v: &Value) -> Json { match v { Value::Bytes(b) => json!({"b": b}), Value::Entity(e) => json!({"e": e.to_string()}), Value::String(t) => json!({"s": t}), Value::Boolean(f) => json!({"f": f}), Value::UnsignedInt(n) => json!({"u": n.to_string()}), o => panic!("{o:?}") } }
fn dec(j: &Json) -> Value { if let Some(b) = j.get("b") { return Value::Bytes(b.as_array().unwrap().iter().map(|x| x.as_u64().unwrap() as u8).collect()) } if let Some(e) = j.get("e") { return Value::Entity(e.as_str().unwrap().parse().unwrap()) } if let Some(s) = j.get("s") { return Value::String(s.as_str().unwrap().into()) } if let Some(f) = j.get("f") { return Value::Boolean(f.as_bool().unwrap()) } Value::UnsignedInt(j["u"].as_str().unwrap().parse().unwrap()) }
fn fact(the: &str, of: Entity, is: Value, c: Cardinality) -> AttributeStatement { AttributeStatement { the: Relation::from(the.parse::<CorpusRelation>().unwrap()), of, is, cardinality: Some(c) } }
#[dialog_common::test]
async fn zz_dump() -> Result<()> {
    let Ok(f) = std::env::var("DUMP") else { return Ok(()) };
    for l in std::fs::read_to_string(f)?.lines() { let (name, rule) = l.split_once('\t').unwrap(); let rule: Json = serde_json::from_str(rule)?; let mut ok = 0; let mut no = std::collections::BTreeMap::new(); let mut facts = None;
        let all = orders(rule["when"].as_array().unwrap()); let n = all.len();
        for o in all { let mut r = rule.clone(); r["when"] = Json::Array(o); let d: DeductiveRuleDescriptor = serde_json::from_value(r)?; match d.compile() { Ok(c) => { ok += 1; let mut ch = Changes::new(); c.assert(&mut ch); let v: Vec<Json> = ch.into_instructions().into_iter().map(|i| match i { Instruction::Assert(f, _) => json!([f.the.to_string(), f.of.to_string(), enc(&f.is)]), _ => panic!() }).collect(); facts = Some(v); } Err(e) => *no.entry(e.to_string()).or_insert(0) += 1 } }
        println!("RULE {name} accepted {ok} of {n} {no:?}"); if let Some(v) = facts { println!("FACTS {name}\t{}", Json::Array(v)); } }
    Ok(())
}
async fn show<S: dialog_peer::PeerSpace>(b: &Branch, s: &dialog_peer::Peer<S, dialog_peer::Session>, how: &str, outs: &[String]) -> Result<()> {
    for the in outs.iter().map(String::as_str).chain(["dialog.rule/invalid", "dialog.rule/quarantined"]) { let mut t = Parameters::new(); t.insert("this".into(), Term::var("this")); t.insert("value".into(), Term::var("value"));
        let r = b.query().select(ConceptQuery { predicate: serde_json::from_value(json!({"with": {"value": {"the": the, "cardinality": "many"}}}))?, terms: t }).perform(s).try_vec().await;
        match r { Ok(rows) => { let mut v: Vec<String> = rows.iter().map(|r| format!("{} {:?}", r.entity().to_string().chars().take(16).collect::<String>(), r.source().value_of("value").unwrap())).collect(); v.sort(); println!("  {how} {the}: {}", v.join(" ; ")) } Err(e) => println!("  {how} {the}: ERR {e:#}") } }
    Ok(())
}
#[dialog_common::test]
async fn zz_load() -> Result<()> {
    let Ok(f) = std::env::var("LOAD") else { return Ok(()) };
    for l in std::fs::read_to_string(f)?.lines() { let g: Json = serde_json::from_str(l)?; println!("GROUP {}", g["name"]);
        let outs: Vec<String> = g["outs"].as_array().unwrap().iter().map(|x| x.as_str().unwrap().into()).collect();
        let (session, peer) = test_session_with_peer().await; let repo = test_repo(&session, &peer).await; let b = repo.branch("a").open().perform(&session).await?;
        let thing = |n: u32| -> Vec<AttributeStatement> { let e: Entity = format!("e:{n}").parse().unwrap(); vec![fact("x/n", e.clone(), Value::UnsignedInt(n as u128), Cardinality::One), fact("x/f", e.clone(), Value::Float(1.5), Cardinality::One), fact("x/t", e, Value::String("abc".into()), Cardinality::One)] };
        let mut ch = Changes::new(); for f in thing(2) { f.assert(&mut ch); }
        for f in g["facts"].as_array().unwrap() { fact(f[0].as_str().unwrap(), f[1].as_str().unwrap().parse()?, dec(&f[2]), Cardinality::Many).assert(&mut ch); }
        arrive(&b, &session, ch).await?; show(&b, &session, "arrived", &outs).await?;
        let b2 = repo.branch("a").load().perform(&session).await?; let mut t = b2.transaction(); for f in thing(3) { t = t.assert(f); } t.commit().publish().perform(&session).await?; show(&b2, &session, "committed", &outs).await?;
        let p = repo.branch("p").open().perform(&session).await?; p.set_upstream(&b2).perform(&session).await?; p.pull(crate::Download::MinimalRanges).perform(&session).await?; show(&p, &session, "pulled", &outs).await?; }
    Ok(())
}
