use anyhow::Result;
use dialog_identity::SpaceHandle;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, DeductiveRuleDescriptor, Entity, Parameters, Term, the};
use dialog_query::types::Any;
use dialog_query::query::Output as _;
use dialog_repository::RepositoryExt as _;
use dialog_varsig::Principal as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::time::Instant;

fn field(the: &str, kind: &str) -> Json { json!({ "with": { "v": { "the": the, "as": kind } } }) }
fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn read(the: &str, kind: &str, of: &str, is: &str) -> Json {
    json!({ "assert": field(the, kind), "where": { "this": var(of), "v": var(is) } })
}
fn rule(when: Vec<Json>) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(json!({ "deduce": field("t/depth", "natural:"), "when": when }))?;
    Ok(descriptor.compile()?)
}
fn rules(count: bool) -> Result<Vec<DeductiveRule>> {
    let step = |by: &str| {
        if count {
            rule(vec![
                read(by, "entity:", "this", "u"),
                read("t/depth", "natural:", "u", "p"),
                json!({ "assert": "math/sum", "where": { "of": var("p"), "with": 1, "is": var("v") } }),
            ])
        } else {
            rule(vec![read(by, "entity:", "this", "u"), read("t/depth", "natural:", "u", "v")])
        }
    };
    Ok(vec![rule(vec![read("t/from", "natural:", "this", "v")])?, step("t/up")?, step("t/also")?])
}
fn orders(n: usize) -> Vec<Vec<usize>> {
    if n == 0 { return vec![vec![]]; }
    let mut every = Vec::new();
    for rest in orders(n - 1) {
        for at in 0..n { let mut o = rest.clone(); o.insert(at, n - 1); every.push(o); }
    }
    every
}
static NAMES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
fn named(name: &str) -> String {
    match NAMES.load(std::sync::atomic::Ordering::Relaxed) { 0 => name.to_string(), n => format!("{name}{n}") }
}
fn e(name: &str) -> Entity { named(name).parse().expect("an entity") }

macro_rules! fact { ($t:expr, $at:expr) => { match $at {
    0 => $t.assert(the!("t/from").of(e("t:p")).is(1u64)),
    1 => $t.assert(the!("t/from").of(e("t:q")).is(5u64)),
    2 => $t.assert(the!("t/up").of(e("t:c")).is(e("t:p"))),
    3 => $t.assert(the!("t/also").of(e("t:c")).is(e("t:q"))),
    _ => $t.assert(the!("t/up").of(e("t:d")).is(e("t:c"))),
} } }
macro_rules! depths { ($branch:expr, $session:expr) => {{
    let predicate: ConceptDescriptor = serde_json::from_value(field("t/depth", "natural:"))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::<Any>::var("this"));
    terms.insert("v".into(), Term::<Any>::var("v"));
    let rows = $branch.query().select(ConceptQuery { predicate, terms }).perform($session).try_vec().await?;
    let mut rows: Vec<(String, u64)> = rows.iter()
        .map(|row| Ok((row.get::<Entity>("this")?.to_string(), row.get::<u64>("v")?))).collect::<Result<_>>()?;
    rows.sort();
    rows
}} }

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let handle = SpaceHandle { peer: peer.did(), name: unique_name("repo") };
    let repo = handle.open().perform(&session).await?;
    let mut n = 0;
    for count in [true, false] {
        for one in [true, false] {
            let mut seen = BTreeMap::<String, usize>::new();
            for order in orders(5) {
                for rule_order in [[0usize, 1, 2], [2, 1, 0]] {
                    n += 1;
                    let branch = repo.branch(format!("b{n}")).open().perform(&session).await?;
                    let made = rules(count)?;
                    for at in rule_order { branch.transaction().assert(made[at].clone()).commit().publish().perform(&session).await?; }
                    if one {
                        let mut t = branch.transaction();
                        for at in &order { t = fact!(t, at); }
                        t.commit().publish().perform(&session).await?;
                    } else {
                        for at in &order { fact!(branch.transaction(), at).commit().publish().perform(&session).await?; }
                    }
                    let rows = depths!(branch, &session);
                    let got = |name: &str| rows.iter().find(|r| r.0 == name).map(|r| r.1);
                    let step = u64::from(count);
                    let ok = got("t:d") == got("t:c").map(|c| c + step);
                    *seen.entry(format!("{} c {:?} d {:?} ({} rows)", if ok {"agrees   "} else {"DISAGREES"}, got("t:c"), got("t:d"), rows.len())).or_default() += 1;
                }
            }
            println!("count {count}, one commit {one}:");
            for (what, times) in seen { println!("   {times} x {what}"); }
        }
    }
    // Two replicas, the facts split between them and written in two orders.
    for count in [true, false] {
        let (mut same, mut differ, mut wrong) = (0, 0, 0);
        for (k, order) in orders(5).into_iter().enumerate() {
            n += 1;
            let here = repo.branch(format!("h{n}")).open().perform(&session).await?;
            let there = repo.branch(format!("r{n}")).open().perform(&session).await?;
            let made = rules(count)?;
            for at in [0usize, 1, 2] { here.transaction().assert(made[at].clone()).commit().publish().perform(&session).await?; }
            for at in [2usize, 0, 1] { there.transaction().assert(made[at].clone()).commit().publish().perform(&session).await?; }
            for (i, at) in order.iter().enumerate() {
                if (k >> i) & 1 == 0 { fact!(here.transaction(), at).commit().publish().perform(&session).await?; }
                else { fact!(there.transaction(), at).commit().publish().perform(&session).await?; }
            }
            for (a, b) in [(&here, &there), (&there, &here)] {
                a.set_upstream(b).perform(&session).await?;
                a.pull(dialog_repository::Download::MinimalRanges).perform(&session).await?;
            }
            let (a, b) = (depths!(here, &session), depths!(there, &session));
            if a == b { same += 1 } else { differ += 1; println!("   {a:?} / {b:?}") }
            let got = |name: &str| a.iter().find(|r| r.0 == name).map(|r| r.1);
            if got("t:d") != got("t:c").map(|c| c + u64::from(count)) { wrong += 1 }
        }
        println!("two replicas, count {count}: same {same}, differ {differ}, d not from c {wrong}");
    }
    // Other names, in every order of the facts, each fact a commit of its own.
    let names: usize = std::env::var("ZZNAMES").ok().and_then(|n| n.parse().ok()).unwrap_or(12);
    for count in [false, true] {
        let (mut runs, mut wrong, mut any) = (0, 0, 0);
        let mut seen = BTreeMap::<String, usize>::new();
        for name in 1..=names {
            NAMES.store(name, std::sync::atomic::Ordering::Relaxed);
            let mut here = 0;
            for order in orders(5) {
                n += 1;
                let branch = repo.branch(format!("n{n}")).open().perform(&session).await?;
                for made in rules(count)? { branch.transaction().assert(made).commit().publish().perform(&session).await?; }
                for at in &order { fact!(branch.transaction(), at).commit().publish().perform(&session).await?; }
                let rows = depths!(branch, &session);
                let got = |name: &str| rows.iter().find(|r| r.0 == named(name)).map(|r| r.1);
                let ok = got("t:d") == got("t:c").map(|c| c + u64::from(count));
                *seen.entry(format!("{} c {:?} d {:?}", if ok {"agrees   "} else {"DISAGREES"}, got("t:c"), got("t:d"))).or_default() += 1;
                runs += 1; if !ok { here += 1 }
            }
            wrong += here; if here > 0 { any += 1 }
        }
        println!("names {names}, count {count}: {wrong} of {runs} disagree, under {any} names; {seen:?}");
    }
    NAMES.store(0, std::sync::atomic::Ordering::Relaxed);
    // A loop in the facts.
    for size in [2usize, 10, 100, 1000] {
        for closed in [false, true] {
            n += 1;
            let branch = repo.branch(format!("l{n}")).open().perform(&session).await?;
            let mut t = branch.transaction();
            for rule in rules(true)? { t = t.assert(rule); }
            t.assert(the!("t/from").of(e("t:0")).is(0u64)).commit().publish().perform(&session).await?;
            let mut t = branch.transaction();
            for at in 1..size { t = t.assert(the!("t/up").of(e(&format!("t:{at}"))).is(e(&format!("t:{}", at - 1)))); }
            if closed { t = t.assert(the!("t/up").of(e("t:0")).is(e(&format!("t:{}", size - 1)))); }
            t.commit().publish().perform(&session).await?;
            for turn in 0..2 {
                let begun = Instant::now();
                let rows = async { Ok::<_, anyhow::Error>(depths!(branch, &session)) }.await;
                println!("loop {size} closed {closed} read {turn}: {:?} {}", begun.elapsed(), match rows { Ok(rows) => format!("{} rows, first {:?}", rows.len(), rows.first()), Err(error) => format!("ERROR {error:#}").chars().take(200).collect() });
            }
        }
    }
    Ok(())
}
