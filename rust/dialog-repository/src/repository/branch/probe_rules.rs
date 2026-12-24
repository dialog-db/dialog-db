#![allow(warnings)]
use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, FetchBudget, Instruction, Speculation, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{DeductiveRule, Statement as _};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};
use crate::helpers::{Counting, connect, gate};
use crate::{Download, RepositoryExt as _, SiteAddress};

fn var(n: &str) -> Json { json!({ "?": { "name": n } }) }
fn rule(into: &str, from: &str) -> Result<DeductiveRule> {
    let when = json!({ "assert": { "the": { "symbol:": from }, "cardinality": "many" }, "where": { "of": var("this"), "is": var("v") } });
    Ok(serde_json::from_value::<DeduceDescriptor>(json!({ "deduce": [{ "attribute": { "the": into, "cardinality": "many" }, "of": var("this"), "is": var("v") }], "when": [when] }))?.compile()?)
}
async fn cost(kind: &str, the: &str, rules: usize, plain: usize, near: bool, ahead: bool, order: u64) -> Result<String> {
    let (held, filler) = (12, 1500);
    let seed = Seed::new(1313);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile.space(seed.name("cold")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
    let location = Location::new(Directory::Temp, unique_name("cold"));
    let site = FileSystem::open(&location).await?;
    repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let up = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    up.set_upstream(served).perform(&operator).await?;
    let fact = |the: &str, of: String, is: Value| -> Result<Instruction> { Ok(Instruction::Assert(Fact { the: the.parse()?, of: of.parse()?, is }, Cardinality::Many)) };
    let mut all = Vec::new();
    for i in 0..held { let e = format!("id:{:04}", i * 7); for (n, r) in ["x/n", "x/m", "x/s"].iter().enumerate() { all.push(fact(r, e.clone(), Value::UnsignedInt((i % 5 + n) as u128))?); } }
    for i in 0..filler { all.push(fact("plain/name", format!("id:{i:04}f"), Value::String(format!("{i:0>200}")))?); }
    for i in 0..held { let e = format!("id:{:04}", i * 7); all.push(fact("x.list/a", e.clone(), Value::String(format!("e{i}")))?); all.push(fact("x.list/b", e, Value::String(format!("f{i}")))?); }
    for i in 0..plain { for (n, r) in ["p/one", "p/two", "p/three"].iter().enumerate() { all.push(fact(&format!("{r}{}", i % 50), format!("id:p{i:05}"), Value::String(format!("{:0>width$}", i, width = [40, 60, 300][n])))?); } }
    let mut changes = all.into_iter().collect::<Changes>();
    for i in 0..rules { let d = if near { "x".to_string() } else { format!("u{i}") }; rule(&format!("{d}/r{i}"), &format!("{d}/s{i}"))?.assert(&mut changes); }
    rule("x/d", "x/n")?.assert(&mut changes);
    rule("x.list/b", "x/m")?.assert(&mut changes);
    up.transaction().integrate(changes).commit().publish().perform(&operator).await?;
    up.push().perform(&operator).await?.context("push")?;

    let (session, peer) = test_session_with_peer().await;
    peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
    let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch.pull(Download::MinimalRanges).perform(&session).await?.context("adopt")?;
    let branch = replica.branch("main").open().perform(&session).await?;
    if !ahead { Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO); }
    let env = Counting::new(session);
    env.reset();
    let write = |n: u128| -> Result<Changes> {
        let mut changes = Changes::default();
        match kind {
            "many" => return Ok([fact(the, format!("id:new{n}"), Value::UnsignedInt(n))?].into_iter().collect()),
            "one-new" | "one-held" => {
                let of = if kind == "one-new" { format!("id:new{n}") } else { "id:0007".into() };
                return Ok([Instruction::Assert(Fact { the: the.parse()?, of: of.parse()?, is: Value::UnsignedInt(900 + n) }, Cardinality::One)].into_iter().collect());
            }
            "into" => { rule(the, &format!("x/new{n}"))?.assert(&mut changes); }
            "rule" => { rule(&format!("x/new{n}"), the)?.assert(&mut changes); }
            other => anyhow::bail!("{other}"),
        }
        Ok(changes)
    };
    if kind == "read" {
        let mut taken = Vec::new();
        for _ in 0..2 {
            let query = branch.query();
            let read = dialog_query::AttributeQuery::new(
                dialog_query::Term::from(dialog_query::attribute::Relation::from(the.parse::<dialog_corpus::Relation>()?)),
                dialog_query::Term::<dialog_corpus::Entity>::var("this"), dialog_query::Term::var("value"), dialog_query::Term::blank(), None);
            let rows = query.select(read);
            let (found, rounds) = gate::rounds(order, async { use dialog_query::query::Output as _; rows.perform(&env).try_vec().await.map(|rows| rows.len()) }).await;
            found?;
            taken.push(rounds);
        }
        return Ok(format!("{} blocks {} rounds, next {}", taken[0].iter().map(Vec::len).sum::<usize>(), taken[0].len(), taken[1].len()));
    }
    let first = write(1)?;
    let (made, rounds) = gate::rounds(order, async { branch.transaction().integrate(first).commit().perform(&env).await.map(|_| ()) }).await;
    made?;
    let next = write(2)?;
    let (made, after) = gate::rounds(order, async { branch.transaction().integrate(next).commit().perform(&env).await.map(|_| ()) }).await;
    made?;
    let sizes: Vec<String> = rounds.iter().map(|r| r.len().to_string()).collect();
    Ok(format!("{} blocks {} rounds ({}), next {}", rounds.iter().map(Vec::len).sum::<usize>(), rounds.len(), sizes.join("+"), after.len()))
}
#[tokio::test]
async fn rules_cost() -> Result<()> {
    if std::env::var_os("TRACE").is_some() {
        let the = std::env::var("THE")?;
        let rules: usize = std::env::var("RULES")?.parse()?;
        gate::TRACED.lock().clear();
        println!("TRACED {}", cost(&std::env::var("KIND")?, &the, rules, 0, false, false, 0).await?);
        for (digest, trace) in gate::TRACED.lock().iter() {
            let lines: Vec<&str> = trace.lines().map(str::trim).filter(|l| l.contains("dialog_") && !l.starts_with("at ")).collect();
            println!("BLOCK {}", &digest[digest.len().saturating_sub(12)..]);
            for line in lines { println!("   {}", line.chars().take(4000).collect::<String>()); }
        }
        return Ok(());
    }
    for (kind, the) in [("read", "y/z"), ("read", "x/n"), ("read", "x/d"), ("read", "x.list/b"), ("many", "x/n"), ("one-held", "x/n"), ("one-held", "x/d"), ("rule", "y/z"), ("rule", "x/n"), ("rule", "x/d"), ("into", "y/z"), ("into", "x/n"), ("into", "x.list/a")] {
        for (rules, plain) in [(0, 0), (1000, 0), (3000, 0)] {
            let mut seen = std::collections::BTreeMap::<String, usize>::new();
            for (order, ahead) in [(0, false), (5, false), (0, true)] { *seen.entry(cost(kind, the, rules, plain, false, ahead, order).await?).or_default() += 1; }
            println!("RULES {kind} {the} rules={rules} plain={plain}: {seen:?}");
        }
    }
    Ok(())
}
