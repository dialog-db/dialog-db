//! Cold reads and commits over a few connections: which never end.
#![cfg(not(target_arch = "wasm32"))]
use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, FetchBudget, Instruction, Speculation, Statement as _, Update as _, Value};
use dialog_credentials::Credential;
use dialog_effects::{credential::prelude::*, storage::{Directory, Location}};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::{ConceptQuery, InductiveRule, Parameters, Term};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::{provider::FileSystem, resource::Resource as _};
use dialog_varsig::Principal as _;
use futures_util::TryStreamExt as _;
use serde_json::json;
use std::time::Duration;

fn fact(the: String, of: &str, is: Value) -> Result<Instruction> {
    Ok(Instruction::Assert(Fact { the: the.parse()?, of: of.parse()?, is }, Cardinality::Many))
}
fn var(name: &str) -> serde_json::Value { json!({ "?": { "name": name } }) }
fn premise(the: String, of: &str, is: serde_json::Value) -> serde_json::Value {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": var(of), "is": is } })
}

#[tokio::test(start_paused = true)]
async fn zz_page() -> Result<()> {
    let at = |name: &str, or: usize| std::env::var(name).ok().and_then(|n| n.parse().ok()).unwrap_or(or);
    let (entities, connections) = (at("COST_N", 3000), at("COST_C", 2));
    let shares = [("third", 3), ("16th", 16), ("64th", 64), ("250th", 250), ("single", usize::MAX)];
    let root = std::env::temp_dir().join(unique_name("stall"));
    std::fs::create_dir_all(&root)?;
    simulation::configure(None);
    let seed = Seed::new(at("COST_S", 21) as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let server = profile.space(seed.name("server")).create().with_credential(seed.signer("server").await?).perform(&operator).await?;
    let chain = server.access().claim(&server).delegate(profile.did()).perform(&operator).await?;
    profile.access().save(chain.clone()).perform(&operator).await?;
    let location = Location::new(Directory::At(root.to_string_lossy().into_owned()), "space");
    let site = FileSystem::open(&location).await?;
    server.did().credential().key("self").save(Credential::Signer(server.credential().clone())).perform(&site).await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    contact(&vault).add_address(address.clone()).name("origin").perform(&operator).await?;
    let origin = contact("origin").connect().repository(server.did()).open().perform(&operator).await?;
    let branch = server.branch("main").open().perform(&operator).await?;
    branch.set_upstream(origin.branch("main").open().perform(&operator).await?).perform(&operator).await?;

    let mut facts = Vec::new();
    for n in 0..entities {
        let of = format!("id:{:08x}", (n as u32).wrapping_mul(2_654_435_761));
        for (share, parts) in shares {
            facts.push(fact(format!("cell/t{share}"), &of, Value::String(format!("role-{}", n % parts)))?);
            facts.push(fact(format!("cell/n{share}"), &of, Value::UnsignedInt((n % parts) as u128))?);
        }
        facts.push(fact("cell/width".into(), &of, Value::String(format!("{n:0>60}")))?);
    }
    let mut first = facts.into_iter().collect::<Changes>();
    for kind in ["t", "n"] { for (share, _) in shares {
        let one = if kind == "t" { json!("role-1") } else { json!(1) };
        let effect: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "value": { "the": format!("seen/{kind}{share}"), "as": "Text", "cardinality": "many" } } },
            "when": [premise(format!("cell/{kind}{share}"), "this", one), premise("cell/width".into(), "this", var("value")),
                     premise(format!("cmd/{kind}{share}"), "c", json!(true))] }))?;
        effect.assert(&mut first);
    } }
    branch.transaction().integrate(first).commit().publish().perform(&operator).await?;
    branch.push().perform(&operator).await?.context("push")?;

    for _ in 0..at("COST_REP", 1) { for way in [1usize, 10, 100, 400, 1000, 2000] { for kind in ["t", "n"] { for (share, _) in shares { for ahead in [false, true] {
        let cell = format!("{way}|{kind}|{share}|{}", if ahead { "ahead" } else { "demand" });
        if std::env::var("COST_ONLY").is_ok_and(|only| !only.split(',').any(|one| one == cell)) { continue; }
        let (operator, profile) = seed.session_with_peer().await;
        profile.access().save(chain.clone()).perform(&operator).await?;
        if !ahead { Provider::<Speculation>::execute(&operator, ()).await.set_budget(FetchBudget::ZERO); }
        let name = unique_name("client");
        let replica = profile.space(name.clone()).create().with_credential(seed.signer(&name).await?).perform(&operator).await?;
        contact(&vault).add_address(address.clone()).name("origin").perform(&operator).await?;
        let origin = contact("origin").connect().repository(server.did()).open().perform(&operator).await?;
        let client = replica.branch("main").open().perform(&operator).await?;
        client.set_upstream(origin.branch("main").open().perform(&operator).await?).perform(&operator).await?;
        client.pull(Download::MinimalRanges).perform(&operator).await?;
        client.refresh(&operator).await?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("value".into(), Term::Constant(if kind == "t" { Value::String("role-1".into()) } else { Value::UnsignedInt(1) }));
        terms.insert("x".into(), Term::var("x"));
        let predicate = serde_json::from_value(json!({ "with": {
            "value": { "the": format!("cell/{kind}{share}"), "as": if kind == "t" { "text:" } else { "integer:" }, "cardinality": "many" },
            "x": { "the": "cell/width", "as": "text:", "cardinality": "many" } } }))?;
        let query = ConceptQuery { predicate, terms };
        simulation::configure(Some(simulation::NetworkShape { latency: Duration::from_millis(50), auth_latency: Duration::ZERO, bandwidth: None, connections: Some(connections) }));
        let (trips, sent, clock) = (simulation::longest_chain(), simulation::tally(), tokio::time::Instant::now());
        let ended = tokio::time::timeout(Duration::from_secs(3600), async {
            Ok::<usize, anyhow::Error>(futures_util::StreamExt::take(client.query().select(query).perform(&operator), way).try_collect::<Vec<_>>().await?.len())
        }).await;
        let (trips, sent) = (simulation::longest_chain() - trips, simulation::tally().since(&sent).total().0);
        simulation::configure(None);
        let said = match ended { Ok(rows) => format!("rows {}", rows?), Err(_) => "STALLED".into() };
        println!("P|{way}|{kind}|{share}|{}|trips {trips} requests {sent} {}ms {said}", if ahead { "ahead" } else { "demand" }, clock.elapsed().as_millis());
    } } } } }
    std::fs::remove_dir_all(&root)?;
    Ok(())
}
