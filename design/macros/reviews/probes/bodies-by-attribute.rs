//! What reading rule bodies by attribute costs or breaks beside reading them
//! by entity. Run once with `ZZ_OLD=1` (bodies by entity, as before) and once
//! without. `SEEDS` and `N` (ordinary rules held) from the environment.
use anyhow::Context as _;
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::DeductiveRule;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use serde_json::json;
use std::path::PathBuf;

use super::*;
use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

type Operator = Peer<VolatileSpace, Session>;
struct Set { env: Counting<Operator>, branch: Branch, upstream: Branch, operator: Operator, dir: PathBuf }

fn number(name: &str, or: usize) -> usize { std::env::var(name).ok().and_then(|n| n.parse().ok()).unwrap_or(or) }
fn title(of: &str) -> serde_json::Value { json!({ "with": { "title": { "the": format!("{of}/title"), "as": "text:" } } }) }
fn premise(of: &str) -> serde_json::Value {
    let var = |name: &str| json!({ "?": { "name": name } });
    json!({ "assert": title(of), "where": { "this": var("this"), "title": var("title") } })
}
fn derives(to: &str, from: &str, unless: Option<&str>) -> Result<DeductiveRule> {
    let mut rule = json!({ "deduce": title(to), "when": [premise(from)] });
    if let Some(unless) = unless { rule["unless"] = json!([premise(unless)]); }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
    Ok(descriptor.compile()?)
}
fn titles(of: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("title".into(), Term::var("title"));
    Ok(ConceptQuery { predicate: serde_json::from_value(title(of))?, terms })
}
fn raw(of: &str, count: usize) -> Result<Facts> {
    (0..count).map(|at| Ok((format!("{of}/title").parse()?, format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761)).parse()?, text(&format!("{at:0>60}"))))).collect()
}

async fn set_up(seed: u64, held: usize) -> Result<Set> {
    let seed = Seed::new(seed);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile.space(seed.name("cold")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
    let name = unique_name("zz-ahead");
    let location = Location::new(Directory::Temp, name.clone());
    let dir = std::env::temp_dir().join(&name);
    let site = FileSystem::open(&location).await?;
    repository.did().credential().key("self").save(Credential::Signer(repository.credential().clone())).perform(&site).await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut facts = raw("raw.t0", 600)?;
    facts.extend(raw("base.x", 50)?);
    for rule in [expands("nest/a", "nest/b")?, expands("nest/b", "app/say")?] { facts.extend(facts_of(&rule)); }
    for at in 0..30 { facts.extend(facts_of(&expands(&format!("other/w{at}"), "app/say")?)); }
    commit(&upstream, &operator, Recorded(facts)).await?;
    for at in 0..held { commit(&upstream, &operator, derives(&format!("app.t{at}"), &format!("raw.t{at}"), None)?).await?; }
    upstream.push().perform(&operator).await?.context("push")?;
    let (session, peer) = test_session_with_peer().await;
    Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO);
    peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
    let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?.context("adopts")?;
    env.reset();
    Ok(Set { env, branch, upstream, operator, dir })
}
impl Set {
    async fn hints(&self, on: bool) { Provider::<Speculation>::execute(&self.env, ()).await.set_budget(if on { FetchBudget::default() } else { FetchBudget::ZERO }); }
    async fn rows(&self, of: &str) -> String {
        let read = async { let query = self.branch.query(); let rows = query.select(titles(of)?).perform(&self.env).try_vec().await?; anyhow::Ok(rows.len()) };
        match read.await { Ok(rows) => format!("{rows} rows"), Err(e) => format!("ERR {}", format!("{e:#}").chars().take(160).collect::<String>()) }
    }
    async fn commits(&self, rule: DeductiveRule) -> String {
        #[allow(deprecated)]
        match self.branch.transaction().assert(rule).commit().publish().perform(&self.env).await { Ok(_) => "accepted".into(), Err(e) => format!("refused {}", format!("{e}").chars().take(160).collect::<String>()) }
    }
    async fn peer(&self, at: usize, rule: bool) -> Result<()> {
        if rule { commit(&self.upstream, &self.operator, derives(&format!("late.t{at}"), &format!("raw.t{at}"), None)?).await?; }
        else { commit(&self.upstream, &self.operator, Recorded(vec![("late.x/title".parse()?, format!("id:late{at}").parse()?, text("late"))])).await?; }
        self.upstream.push().perform(&self.operator).await?.context("push")?;
        self.branch.pull(Download::MinimalRanges).perform(&self.env).await?.context("pull")?;
        Ok(())
    }
    async fn check(&self, operator: &str) -> Result<String> {
        let mut rules = self.branch.syntax_rules();
        Ok(match rules.take([operator], &self.env).await { Ok(_) => format!("{} rules", rules.rules().count()), Err(e) => format!("ERR {}", format!("{e:#}").chars().take(120).collect::<String>()) })
    }
}

/// Offline after what a commit's check, or a read, brought.
#[tokio::test]
async fn zz_offline() -> Result<()> {
    for hints in [false, true] { for (what, first_reads) in [("after a commit check", false), ("after a commit check and an offline read", true)] {
        let set = set_up(7, number("N", 135)).await?;
        set.hints(hints).await;
        println!("%% hints {hints}, {what}");
        println!("%%   online raw.t0: {}", set.rows("raw.t0").await);
        println!("%%   online commit that reads app.t0: {}", set.commits(derives("own.a", "app.t0", None)?).await);
        assert!(set.dir.exists());
        std::fs::rename(&set.dir, set.dir.with_extension("away"))?;
        if first_reads { println!("%%   offline app.t0: {}", set.rows("app.t0").await); println!("%%   offline own.a: {}", set.rows("own.a").await); }
        println!("%%   offline commit that closes a cycle by unless: {}", set.commits(derives("raw.t0", "base.x", Some("app.t0"))?).await);
        println!("%%   offline check nest/a: {:?}", set.check("nest/a").await);
        println!("%%   offline app.t0: {}", set.rows("app.t0").await);
    } }
    Ok(())
}

/// Round trips on a replica in use, after a peer's commit.
#[tokio::test]
async fn zz_warm() -> Result<()> {
    for seed in 0..number("SEEDS", 6) as u64 { for rule in [true, false] {
        let set = set_up(100 + seed, number("N", 135)).await?;
        set.hints(true).await;
        let mut out = vec![];
        for act in ["check none/x", "check nest/a", "read app.t0", "peer", "check none/x", "peer", "check nest/a", "peer", "read app.t0", "peer", "read app.t1", "peer", "commit"] {
            if act == "peer" { set.peer(out.len(), rule).await?; continue }
            let work = async { match act.split_once(' ') { Some(("check", of)) => set.check(of).await, Some((_, of)) => Ok(set.rows(of).await), None => Ok(set.commits(derives("own.a", "app.t2", None)?).await) } };
            let (done, rounds) = set.env.rounds(Order::Together, work).await;
            out.push(format!("{act}={}{}", rounds.len(), match done? { e if e.contains("ERR") => e, _ => String::new() }));
        }
        println!("%% seed {seed} peer writes a {}: {}", if rule { "rule" } else { "fact" }, out.join(", "));
    } }
    Ok(())
}

/// A subscription over a rule whose body arrives after its index, goes, and
/// comes under a name that only begins as the rule's.
#[tokio::test]
async fn zz_subscribed() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::default());
    let repo = test_repo(&session, &peer).await;
    let written = repo.branch("written").open().perform(&session).await?;
    commit(&written, &session, derives("app.t0", "raw.t0", None)?).await?;
    let found: Vec<Fact> = written.claims().select(Selector::new().the(SOURCE.parse()?)).to_owned().perform(&session).await?.try_collect().await?;
    let entity = found[0].of.clone();
    let all: Facts = stored(&written, &session, &entity).await?.into_iter().map(|f| (f.the, f.of, f.is)).collect();
    let (body, index): (Facts, Facts) = all.into_iter().partition(|(the, _, _)| the.as_str() == SOURCE);
    let longer: Facts = body.iter().map(|(the, of, is)| Ok((the.clone(), format!("{of}x").parse()?, is.clone()))).collect::<Result<_>>()?;
    let branch = repo.branch("main").open().perform(&session).await?;
    let mut facts = raw("raw.t0", 20)?; facts.extend(index);
    arrive(&branch, &session, facts).await?;
    let mut subscription = branch.subscribe(titles("app.t0")?);
    let mut held: i64 = 0;
    for act in ["index alone", "a longer name", "the body", "the longer name goes", "the body goes", "the body again"] {
        let change = |facts: &Facts, assert: bool| facts.iter().cloned().map(|(the, of, is)| { let fact = Fact { the, of, is }; if assert { Instruction::Assert(fact, Cardinality::Many) } else { Instruction::Retract(fact) } }).collect::<Vec<_>>();
        let change = match act { "a longer name" => change(&longer, true), "the body" | "the body again" => change(&body, true), "the longer name goes" => change(&longer, false), "the body goes" => change(&body, false), _ => vec![] };
        if !change.is_empty() { branch.commit(stream::iter(change)).machinery().perform(&session).await?; }
        let delta = subscription.poll(&session).await?;
        let said = delta.map(|d| (d.asserted.len(), d.retracted.len()));
        if let Some((a, r)) = said { held += a as i64 - r as i64; }
        let query = branch.query(); let now = query.select(titles("app.t0")?).perform(&session).try_vec().await?.len();
        println!("%% {act}: subscription {said:?} holds {held}, a query {now}{}", if held == now as i64 { "" } else { "  DIFFER" });
    }
    Ok(())
}

/// Many bodies a peer stores beside a rule's: under names that begin as its
/// own, and under its own name.
#[tokio::test]
async fn zz_flood() -> Result<()> {
    for (what, long) in [("nothing", None), ("2,000 longer names", Some(true)), ("2,000 bodies of its own name", Some(false))] {
        let set = set_up(3, 60).await?;
        let of = derives("app.t0", "raw.t0", None)?.this();
        assert!(!stored(&set.upstream, &set.operator, &of).await?.is_empty());
        let greet = expands("nest/a", "nest/b")?;
        if let Some(long) = long {
            let mut facts: Facts = vec![];
            for at in 0..2000 { for (of, tag) in [(&of, "o"), (greet.entity(), "s")] { facts.push((SOURCE.parse()?, if long { format!("{of}{at}").parse()? } else { of.clone() }, Value::Bytes(format!("{tag}{at:0>200}").into_bytes()))); } }
            arrive(&set.upstream, &set.operator, facts).await?;
            set.upstream.push().perform(&set.operator).await?.context("push")?;
            set.branch.pull(Download::MinimalRanges).perform(&set.env).await?.context("pull")?;
        }
        set.hints(true).await; set.env.reset();
        let (rows, rounds) = set.env.rounds(Order::Together, set.rows("app.t0")).await;
        let read = (rounds.len(), rounds.iter().sum::<usize>());
        let (check, rounds) = set.env.rounds(Order::Together, set.check("nest/a")).await;
        println!("%% flood {what}: read {rows} trips/blocks {read:?}; check {} trips/blocks {:?}", check?, (rounds.len(), rounds.iter().sum::<usize>()));
    }
    Ok(())
}
