//! review probe: round trips
use anyhow::Result; use serde_json::{Value as J, json};
use dialog_credentials::{Credential, SignerCredential}; use dialog_effects::credential::prelude::*; use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{unique_name, test_session_with_peer}; use dialog_peer::{Peer, PeerSpace, Session}; use dialog_remote_fs::FsAddress; use dialog_storage::provider::FileSystem; use dialog_storage::resource::Resource as _;
use dialog_corpus::Entity; use dialog_query::query::Output as _; use dialog_query::rule::{DeduceDescriptor, InduceDescriptor}; use dialog_query::types::Any; use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, the};
use crate::helpers::{connect, Counting}; use crate::{Branch, Download, Repository, RepositoryExt as _, SiteAddress};
struct Shared { source: Repository<SignerCredential>, main: Branch, address: SiteAddress }
impl Shared {
  async fn new<S: PeerSpace>(owner: &Peer<S, Session>, profile: &Peer<S>) -> Result<Self> {
    let source = profile.space(unique_name("shared-source")).create().perform(owner).await?; let location = Location::new(Directory::Temp, unique_name("shared-remote")); let site = FileSystem::open(&location).await?;
    source.did().credential().key("self").save(Credential::Signer(source.credential().clone())).perform(&site).await?;
    let address = SiteAddress::Fs(FsAddress::new(location)); let main = source.branch("main").open().perform(owner).await?; let origin = connect("origin", address.clone(), source.did(), owner).await?;
    main.set_upstream(origin.branch("main").open().perform(owner).await?).perform(owner).await?; Ok(Shared { source, main, address }) }
  async fn replica<S: PeerSpace>(&self, owner: &Peer<S, Session>, operator: &Peer<S, Session>, profile: &Peer<S>) -> Result<Branch> {
    let grant = self.source.access().claim(&self.source).delegate(profile.did()).perform(owner).await?; profile.access().save(grant).perform(operator).await?;
    let replica = profile.space(unique_name("shared-replica")).open().perform(operator).await?; let origin = connect("origin", self.address.clone(), self.source.did(), operator).await?;
    let branch = replica.branch("main").open().perform(operator).await?; branch.set_upstream(origin.branch("main").open().perform(operator).await?).perform(operator).await?; Ok(branch) } }
fn v(n: &str) -> J { json!({"?":{"name":n}}) }
fn reads(the: &str, is: J) -> J { json!({"assert":{"with":{"value":{"the":the,"as":"integer:"}}},"where":{"this":v("this"),"value":is}}) }
fn from(to: &str, of: &[String]) -> Result<DeductiveRule> { let when: Vec<J> = of.iter().enumerate().map(|(i, the)| reads(the, if i == 0 { v("v") } else { json!({"?":{}}) })).collect(); Ok(serde_json::from_value::<DeduceDescriptor>(json!({"deduce":[{"attribute":{"the":to,"as":"integer:"},"of":v("this"),"is":v("v")}],"when":when}))?.compile()?) }
fn induce(to: &str, on: &str, of: &str) -> Result<dialog_query::InductiveRule> { Ok(serde_json::from_value::<InduceDescriptor>(json!({"induce":{"assert":[{"attribute":{"the":to,"cardinality":"many"},"of":v("this"),"is":v("v")}]},"when":[reads(on, json!({"?":{}})), reads(of, v("v"))]}))?.compile()?) }
fn s(x: &str) -> Vec<String> { vec![x.to_string()] }
fn ask(the: &str) -> Result<ConceptQuery> { let predicate: ConceptDescriptor = serde_json::from_value(json!({"with":{"value":{"the":the,"as":"integer:"}}}))?; let mut terms = Parameters::new(); terms.insert("this".into(), Term::<Any>::var("this")); terms.insert("value".into(), Term::<Any>::var("value")); Ok(ConceptQuery { predicate, terms }) }
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn trips() -> Result<()> {
  let held: usize = std::env::var("HELD").ok().and_then(|v| v.parse().ok()).unwrap_or(300);
  let (owner, op) = test_session_with_peer().await; let shared = Shared::new(&owner, &op).await?;
  shared.main.rule_cache().uncompared.store(true, std::sync::atomic::Ordering::Relaxed); // HEAD
  let e: Entity = "id:own".parse()?;
  let mut tx = shared.main.transaction();
  for i in 0..held { tx = tx.assert(from(&format!("held.a{i}/to"), &s(&format!("held.b{i}/from")))?); }
  for i in 0..6 { tx = tx.assert(from(&format!("c/r{}", i + 1), &s(&format!("c/r{i}")))?); }
  for i in 0..8 { tx = tx.assert(from(&format!("f/s{i}"), &s(&format!("g/s{i}")))?).assert(from(&format!("g/s{i}"), &s(&format!("h/s{i}")))?); }
  for i in 0..60 { tx = tx.assert(from("hub/x", &s(&format!("hub/y{i}")))?).assert(from(&format!("pop/z{i}"), &s("pop/x"))?); }
  tx = tx.assert(from("two/x", &s("two/y"))?).assert(induce("log/i", "ev/x", "c/r6")?);
  tx.commit().publish().perform(&owner).await?;
  let mut tx = shared.main.transaction(); for i in 0..2000 { tx = tx.assert(the!("data/n").of(format!("id:{i:05}").parse::<Entity>()?).is(i as i64)); }
  tx = tx.assert(the!("c/r0").of(e.clone()).is(1i64)).assert(the!("own/old").of(e.clone()).is(1i64)); tx.commit().publish().perform(&owner).await?;
  shared.main.push().perform(&owner).await?;
  let fan: Vec<String> = (0..8).map(|i| format!("f/s{i}")).collect();
  for ahead in [false, true] { for act in 0..13 {
    let (operator, profile) = test_session_with_peer().await; let b = shared.replica(&owner, &operator, &profile).await?; b.pull(Download::MinimalRanges).perform(&operator).await?;
    b.rule_cache().uncompared.store(true, std::sync::atomic::Ordering::Relaxed); // HEAD
    let env = Counting::new(operator.clone()).in_rounds(); let env = if ahead { env } else { env.on_demand() };
    if act == 11 { b.transaction().assert(from("own/a", &s("c/r6"))?).commit().publish().perform(&operator).await?; }
    let t = b.transaction(); let mut then = "own/a";
    let (name, t) = match act {
      0 => ("fact", t.assert(the!("own/f").of(e.clone()).is(1i64))), 1 => ("retract fact", t.retract(the!("own/old").of(e.clone()).is(1i64))),
      2 => { then = "log/i"; ("fact firing induction", t.assert(the!("ev/x").of(e.clone()).is(1i64))) } 3 => ("inductive rule", t.assert(induce("log/k", "ev/y", "c/r6")?)),
      4 => { then = "two/x"; ("retract rule", t.retract(from("two/x", &s("two/y"))?)) } 5 => ("rule: chain 6", t.assert(from("own/a", &s("c/r6"))?)),
      6 => ("rule: fan 8x2", t.assert(from("own/a", &fan)?)), 7 => ("rule: reads hub of 60", t.assert(from("own/a", &s("hub/x"))?)),
      8 => { then = "pop/x"; ("rule: concludes what 60 read", t.assert(from("pop/x", &s("own/b"))?)) }
      9 => ("two rules: chain, fan", t.assert(from("own/a", &s("c/r6"))?).assert(from("own/c", &fan)?)),
      10 => { then = "c/r3"; ("rule into the chain's start", t.assert(from("c/r0", &s("own/b"))?)) }
      11 => ("fact after a rule's commit", t.assert(the!("own/f").of(e.clone()).is(1i64))),
      _ => ("facts of 50", { let mut t = t; for i in 0..50 { t = t.assert(the!("own/f").of(format!("id:{:05}", i * 37).parse::<Entity>()?).is(1i64)); } t }) };
    let r = t.commit().publish().perform(&env).await; let (blocks, _) = env.fetched_blocks(); let saved = (env.round_trips(), blocks); env.reset();
    let rows = b.select(ask(then)?).perform(&env).try_vec().await?.len(); let (blocks, _) = env.fetched_blocks(); let read = (env.round_trips(), blocks);
    println!("RT held {held} {} | {name:<30} | save {}/{} | read {}/{} | both {}/{} | {rows} {}", if ahead { "ahead " } else { "demand" }, saved.0, saved.1, read.0, read.1, saved.0 + read.0, saved.1 + read.1, if r.is_ok() { "" } else { "ERR" }); } }
  Ok(()) }
