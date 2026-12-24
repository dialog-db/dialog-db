#![allow(unused_imports)]
//! review probe: trips of an unless asked in several layers, cold
use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Fact, FetchBudget, Instruction, Relation as CorpusRelation, Speculation,
    Value,
};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::rule::InduceDescriptor;
use dialog_query::{
    AttributeStatement, ConceptDescriptor, ConceptQuery, InductiveRule, Parameters, Relation, Term,
};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde_json::json; use dialog_corpus::{Entity, Statement as _}; use dialog_query::DeductiveRule; use dialog_query::query::Output as _; use crate::{memory_layer, LayerDeclaration, LayerType};

use crate::helpers::{Counting, Order, connect};
use crate::{Branch, Download, RepositoryExt as _, SiteAddress};

type Env = Counting<Peer<VolatileSpace, Session>>;
async fn cold_replica(r: usize, c: usize, few: usize) -> Result<(Env, Branch)> {
    let seed = Seed::new(1396);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-lookup"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-lookup"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(repository.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let extra: [Entity; 2] = ["memory:one".parse()?, "memory:two".parse()?];
    let (x, y) = (extra[0].clone(), extra[1].clone());
    upstream.transact(|t| { let t = t.assert(LayerDeclaration::new(x.clone(), LayerType::Branch)).assert(LayerDeclaration::new(y.clone(), LayerType::Branch)); async move { Ok::<_, crate::CommitError>(t) } }).perform(&operator).await?;
    upstream.refresh(&operator).await?; let stack = upstream.stack().perform(&operator).await?;
    for (n, l) in [memory_layer(), extra[0].clone(), extra[1].clone()].into_iter().enumerate() { let mut t = stack.transaction();
      for at in 0..r { let of: Entity = format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761)).parse()?; t = t.assert("cell/mark".parse::<Relation>()?.of(of.clone()).is(format!("{at:0>300}")).at(l.clone())); if at % (r / c) == 0 && (n == 0 || at / (r / c) < few) { t = t.assert("cell/state".parse::<Relation>()?.of(of).is("held".to_string()).at(l.clone())); } }
      t.commit().publish().perform(&operator).await?; }
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = test_session_with_peer().await;
    Provider::<Speculation>::execute(&session, ())
        .await
        .set_budget(FetchBudget::ZERO);
    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    env.reset();
    Ok((env, branch))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn trips() -> Result<()> { for (r, c, few) in [(80usize, 40usize, 2usize), (300, 40, 0), (300, 40, 2), (300, 40, 40), (600, 40, 0), (600, 40, 2), (1500, 100, 2), (1500, 300, 2), (3000, 300, 2)] {
  let var = |n: &str| json!({ "?": { "name": n } }); let f = |the: &str| json!({ "with": { "v": { "the": the, "as": "Text", "cardinality": "many", "in": var("l") } } });
  let rule: DeductiveRule = serde_json::from_value(json!({ "deduce": { "with": { "on": { "the": "out/on", "as": "Entity", "cardinality": "many" } } }, "when": [{ "assert": f("cell/state"), "where": { "this": var("this"), "v": "held", "l": var("on") } }], "unless": [{ "assert": f("cell/mark"), "where": { "this": var("this"), "l": var("on") } }] }))?;
  let answer: ConceptDescriptor = serde_json::from_value(json!({ "with": { "on": { "the": "out/on", "as": "Entity", "cardinality": "many" } } }))?;
  for one in [false, true] { let (env, branch) = cold_replica(r, c, few).await?; let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("on".into(), Term::var("on"));
    let (b, fell) = (dialog_query::BULKS.load(std::sync::atomic::Ordering::SeqCst), dialog_query::FELL.load(std::sync::atomic::Ordering::SeqCst)); dialog_query::NO_BULK.store(one, std::sync::atomic::Ordering::SeqCst);
    let (rows, rounds) = env.rounds(Order::ALL[0], async { let stack = branch.stack().perform(&env).await.unwrap(); stack.query().with(rule.clone()).select(ConceptQuery { predicate: answer.clone(), terms }).perform(&env).try_vec().await }).await; dialog_query::NO_BULK.store(false, std::sync::atomic::Ordering::SeqCst);
    println!("LT relation {r} in 3 layers, rows {} | {} | {} trips, {} blocks | answers {} | at once {} fell back {}", c + 2 * few, if one { "row by row" } else { "one read  " }, rounds.len(), rounds.iter().sum::<usize>(), rows.map(|r| r.len().to_string()).unwrap_or_else(|e| format!("{e:#}")), dialog_query::BULKS.load(std::sync::atomic::Ordering::SeqCst) - b, dialog_query::FELL.load(std::sync::atomic::Ordering::SeqCst) - fell); } } Ok(()) }
