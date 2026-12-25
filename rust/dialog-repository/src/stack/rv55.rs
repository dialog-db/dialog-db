//! A probe, not for merging: what a sync over layers asks a remote for.
//!
//! Every fetch, upload and request for or write of a head is held until the
//! others of its round are asked for, and a round counts as one trip
//! (`Counting::in_rounds`, with requests to the remote held as blocks are,
//! see `helpers.rs` on this branch).
//!
//! To count on another commit, cherry-pick this one onto it. Then, from
//! `rust/dialog-repository`:
//!
//! ```sh
//! SIZE=1000,3000,10000 LAYERS=1 KIND=1,2 WRITES=1,20 SEED=1,2,3 SYNCS=6 \
//!   cargo test --lib rv55_chain -- --include-ignored --nocapture > k.after
//! python3 src/stack/rv55_compare.py k.before k.after
//! ```
//!
//! `SIZE` is the notes a layer, `WRITES` the writes a side for each sync,
//! `KIND` what they write: 0 new notes, 1 held notes at random on each side,
//! 2 the same held notes on both, 3 upstream alone, 4 this replica alone.
//! `BT=1` names in `TRACE` who asks for each block of a round; take the
//! counts without it, as it slows the reads.
//!
//! The runs of the review of #1655, which are 638 syncs:
//!
//! | SIZE | LAYERS | KIND | WRITES | SEED | SYNCS |
//! |---|---|---|---|---|---|
//! | 60 | 1,3,10 | 0,1,2 | 1 | 1 to 6 | 5 |
//! | 400 | 3,10 | 0,1,2 | 1 | 1 to 4 | 5 |
//! | 60 | 40 | 0,1 | 1 | 1,2 | 3 |
//! | 2000 | 3 | 0,1 | 20 | 1,2 | 5 |
//! | 1000,3000,10000 | 1 | 1,2 | 1,20 | 1,2,3 | 6 |
//!
//! With one layer two runs give the same counts. With several, one sync
//! varies by up to 3 trips from run to run, before #1655 as after, so repeat
//! those that stand out.
//!
//! `rv55_random` compares the facts of three replicas after random writes
//! and syncs, and `rv55_away` makes each block a sync asks for unreachable.
#![allow(clippy::all, dead_code, unused)]
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Relation, Statement as _, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Claim, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use std::collections::BTreeSet;

use super::merge_history_tests::Choices;
use crate::helpers::{Counting, Failing, Fault, TRACE, connect, reachable_blocks};
use crate::{Branch, ConnectedReplica, Download, LayerDeclaration, LayerType, PeersEnv, Repository, RepositoryExt as _, SiteAddress, Stack, SyncEnv};

fn layer(at: usize) -> Entity { format!("memory:layer{at}").parse().unwrap() }
fn put(c: &mut Changes, at: Option<usize>, id: &str, is: &str, one: bool) {
    let s = AttributeStatement { the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()), of: format!("doc:{id}").parse().unwrap(), is: Value::String(format!("{is:0>400}")), cardinality: Some(if one { Cardinality::One } else { Cardinality::Many }) };
    match at { Some(at) => s.at(layer(at)).assert(c), None => s.assert(c) }
}
fn del(c: &mut Changes, at: Option<usize>, id: &str, is: &str) {
    let s = AttributeStatement { the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()), of: format!("doc:{id}").parse().unwrap(), is: Value::String(format!("{is:0>400}")), cardinality: Some(Cardinality::Many) };
    match at { Some(at) => s.at(layer(at)).retract(c), None => s.retract(c) }
}
struct World { repository: Repository<SignerCredential>, operator: Peer<VolatileSpace, Session>, address: SiteAddress }
impl World {
    async fn new(seed: &Seed) -> Result<(Self, Branch)> {
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile.space(seed.name("rv55")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
        let location = Location::new(Directory::Temp, unique_name("rv55"));
        let site = FileSystem::open(&location).await?;
        repository.did().credential().key("self").save(Credential::Signer(repository.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let branch = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        branch.set_upstream(served).perform(&operator).await?;
        Ok((Self { repository, operator, address }, branch))
    }
    async fn joined(&self, seed: &Seed, n: u64) -> Result<(Branch, Peer<VolatileSpace, Session>)> {
        let (session, peer) = Seed::new(seed.value() * 1000 + 7 + n).session_with_peer().await;
        peer.access().save(self.repository.access().claim(&self.repository).delegate(peer.did()).perform(&self.operator).await?).perform(&session).await?;
        let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
        let origin = connect("origin", self.address.clone(), self.repository.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        Ok((branch, session))
    }
}
async fn declare(b: &Branch, layers: usize, op: &Peer<VolatileSpace, Session>) -> Result<()> {
    for at in 0..layers { b.transaction().assert(LayerDeclaration::new(layer(at), LayerType::Branch)).commit().publish().perform(op).await?; b.refresh(op).await?; }
    Ok(())
}
async fn facts<E: crate::StackEnv + dialog_common::ConditionalSync + 'static>(stack: &Stack, layers: usize, env: &E) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for at in 0..=layers {
        let q = AttributeQuery::from(Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>()?)).of(Term::<Entity>::var("e")).is(Term::<String>::var("v")));
        let l = if at == layers { "db:primary".parse()? } else { layer(at) };
        if at == layers { continue; }
        let claims: Vec<Claim> = stack.query().select(q.with_layer(Term::Constant(Value::Entity(l)))).perform(env).try_vec().await?;
        out.extend(claims.iter().map(|c| format!("{at} {} {}", c.of(), format!("{:?}", c.is()).trim_start_matches("String(\"").trim_start_matches('0'))));
    }
    out.sort();
    Ok(out)
}
fn digest(f: &[String]) -> String { use std::hash::{Hash, Hasher}; let mut h = std::collections::hash_map::DefaultHasher::new(); f.hash(&mut h); format!("{}#{:x}", f.len(), h.finish()) }
fn var(n: &str, d: &str) -> Vec<usize> { std::env::var(n).unwrap_or(d.into()).split(',').map(|x| x.parse().unwrap()).collect() }

/// kind: 0 new notes, 1 write over held ones apart, 2 the same held ones both sides, 3 only upstream writes, 4 only ours
async fn chain(size: usize, writes: usize, layers: usize, kind: usize, value: u64, syncs: usize) -> Result<()> {
    let seed = Seed::new(value); let _e: entropy::Seeded = seed.entropy();
    let (world, up) = World::new(&seed).await?; let op = &world.operator;
    declare(&up, layers, op).await?;
    let ustack = up.stack().perform(op).await?;
    let mut c = Changes::new();
    for at in 0..layers { for id in 0..size { put(&mut c, Some(at), &format!("held-{id}"), &format!("{id}"), true); } }
    ustack.transaction().integrate(c).commit().publish().perform(op).await?;
    ustack.sync(Download::MinimalRanges).perform(op).await?;
    let (b, session) = world.joined(&seed, 0).await?;
    let env = Counting::new(session).in_rounds();
    b.pull(Download::MinimalRanges).perform(&env).await?;
    let stack = b.stack().perform(&env).await?;
    let mut r = Choices(value ^ 0x55);
    for n in 0..syncs {
        let write = |who: &str, r: &mut Choices, kind: usize| { let mut c = Changes::new(); for w in 0..writes { let id = match kind { 0 | 3 | 4 => format!("{who}-{n}-{}", r.below(1 << 30)), 1 => format!("held-{}", r.below(size)), _ => format!("held-{}", (n * 37 + w * 97) % size) }; for at in 0..layers { put(&mut c, Some(at), &id, &format!("{who}-{n}-{w}"), true); } } c };
        if kind != 3 { stack.transaction().integrate(write("ours", &mut r, kind)).commit().publish().perform(&env).await?; }
        if kind != 4 { ustack.transaction().integrate(write("theirs", &mut r, kind)).commit().publish().perform(op).await?; ustack.sync(Download::MinimalRanges).perform(op).await?; }
        env.reset(); TRACE.lock().unwrap().clear();
        stack.sync(Download::MinimalRanges).perform(&env).await?;
        let (blocks, bytes) = env.fetched_blocks(); let trips = env.round_trips();
        let trace = TRACE.lock().unwrap().join(" | ");
        println!("CHAIN size={size} writes={writes} layers={layers} kind={kind} seed={value} sync={n} trips={trips} blocks={blocks} bytes={bytes} TRACE {trace}");
        if kind != 4 { ustack.sync(Download::MinimalRanges).perform(op).await?; }
    }
    env.reset();
    let f = facts(&stack, layers, &env).await?; let trips = env.round_trips();
    println!("END size={size} writes={writes} layers={layers} kind={kind} seed={value} facts={} root={} readtrips={trips}", digest(&f), stack.primary().revision().map(|r| format!("{:?}", r.tree)).unwrap_or_default());
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn rv55_chain() -> Result<()> {
    for size in var("SIZE", "60") { for writes in var("WRITES", "1") { for layers in var("LAYERS", "1") { for kind in var("KIND", "0") { for seed in var("SEED", "1") {
        if let Err(e) = Box::pin(chain(size, writes, layers, kind, seed as u64, var("SYNCS", "8")[0])).await { println!("CHAIN FAILED {size} {writes} {layers} {kind} {seed}: {e:?}"); }
    } } } } }
    Ok(())
}
/// Three replicas over two layers, one warm and two that hold part.
async fn random(value: u64) -> Result<()> {
    let seed = Seed::new(value + 5000); let _e: entropy::Seeded = seed.entropy();
    let mut r = Choices(value); let layers = 1 + r.below(2); let held = [3, 40, 250][r.below(3)];
    let (world, up) = World::new(&seed).await?; let op = &world.operator;
    declare(&up, layers, op).await?;
    let first = up.stack().perform(op).await?;
    let mut c = Changes::new();
    for at in 0..layers { for id in 0..held { put(&mut c, Some(at), &format!("h{id}"), "base", true); } }
    first.transaction().integrate(c).commit().publish().perform(op).await?;
    first.sync(Download::MinimalRanges).perform(op).await?;
    let mut all = vec![(first, op.clone())];
    for n in 0..2 { let (b, s) = world.joined(&seed, n).await?; b.pull(Download::MinimalRanges).perform(&s).await?; all.push((b.stack().perform(&s).await?, s)); }
    for step in 0..22 {
        let at = r.below(3); let (stack, env) = &all[at];
        if r.below(5) < 3 {
            let mut c = Changes::new();
            for _ in 0..1 + r.below(4) {
                let l = if r.below(8) == 0 { None } else { Some(r.below(layers)) }; let id = format!("h{}", r.below(held.min(6)) * (held / held.min(6))); let is = ["base", "one", "two", "three"][r.below(4)];
                match r.below(4) { 0 => del(&mut c, l, &id, is), 1 => put(&mut c, l, &id, is, false), _ => put(&mut c, l, &id, is, true) }
            }
            let done = stack.transaction().integrate(c).commit().publish().perform(env).await;
            println!("R {value} {step} write {at} {:?}", done.is_ok());
        } else {
            let done = stack.sync(Download::MinimalRanges).perform(env).await;
            println!("R {value} {step} sync {at} {:?}", done.as_ref().map_err(|e| e.to_string()));
        }
        println!("R {value} {step} facts {} root {:?}", digest(&facts(stack, layers, env).await?), stack.primary().revision().map(|r| r.tree));
    }
    for _ in 0..4 { for (stack, env) in &all { stack.sync(Download::MinimalRanges).perform(env).await?; } }
    let mut ends = BTreeSet::new();
    for (stack, env) in &all { ends.insert(digest(&facts(stack, layers, env).await?)); }
    println!("R {value} END {} {ends:?}", if ends.len() == 1 { "ONE" } else { "APART" });
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn rv55_random() -> Result<()> {
    let (from, many) = (var("FROM", "1")[0], var("MANY", "10")[0]);
    for v in from..from + many { if let Err(e) = Box::pin(random(v as u64)).await { println!("R {v} FAILED {e:?}"); } }
    Ok(())
}
/// One block of our own layer is damaged in the local store.
#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn rv55_damaged() -> Result<()> {
    for fault in [Fault::Corrupt, Fault::Fails, Fault::Absent] {
        let mut at = 0; let (mut ok, mut bad) = (0, 0); let mut why = BTreeSet::new();
        loop {
            let seed = Seed::new(3); let _e: entropy::Seeded = seed.entropy();
            let (world, up) = World::new(&seed).await?; let op = &world.operator;
            declare(&up, 1, op).await?;
            let us = up.stack().perform(op).await?;
            let mut c = Changes::new(); for id in 0..400 { put(&mut c, Some(0), &format!("held-{id}"), &format!("{id}"), true); }
            us.transaction().integrate(c).commit().publish().perform(op).await?; us.sync(Download::MinimalRanges).perform(op).await?;
            let (b, s) = world.joined(&seed, 0).await?; b.pull(Download::MinimalRanges).perform(&s).await?;
            let stack = b.stack().perform(&s).await?;
            let mut c = Changes::new(); put(&mut c, Some(0), "ours", "ours", true); put(&mut c, Some(0), "held-5", "ours", true);
            stack.transaction().integrate(c).commit().publish().perform(&s).await?;
            let mut c = Changes::new(); put(&mut c, Some(0), "theirs", "theirs", true); put(&mut c, Some(0), "held-300", "theirs", true);
            us.transaction().integrate(c).commit().publish().perform(op).await?; us.sync(Download::MinimalRanges).perform(op).await?;
            let _ = facts(&stack, 1, &s).await?;
            let revs = stack.durables().resolve(stack.primary().revision().as_ref(), &s).await?;
            let root = dialog_common::Blake3Hash::from(*revs.revisions[0].clone().context("rev")?.tree.hash());
            let mut blocks: Vec<_> = reachable_blocks(&s, &world.repository.did(), [root]).await?.into_iter().collect(); blocks.sort();
            if at >= blocks.len() { println!("DAMAGED {fault:?}: of {} blocks of ours, the sync goes on for {ok}, fails for {bad}: {why:?}", blocks.len()); break; }
            let env = Failing::new(s.clone()); env.fault(blocks[at].clone(), fault);
            match stack.sync(Download::MinimalRanges).perform(&env).await { Ok(()) => ok += 1, Err(e) => { bad += 1; why.insert(format!("{at}")); } }
            at += 1;
        }
    }
    Ok(())
}

/// Two layers and the primary: each block the sync asks for, away once.
#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn rv55_away() -> Result<()> {
    let layers = var("LAYERS", "3")[0]; let size = var("SIZE", "60")[0];
    let mut nodes: Vec<dialog_common::Blake3Hash> = vec![]; let mut at = 0usize; let mut clean = String::new();
    let (mut ok, mut failed, mut apart) = (0, 0, 0); let mut late = std::collections::BTreeMap::<String, usize>::new();
    loop {
        let seed = Seed::new(3); let _e: entropy::Seeded = seed.entropy();
        let (world, up) = World::new(&seed).await?; let op = &world.operator;
        declare(&up, layers, op).await?;
        let us = up.stack().perform(op).await?;
        let mut c = Changes::new(); for l in 0..layers { for id in 0..size { put(&mut c, Some(l), &format!("held-{id}"), &format!("{id}"), true); } }
        us.transaction().integrate(c).commit().publish().perform(op).await?; us.sync(Download::MinimalRanges).perform(op).await?;
        let (b, s) = world.joined(&seed, 0).await?; b.pull(Download::MinimalRanges).perform(&s).await?;
        let stack = b.stack().perform(&s).await?;
        for l in 0..layers { let mut c = Changes::new(); put(&mut c, Some(l), &format!("held-{}", 5 + l), "ours", true); stack.transaction().integrate(c).commit().publish().perform(&s).await?;
            let mut c = Changes::new(); put(&mut c, Some(l), &format!("held-{}", 30 + l), "theirs", true); us.transaction().integrate(c).commit().publish().perform(op).await?; }
        us.sync(Download::MinimalRanges).perform(op).await?;
        let count = Counting::new(s.clone()).in_rounds(); let env = Failing::new(count.clone());
        if at > 0 { env.fault(nodes[at - 1].clone(), Fault::Away); }
        let before = facts(&stack, layers, &s).await.map(|f| digest(&f)); let head = stack.primary().revision();
        let _ = before;
        let done = stack.sync(Download::MinimalRanges).perform(&env).await;
        let hit = env.failed();
        let (first, _) = count.fetched_blocks(); let trips = count.round_trips();
        env.heal(); count.reset();
        if at == 0 {
            done?; nodes = env.asked().into_iter().collect(); nodes.sort();
            clean = digest(&facts(&stack, layers, &s).await?); println!("AWAY clean {clean} asked {} blocks {first} trips {trips}", nodes.len());
        } else {
            if done.is_err() { failed += 1 } else { ok += 1 }
            stack.sync(Download::MinimalRanges).perform(&env).await?;
            let (again, _) = count.fetched_blocks();
            us.sync(Download::MinimalRanges).perform(op).await?; stack.sync(Download::MinimalRanges).perform(&s).await?;
            let f = digest(&facts(&stack, layers, &s).await?); let u = digest(&facts(&us, layers, op).await?);
            if f != clean || u != clean { apart += 1; println!("AWAY {at} APART {f} {u}"); }
            if done.is_err() { *late.entry(format!("hits {hit} first {first}/{trips} then {again}/{}", count.round_trips())).or_default() += 1; }
        }
        at += 1; if at > nodes.len() { break; }
    }
    println!("AWAY layers {layers} size {size}: went on {ok}, failed {failed}, apart {apart}");
    for (k, n) in late { println!("  {n} x {k}"); }
    Ok(())
}
