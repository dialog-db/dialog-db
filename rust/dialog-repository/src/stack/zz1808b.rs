#![allow(warnings)]
use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_effects::archive::prelude::*;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::statement::source_attr;
use dialog_query::{AttributeQuery, DeductiveRule, Premise, Proposition, Term};
use dialog_varsig::Did;
use serde_json::json;
use crate::helpers::{Counting, arrive, filesystem_session_with_peer, reachable_blocks, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::{LayerDeclaration, LayerType, Revision};

const REPORTS: [&str; 5] = ["dialog.rule/error", "dialog.rule/invalid", "dialog.rule/quarantined", "dialog.rule/dormant", "dialog.source/invalid"];

fn facts(the: &str, layer: Option<&str>) -> Result<PremiseQuery> {
    let mut q = AttributeQuery::new(Term::from(QueryRelation::from(the.parse::<Relation>()?)), Term::<Entity>::var("of"), Term::var("is"), Term::blank(), Some(dialog_query::Cardinality::Many));
    if let Some(l) = layer { q = q.with_layer(Term::Constant(Value::Entity(l.parse()?))); }
    Ok(PremiseQuery::new(vec![Premise::Assert(Proposition::Attribute(Box::new(q)))], ["of", "is"])?)
}
fn deduce(to: &str, when: &str, unless: Option<&str>) -> Result<DeductiveRule> {
    let reads = |from: &str, value: serde_json::Value| json!({"assert": {"with": {"v": {"the": format!("doc/{from}"), "as": "boolean:"}}}, "where": {"this": {"?": {"name": "this"}}, "v": value}});
    let mut d = json!({"deduce": {"with": {"v": {"the": format!("doc/{to}"), "as": "boolean:"}}}, "when": [reads(when, json!({"?": {"name": "v"}}))]});
    if let Some(u) = unless { d["unless"] = json!([reads(u, json!(true))]); }
    Ok(serde_json::from_value::<DeductiveRuleDescriptor>(d)?.compile()?)
}
fn refused(tag: &str) -> Result<Changes> {
    let mut c = Changes::new();
    c.associate(source_attr(), format!("rule:junk{tag}").parse()?, Value::Bytes(b"no rule".to_vec()), Cardinality::Many);
    deduce(&format!("p{tag}"), "base", Some(&format!("q{tag}")))?.assert(&mut c);
    deduce(&format!("q{tag}"), &format!("p{tag}"), None)?.assert(&mut c);
    Ok(c)
}
fn said(c: &mut Changes, of: &str, is: &str) -> Result<()> { c.associate("doc/said".parse()?, of.parse()?, Value::String(is.into()), Cardinality::Many); Ok(()) }
fn short<T, E: std::fmt::Display>(r: Result<T, E>, say: impl Fn(T) -> String) -> String { match r { Ok(t) => say(t), Err(e) => format!("ERR {}", format!("{e:#}").replace(char::is_whitespace, " ").chars().take(400).collect::<String>()) } }

struct Case { repo: crate::Repository<dialog_credentials::Credential>, branch: crate::Branch, blocks: Vec<(Vec<Vec<u8>>)> }

/// `n` layers, the first `away` of them pointed at trees of another repository, whose blocks are not here.
async fn case<S: PeerSpace>((env, peer): &(Peer<S, Session>, Peer<S>), n: usize, away: usize, big: usize) -> Result<Case> {
    let other = test_repo(env, peer).await;
    let repo = test_repo(env, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let mut t = branch.transaction();
    for i in 0..n { t = t.assert(LayerDeclaration::new(format!("memory:l{i}").parse()?, LayerType::Branch)); }
    t.commit().publish().perform(env).await?;
    let mut all = refused("main")?;
    if std::env::var("WAY").is_ok_and(|way| way == "effect") { let rule: dialog_query::InductiveRule = serde_json::from_value(json!({ "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } }, "when": [
        { "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } }, "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": "doc" } } } },
        { "assert": { "with": { "note": { "the": "doc/said", "as": "text:", "in": "memory:l0" } } }, "where": { "this": { "?": { "name": "doc" } }, "note": { "?": { "name": "seen" } } } } ] }))?; rule.assert(&mut all); }
    for i in 0..300 { said(&mut all, &format!("doc:{i}"), &"m".repeat(120))?; }
    let mut blocks = Vec::new();
    let index = |did: Did| ArchiveScope::new(Subject::from(did)).index();
    for i in 0..n {
        let from = if i < away { &other } else { &repo };
        let donor = from.branch(format!("donor{i}")).open().perform(env).await?;
        let mut c = refused(&format!("l{i}"))?;
        for k in 0..big { said(&mut c, &format!("note:{i}-{k}"), &"n".repeat(120))?; }
        arrive(&donor, env, c).await?;
        let many: usize = std::env::var("COMMITS").ok().and_then(|c| c.parse().ok()).unwrap_or(0);
        for k in 0..many { let mut c = Changes::new(); for j in 0..5 { said(&mut c, &format!("note:{i}-later-{k}-{j}"), "x")?; } donor.refresh(env).await?; arrive(&donor, env, c).await?; }
        donor.refresh(env).await?;
        let with: Revision = donor.revision().unwrap();
        for (the, is) in [(branch_revision_attr(), revision_entity(&with)), (branch_tree_attr(), tree_value(&with.tree))] { all.associate(the, format!("memory:l{i}").parse()?, is, Cardinality::One); }
        if i < away {
            let root = Blake3Hash::from(*with.tree.hash());
            let mut b = Vec::new(); let mut rest = Vec::new();
            for h in reachable_blocks(env, &other.did(), [root.clone()]).await? { let bytes = index(other.did()).get(h.clone()).perform(env).await?.unwrap(); if h == root { b.push(bytes) } else { rest.push((h.as_bytes().to_vec(), bytes)) } }
            rest.sort(); b.extend(rest.into_iter().map(|r| r.1)); blocks.push(b);
        }
    }
    arrive(&branch, env, all).await?;
    branch.refresh(env).await?;
    Ok(Case { repo, branch, blocks })
}

/// Blocks come one at a time, a poll and a read after each: does the stack end with the layer read?
async fn trickle<S: PeerSpace>(pair: &(Peer<S, Session>, Peer<S>), step: usize, order: &str) -> Result<()> {
    let env = &pair.0; let c = case(pair, 1, 1, 1500).await?;
    let stack = c.branch.stack().perform(env).await?;
    let mut sub = stack.subscription(facts("dialog.rule/error", None)?);
    let mut blocks = c.blocks[0].clone(); let total = blocks.len(); if order == "root last" { blocks.reverse(); }
    let mut seen = std::collections::BTreeMap::new();
    for (k, b) in blocks.into_iter().enumerate() {
        ArchiveScope::new(Subject::from(c.repo.did())).index().put(b).perform(env).await?;
        if (k + 1) % step == 0 || k + 1 == total {
            let r = stack.query().select(facts("dialog.rule/error", None)?).perform(env).try_vec().await; let said = short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len())); *seen.entry(said.chars().take(60).collect::<String>()).or_insert(0) += 1; let _ = sub.poll(env).await;
        }
    }
    let r = stack.query().select(facts("dialog.rule/error", None)?).perform(env).try_vec().await;
    println!("trickle {order} step {step} blocks {total}: on the way {seen:?}\n   at the end the open stack: {}", short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len())));
    println!("   its poll: {} rows {}", short(sub.poll(env).await, |_| "ok".into()), sub.results().len());
    let r = stack.query().select(facts("doc/said", Some("memory:l0"))?).perform(env).try_vec().await; println!("   layer's facts: {}", short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len())));
    let mut ch = Changes::new(); said(&mut ch, "doc:new", "x")?; println!("   commit: {}", short(stack.assert(ch).perform(env).await, |_| "ok".into()));
    let r = stack.query().select(facts("dialog.rule/error", None)?).perform(env).try_vec().await; println!("   after a commit: {}", short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len())));
    let anew = c.branch.stack().perform(env).await?; let r = anew.query().select(facts("dialog.rule/error", None)?).perform(env).try_vec().await; println!("   a stack opened anew: {}", short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len())));
    Ok(())
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_trickle() -> Result<()> { for order in ["root first", "root last"] { for step in [1, 5, 100000] { trickle(&test_session_with_peer().await, step, order).await?; } } let root = tempfile::tempdir()?; println!("filesystem"); trickle(&filesystem_session_with_peer(root.path()).await?, 1, "root first").await }

/// A layer lost for good: what is refused, and what way out there is.
async fn lost<S: PeerSpace>(pair: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &pair.0; let c = case(pair, 3, 1, 50).await?;
    let stack = c.branch.stack().perform(env).await?;
    println!("set aside: {}", stack.set_aside().iter().map(|s| format!("{s:?}").chars().take(140).collect::<String>()).collect::<Vec<_>>().join(" | "));
    for the in REPORTS { for at in [None, Some("memory:"), Some("memory:l0"), Some("memory:l1")] { let r = stack.query().select(facts(the, at)?).perform(env).try_vec().await; println!("{the} in {at:?}: {}", short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len()))); } }
    let r = c.branch.query().select(facts("dialog.rule/error", None)?).perform(env).try_vec().await; println!("the branch without its stack: {}", short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len())));
    let mut gone = Changes::new(); deduce("pmain", "base", Some("qmain"))?.retract(&mut gone); println!("retract a rule of the primary: {}", short(stack.assert(gone).perform(env).await, |_| "ok".into()));
    let mut new = Changes::new(); deduce("fresh", "base", None)?.assert(&mut new); println!("write a rule: {}", short(stack.assert(new).perform(env).await, |_| "ok".into()));
    let mut un = Changes::new(); LayerDeclaration::new("memory:l0".parse()?, LayerType::Branch).retract(&mut un); println!("undeclare the lost layer: {}", short(stack.assert(un).perform(env).await, |_| "ok".into()));
    for the in REPORTS { let r = stack.query().select(facts(the, None)?).perform(env).try_vec().await; println!("then {the}: {}", short(r, |r: Vec<PremiseRow>| format!("{} rows", r.len()))); }
    Ok(())
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_lost() -> Result<()> { lost(&test_session_with_peer().await).await?; let root = tempfile::tempdir()?; println!("filesystem"); lost(&filesystem_session_with_peer(root.path()).await?).await }


fn left(report: &crate::Report) -> usize { report.entries().iter().filter(|e| matches!(e, crate::Entry::LayerUnread { .. })).count() }
/// Blocks in a random order, a read, a poll or a commit after each. What the open stack, its subscription and a stack opened anew say at the end.
#[tokio::test(flavor = "multi_thread")]
async fn zz_random() -> Result<()> {
    let root = tempfile::tempdir()?; let fs = std::env::var("DISK").is_ok();
    if fs { random(&filesystem_session_with_peer(root.path()).await?).await } else { random(&test_session_with_peer().await).await }
}
async fn random<S: PeerSpace>(pair: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &pair.0; let mut tally = std::collections::BTreeMap::new(); let mut other = std::collections::BTreeMap::new(); let (mut landed, mut refused_, mut pinged, mut fired) = (0, 0, 0, 0);
    for seed in 0..std::env::var("SEEDS").ok().and_then(|c| c.parse().ok()).unwrap_or(60u64) { let mut x = seed.wrapping_mul(0x9E3779B97F4A7C15) | 1; let mut n = |k: usize| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; ((x >> 20) % k as u64) as usize };
        let c = case(pair, std::env::var("LAYERS").ok().and_then(|c| c.parse().ok()).unwrap_or(2), std::env::var("LAYERS").ok().and_then(|c| c.parse().ok()).unwrap_or(2), 1500).await?; let stack = c.branch.stack().perform(env).await?; let mut sub = stack.subscription(facts("dialog.rule/error", None)?);
        let mut blocks: Vec<Vec<u8>> = c.blocks.iter().flatten().cloned().collect(); for i in (1..blocks.len()).rev() { let j = n(i + 1); blocks.swap(i, j); } let on = |f: &str| std::env::var("WITH").unwrap_or("own,else,join".into()).contains(f); let with_commit = on("own");
        for (k, b) in blocks.into_iter().enumerate() { ArchiveScope::new(Subject::from(c.repo.did())).index().put(b).perform(env).await?;
            if std::env::var("TRACE").is_ok() { eprintln!("FF seed {seed} block {k}"); }
            match n(5) { 0 => { let _ = stack.query().select(facts("dialog.rule/error", None)?).perform(env).try_vec().await; } 1 => { let _ = sub.poll(env).await; } 2 => { let _ = stack.query().select(facts("doc/said", Some("memory:l0"))?).perform(env).try_vec().await; }
                3 if on("join") => { let (q1, q2) = (stack.query(), stack.query()); let _ = tokio::join!(q1.select(facts("dialog.rule/error", None)?).perform(env).try_vec(), sub.poll(env), q2.select(facts("doc/said", Some("memory:l1"))?).perform(env).try_vec()); } _ => {} }
            if with_commit && n(4) == 0 { let mut ch = Changes::new(); let way = std::env::var("WAY").unwrap_or_default();
                match way.as_str() {
                    "layer" => { let mut share = Changes::new(); let at: Entity = "memory:l0".parse()?; share.associate_in(at, "doc/said".parse()?, format!("doc:new{k}").parse()?, Value::String("x".into()), Cardinality::Many); match stack.assert(share).perform(env).await { Ok(_) => landed += 1, Err(crate::CommitError::LayerUnread { .. }) => refused_ += 1, Err(error) => { *other.entry(short(Err::<(), _>(error), |_| "".into()).chars().take(80).collect::<String>()).or_insert(0) += 1; } } }
                    "effect" => { ch.associate("cmd.ping/target".parse()?, format!("cmd:{k}").parse()?, Value::Entity(format!("note:0-{}", n(1500)).parse()?), Cardinality::Many); match stack.assert(ch).perform(env).await { Ok(_) => pinged += 1, Err(error) => { refused_ += 1; let e = short(Err::<(), _>(error), |_| "".into()); *other.entry(["ZZMARKER", "waits", "UnreadLayer", "cannot read"].iter().filter(|w| e.contains(**w)).cloned().collect::<Vec<_>>().join("+") + " " + &e.chars().take(40).collect::<String>()).or_insert(0) += 1; } } }
                    _ => { said(&mut ch, &format!("doc:new{k}"), "x")?; stack.assert(ch).perform(env).await?; }
                } }
            if on("else") && n(6) == 0 { if std::env::var("TRACE").is_ok() { eprintln!("FF elsewhere"); } let mut ch = Changes::new(); said(&mut ch, &format!("doc:other{k}"), "x")?; c.branch.refresh(env).await?; arrive(&c.branch, env, ch).await?; c.branch.refresh(env).await?; } }
        if std::env::var("TRACE").is_ok() { eprintln!("FF end seed {seed}"); }
        let seen = async || { let r = stack.query().select(facts("log/seen", None)?).perform(env).try_vec().await?; anyhow::Ok(r.len()) };
        for end in ["read first", "poll first", "after a commit elsewhere"] {
            if end == "after a commit elsewhere" { let mut ch = Changes::new(); said(&mut ch, "doc:last", "x")?; c.branch.refresh(env).await?; arrive(&c.branch, env, ch).await?; c.branch.refresh(env).await?; }
            let mut polled = String::new();
            if end == "poll first" || end == "after a commit elsewhere" { polled = short(sub.poll(env).await, |_| "".into()); }
            let q = stack.query(); let r = short(q.select(facts("dialog.rule/error", None)?).perform(env).try_report().await, |(r, p)| format!("{} rows {} left", r.len(), left(&p)));
            if end == "read first" { polled = short(sub.poll(env).await, |_| "".into()); }
            let p = format!("{} {} rows {} left", polled.chars().take(90).collect::<String>(), sub.results().len(), left(sub.report()));
            let mut own = Vec::new(); for l in (0..c.blocks.len()).map(|l| ["memory:l0", "memory:l1"][l]) { own.push(short(stack.query().select(facts("doc/said", Some(l))?).perform(env).try_vec().await, |_| "reads".into()).chars().take(9).collect::<String>()); }
            let anew = c.branch.stack().perform(env).await?; let q = anew.query(); let a = short(q.select(facts("dialog.rule/error", None)?).perform(env).try_report().await, |(r, p)| format!("{} rows {} left", r.len(), left(&p)));
            if std::env::var("TRACE").is_ok() { eprintln!("FF {end} {r}"); }
            if end == "after a commit elsewhere" { let mut ch = Changes::new(); said(&mut ch, "doc:own-last", "x")?; stack.assert(ch).perform(env).await?; fired += seen().await?; }
            *tally.entry(format!("{end:<25} open stack {r} | its poll {p} | layers {own:?} | anew {a}")).or_insert(0) += 1; } }
    println!("landed {landed} refused {refused_} other {other:?} pinged {pinged} fired {fired}"); for (k, v) in tally { println!("{v:>3} {k}"); } Ok(()) }
/// Two reports and an absence of one in one query: how often a layer is named.
#[tokio::test(flavor = "multi_thread")]
async fn zz_twice() -> Result<()> { let pair = test_session_with_peer().await; let env = &pair.0; let c = case(&pair, 3, 1, 50).await?; let stack = c.branch.stack().perform(env).await?;
    let q = |the: &str, of: &str, is: &str| -> Result<Premise> { Ok(Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(Term::from(QueryRelation::from(the.parse::<Relation>()?)), Term::<Entity>::var(of), Term::var(is), Term::blank(), Some(dialog_query::Cardinality::Many)))))) };
    let two = PremiseQuery::new(vec![q("dialog.rule/error", "of", "is")?, q("dialog.rule/invalid", "of", "why")?], ["of", "is"])?;
    let s = stack.query(); let (rows, report) = s.select(two).perform(env).try_report().await?; println!("two reports: {} rows, layers left out {}: {:?}", rows.len(), left(&report), report.entries().iter().map(|e| format!("{e:?}").chars().take(120).collect::<String>()).collect::<Vec<_>>()); Ok(()) }
