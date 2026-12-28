//! Review of the port of #2015.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn name(at: usize) -> Entity { format!("memory:l{at}").parse().expect("an entity") }
fn note_in(text: &str, layer: usize) -> impl Statement + use<> {
    dialog_query::the!("doc/note").of("doc:1".parse::<Entity>().expect("an entity")).is(text.to_string()).at(name(layer))
}
async fn held_in<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>, layer: usize) -> Result<Vec<String>> {
    let the = Term::<Relation>::from(Relation::from("doc/note".parse::<dialog_corpus::Relation>()?));
    let query = AttributeQuery::from(the.of(Term::<Entity>::var("e")).is(Term::<String>::var("v")))
        .with_layer(Term::Constant(dialog_corpus::Value::Entity(name(layer))));
    let claims: Vec<Claim> = stack.query().select(query).perform(env).try_vec().await?;
    let mut rows: Vec<String> = claims.iter().map(|claim| format!("{:?}", claim.is).replace("String(", "").replace(['"', ')'], "")).collect();
    rows.sort();
    Ok(rows)
}
async fn two<S: PeerSpace>(env: &Peer<S, Session>, peer: &Peer<S>, layers: usize) -> Result<(Stack, Stack)> {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut stacks = Vec::new();
    for who in ["theirs", "ours"] {
        let branch = repo.branch(who).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        let mut transaction = branch.transaction();
        for at in 0..layers { transaction = transaction.assert(LayerDeclaration::new(name(at), LayerType::Branch)); }
        transaction.commit().publish().perform(env).await?;
        branch.refresh(env).await?;
        let stack = branch.stack().perform(env).await?;
        for at in 0..layers { stack.assert(note_in(who, at)).perform(env).await?; }
        if who == "theirs" { branch.push().perform(env).await?; }
        stacks.push(stack);
    }
    let ours = stacks.pop().expect("two"); Ok((ours, stacks.pop().expect("two")))
}

type Env<S> = Peer<S, Session>;
/// Commits `n<i>` under the reads `at` names, each counted from the one before.
fn arm<S: PeerSpace>(interposing: &Interposing<Env<S>>, stack: Stack, at: Vec<u64>, landed: Arc<AtomicUsize>, into: Option<usize>)
where Env<S>: Clone {
    let Some((first, rest)) = at.split_first().map(|(f, r)| (*f, r.to_vec())) else { return };
    let again = interposing.clone();
    interposing.under(Under::NodeRead, first, move |env| Box::pin(async move {
        let i = landed.load(Ordering::SeqCst);
        let done = match into {
            Some(layer) => stack.assert(note_in(&format!("n{i}"), layer)).perform(env).await.map(|_| ()),
            None => stack.assert(dialog_query::the!("p/x").of("doc:9".parse::<Entity>().expect("e")).is(format!("n{i}"))).perform(env).await.map(|_| ()),
        };
        match done { Ok(()) => { landed.fetch_add(1, Ordering::SeqCst); } Err(error) if format!("{error:?}").contains("Lock error") => {} Err(error) => panic!("the commit lands: {error:?}") }
        arm(&again, stack, rest, landed, into);
    }));
}
fn wanted(more: usize) -> Vec<String> {
    let mut all = vec!["ours".to_string(), "theirs".to_string()];
    all.extend((0..more).map(|i| format!("n{i}")));
    all.sort();
    all
}


/// What each layer holds here, opened anew, and at the peer once both synced.
async fn whole<S: PeerSpace>(ours: &Stack, theirs: &Stack, env: &Env<S>, layers: usize, into: Option<usize>, more: usize, synced: bool, label: &str) -> Result<usize> {
    let mut wrong = 0;
    for when in ["here", "anew", "here later", "anew later", "peer"] {
        let anew;
        let stack = match when {
            "here" => ours,
            "here later" => { ours.sync(Download::MinimalRanges).perform(env).await?; ours }
            "peer" => { theirs.sync(Download::MinimalRanges).perform(env).await?; anew = theirs.primary().stack().perform(env).await?; &anew }
            _ => { anew = ours.primary().stack().perform(env).await?; &anew }
        };
        for layer in 0..layers {
            let holds = held_in(stack, env, layer).await?;
            let want = wanted(if into == Some(layer) { more } else { 0 });
            let fine = if synced || when.ends_with("later") || when == "peer" { holds == want } else { want.iter().filter(|w| *w != "theirs").all(|w| holds.contains(w)) };
            if !fine { wrong += 1; println!("ZG {label} layer {layer} {when} {}: {holds:?} WRONG", if synced { "ok" } else { "failed" }); }
        }
    }
    Ok(wrong)
}

/// Two commits at pairs of reads, by the syncing handle or by another.
async fn pairs<S: PeerSpace>(env: &Env<S>, peer: &Peer<S>, label: &str, sparse: usize) -> Result<()> where Env<S>: Clone {
    for other in [false, true] { for layers in [1usize, 3] { for into in [Some(0), Some(layers - 1), None] {
        if layers == 1 && into == Some(layers - 1) && into != Some(0) { continue; }
        let (mut runs, mut wrong, mut both, mut errors) = (0, 0, 0, std::collections::BTreeMap::<String, usize>::new());
        for first in (1..500).step_by(if layers == 1 { 2 * sparse } else { 9 * sparse }) {
            let mut any = false;
            for then in [1u64, 2, 5, 13, 34, 89] {
                let (ours, theirs) = two(env, peer, layers).await?;
                let writer = if other { ours.primary().stack().perform(env).await? } else { ours.clone() };
                let interposing = Interposing::new(env.clone());
                let landed = Arc::new(AtomicUsize::new(0));
                arm(&interposing, writer, vec![first as u64, then], landed.clone(), into);
                let synced = ours.sync(Download::MinimalRanges).perform(&interposing).await;
                let more = landed.load(Ordering::SeqCst);
                any |= more > 0; both += usize::from(more == 2); runs += 1;
                interposing.disarm();
                if let Err(error) = &synced { *errors.entry(format!("{error:?}").chars().take(38).collect()).or_default() += 1; }
                if other { ours.refresh(env).await?; }
                wrong += usize::from(whole(&ours, &theirs, env, layers, into, more, synced.is_ok(), &format!("{label} other {other} layers {layers} into {into:?} at {first}+{then}")).await? > 0);
            }
            if !any { break; }
        }
        println!("ZG {label} pairs other {other} layers {layers} into {into:?}: runs {runs} both {both} broken {wrong} errors {errors:?}");
    } } }
    Ok(())
}

/// A commit under every `every`-th read, for as long as the sync goes on.
async fn storm<S: PeerSpace>(env: &Env<S>, peer: &Peer<S>, label: &str) -> Result<()> where Env<S>: Clone {
    for into in [Some(0), None] { for every in [1u64, 2, 4, 8, 16, 32] { for skip in [1u64, 15, 20, 30, 60, 90] {
        let (ours, theirs) = two(env, peer, 1).await?;
        let interposing = Interposing::new(env.clone());
        let landed = Arc::new(AtomicUsize::new(0));
        let mut at = vec![skip];
        at.extend(std::iter::repeat_n(every, 60));
        arm(&interposing, ours.clone(), at, landed.clone(), into);
        let synced = ours.sync(Download::MinimalRanges).perform(&interposing).await;
        interposing.disarm();
        let more = landed.load(Ordering::SeqCst);
        let bad = whole(&ours, &theirs, env, 1, into, more, synced.is_ok(), &format!("{label} storm into {into:?} every {every} from {skip}")).await?;
        println!("ZG {label} storm into {into:?} every {every} from {skip}: landed {more}, {}; broken {bad}", synced.map_or_else(|e| format!("{e:?}").chars().take(60).collect::<String>(), |()| "ok".into()));
    } } }
    Ok(())
}

/// Two syncs of one stack at once, with a commit under each read in turn.
async fn at_once<S: PeerSpace>(env: &Env<S>, peer: &Peer<S>, label: &str) -> Result<()> where Env<S>: Clone {
    let mut tally = std::collections::BTreeMap::<String, usize>::new();
    for commit in [false, true] { for at in (1..=if commit { 180u64 } else { 1 }).step_by(2) { for two_handles in [false, true] {
        let (ours, theirs) = two(env, peer, 2).await?;
        let other = if two_handles { ours.primary().stack().perform(env).await? } else { ours.clone() };
        let (one, second) = (Interposing::new(env.clone()), Interposing::new(env.clone()));
        let landed = Arc::new(AtomicUsize::new(0));
        if commit { arm(&one, ours.clone(), vec![at], landed.clone(), Some(1)); }
        let (a, b) = futures_util::join!(ours.sync(Download::MinimalRanges).perform(&one), other.sync(Download::MinimalRanges).perform(&second));
        one.disarm();
        let more = landed.load(Ordering::SeqCst);
        let say = |r: &std::result::Result<(), SyncError>| r.as_ref().map_or_else(|e| format!("{e:?}").chars().take(38).collect::<String>(), |()| "ok".into());
        ours.refresh(env).await?;
        let bad = whole(&ours, &theirs, env, 2, Some(1), more, a.is_ok() && b.is_ok(), &format!("{label} at once handles {two_handles} at {at}")).await?;
        *tally.entry(format!("commit {commit} handles {two_handles} broken {}: {} | {}", bad > 0, say(&a), say(&b))).or_default() += 1;
    } } }
    for (what, many) in tally { println!("ZG {label} at once {many} x {what}"); }
    Ok(())
}

#[dialog_common::test]
async fn zz_pairs() -> Result<()> { let (s, p) = test_session_with_peer().await; pairs(&s, &p, "volatile", 1).await }
#[dialog_common::test]
async fn zz_pairs_fs() -> Result<()> { let root = tempfile::tempdir()?; let (s, p) = filesystem_session_with_peer(root.path()).await?; pairs(&s, &p, "fs", 3).await }
#[dialog_common::test]
async fn zz_storm() -> Result<()> { let (s, p) = test_session_with_peer().await; storm(&s, &p, "volatile").await }
#[dialog_common::test]
async fn zz_once() -> Result<()> { let (s, p) = test_session_with_peer().await; at_once(&s, &p, "volatile").await }
#[dialog_common::test]
async fn zz_once_fs() -> Result<()> { let root = tempfile::tempdir()?; let (s, p) = filesystem_session_with_peer(root.path()).await?; at_once(&s, &p, "fs").await }

/// A sync that gave up, or a plain pull; then a commit into the layer or none;
/// then which syncs make it whole, here and at the peer.
#[dialog_common::test]
async fn zz_after() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let env = &env;
    for left in ["gave up", "plain pull"] { for skip in [20u64, 30, 60, 90] { for commit in ["none", "ours", "peer", "both"] { for first in ["ours", "peer"] {
        let (ours, theirs) = two(env, &peer, 1).await?;
        if left == "gave up" {
            let interposing = Interposing::new(env.clone());
            let mut at = vec![skip]; at.extend(std::iter::repeat_n(16, 60));
            arm(&interposing, ours.clone(), at, Arc::new(AtomicUsize::new(0)), None);
            let synced = ours.sync(Download::MinimalRanges).perform(&interposing).await;
            interposing.disarm();
            if synced.is_ok() { println!("ZG after: did not give up from {skip}"); continue; }
        } else { ours.primary().pull(Download::MinimalRanges).perform(env).await?; }
        ours.refresh(env).await?;
        let mut want = vec!["ours".to_string(), "theirs".to_string()];
        let mut says = vec![format!("{:?}", held_in(&ours, env, 0).await?)];
        if ["ours", "both"].contains(&commit) { ours.assert(note_in("later", 0)).perform(env).await?; want.push("later".into()); }
        if ["peer", "both"].contains(&commit) { theirs.assert(note_in("later peer", 0)).perform(env).await?; want.push("later peer".into()); }
        want.sort();
        for round in 0..3 { for who in if first == "ours" { ["ours", "peer"] } else { ["peer", "ours"] } {
            let stack = if who == "ours" { &ours } else { &theirs };
            let done = stack.sync(Download::MinimalRanges).perform(env).await;
            let anew = stack.primary().stack().perform(env).await?;
            let holds = held_in(&anew, env, 0).await?;
            says.push(format!("{who}{round} {}{}", if holds == want { "whole".into() } else { format!("{holds:?}") }, if done.is_ok() { "" } else { " (failed)" }));
        } }
        let last = says.iter().rev().take(2).all(|say| say.contains("whole"));
        println!("ZG after {left} {skip} commit {commit} first {first}: {} {}", if last { "ends whole" } else { "ENDS WRONG" }, says.join("; "));
        if left == "plain pull" && skip == 20 { continue; }
    } } } }
    Ok(())
}

/// Three replicas of one space. Each writes notes into the layer, pulls plainly,
/// pushes, syncs, or begins a sync that is overtaken until it gives up. Then all
/// sync three rounds, and every note is held by each, asked anew.
#[dialog_common::test]
async fn zz_random() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let env = &env;
    let base: u64 = std::env::var("ZR_FROM").ok().and_then(|it| it.parse().ok()).unwrap_or(0);
    let many: u64 = std::env::var("ZR_MANY").ok().and_then(|it| it.parse().ok()).unwrap_or(100);
    let mut lost = 0; let mut gave_up = 0; let mut done = std::collections::BTreeMap::<String, usize>::new();
    for run in base..base + many {
        let mut state = run.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x51ED;
        let mut next = move |below: u64| { state ^= state << 13; state ^= state >> 7; state ^= state << 17; (state >> 11) % below };
        let repo = test_repo(env, &peer).await;
        let upstream = repo.branch("upstream").open().perform(env).await?;
        let mut stacks: Vec<Stack> = Vec::new();
        for who in ["a", "b", "c"] {
            let branch = repo.branch(who).open().perform(env).await?;
            branch.set_upstream(&upstream).perform(env).await?;
            branch.transaction().assert(LayerDeclaration::new(name(0), LayerType::Branch)).commit().publish().perform(env).await?;
            branch.refresh(env).await?;
            stacks.push(branch.stack().perform(env).await?);
        }
        stacks[0].primary().push().perform(env).await?;
        let mut want: Vec<String> = Vec::new(); let mut steps: Vec<String> = Vec::new();
        for at in 0..14 {
            let who = next(3) as usize; let stack = &stacks[who];
            // `all`: every way. `once`: no plain pull, and a sync is overtaken by one
            // commit only. `quiet`: writes, pushes and syncs nobody overtakes.
            let mode = std::env::var("ZR_MODE").unwrap_or("all".into());
            let step = match (next(10), mode.as_str()) { (4 | 5, "once" | "quiet") => 7, (8 | 9, "quiet") => 7, (step, _) => step };
            let what = match step {
                0..=3 => { let text = format!("n{at}"); stack.refresh(env).await?; stack.assert(note_in(&text, 0)).perform(env).await?; want.push(text); "write" }
                4 | 5 => { let ok = stack.primary().pull(Download::MinimalRanges).perform(env).await.is_ok(); stack.refresh(env).await?; if ok { "pull" } else { "pull failed" } }
                6 => { if stack.primary().push().perform(env).await.is_ok() { "push" } else { "push failed" } }
                7 => { let ok = stack.sync(Download::MinimalRanges).perform(env).await.is_ok(); stack.refresh(env).await?; if ok { "sync" } else { "sync failed" } }
                _ => {
                    let interposing = Interposing::new(env.clone());
                    let mut under = vec![10 + next(80)]; if mode == "all" { under.extend(std::iter::repeat_n(16, 60)); }
                    // Half of the overtaking commits write a note into the layer itself.
                    let start = 1000 + at as usize * 100; let landed = Arc::new(AtomicUsize::new(start));
                    let into = if next(2) == 0 { Some(0) } else { None };
                    arm(&interposing, stack.clone(), under, landed.clone(), into);
                    let ok = stack.sync(Download::MinimalRanges).perform(&interposing).await.is_ok();
                    interposing.disarm(); stack.refresh(env).await?;
                    if into.is_some() { for i in start..landed.load(Ordering::SeqCst) { want.push(format!("n{i}")); } }
                    if ok { "overtaken sync" } else { gave_up += 1; "gave up" }
                }
            };
            *done.entry(what.into()).or_default() += 1;
            steps.push(format!("{} {what}", ["a", "b", "c"][who]));
        }
        for _ in 0..3 { for stack in &stacks { stack.sync(Download::MinimalRanges).perform(env).await?; } }
        want.sort();
        for (at, stack) in stacks.iter().enumerate() {
            let anew = stack.primary().stack().perform(env).await?;
            let holds = held_in(&anew, env, 0).await?;
            if holds != want { lost += 1; println!("ZG random run {run} at {}: {holds:?} of {want:?} WRONG after {}", ["a", "b", "c"][at], steps.join(", ")); }
        }
    }
    println!("ZG random {} {many} runs from {base}: wrong {lost}, gave up {gave_up}, {done:?}", std::env::var("ZR_MODE").unwrap_or("all".into()));
    Ok(())
}

/// A sync broken off while it waits for its `at`-th read, by dropping it; then
/// each side writes one note, or only one does; then three rounds of syncs.
#[dialog_common::test]
async fn zz_halfway() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let env = &env;
    let mut tally = std::collections::BTreeMap::<String, usize>::new();
    for at in (1..200u64).step_by(3) { for commit in ["ours", "peer", "both"] { for first in ["ours", "peer"] {
        let (ours, theirs) = two(env, &peer, 1).await?;
        let interposing = Interposing::new(env.clone());
        let told = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let tell = told.clone();
        interposing.under(Under::NodeRead, at, move |_env| Box::pin(async move { tell.store(true, Ordering::SeqCst); std::future::pending::<()>().await }));
        let broken = {
            let syncing = std::pin::pin!(ours.sync(Download::MinimalRanges).perform(&interposing));
            matches!(futures_util::future::select(syncing, std::pin::pin!(std::future::poll_fn(|context| {
                if told.load(Ordering::SeqCst) { std::task::Poll::Ready(()) } else { context.waker().wake_by_ref(); std::task::Poll::Pending }
            }))).await, futures_util::future::Either::Right(_))
        };
        interposing.disarm();
        if !broken { *tally.entry("not reached".into()).or_default() += 1; continue; }
        ours.refresh(env).await?;
        let elected = held_in(&ours, env, 0).await?;
        let mut want = vec!["ours".to_string(), "theirs".to_string()];
        if ["ours", "both"].contains(&commit) { ours.assert(note_in("later", 0)).perform(env).await?; want.push("later".into()); }
        if ["peer", "both"].contains(&commit) { theirs.assert(note_in("later peer", 0)).perform(env).await?; want.push("later peer".into()); }
        want.sort();
        for _ in 0..3 { for who in if first == "ours" { [&ours, &theirs] } else { [&theirs, &ours] } { who.sync(Download::MinimalRanges).perform(env).await?; } }
        let mut whole = true;
        for who in [&ours, &theirs] { let anew = who.primary().stack().perform(env).await?; whole &= held_in(&anew, env, 0).await? == want; }
        *tally.entry(format!("commit {commit} read {elected:?} {}", if whole { "whole" } else { "LOST" })).or_default() += 1;
    } } }
    for (what, many) in tally { println!("ZG halfway {many} x {what}"); }
    Ok(())
}

/// Many syncs of one space, on the filesystem: what the process holds after each
/// few hundred. `ZO_KIND` is `idle` (nothing written), `last` (each side writes one
/// value over the one before) or `notes` (each side adds a note).
#[dialog_common::test]
async fn zz_one_space() -> Result<()> {
    fn held() -> u64 {
        std::fs::read_to_string("/proc/self/status").unwrap_or_default().lines()
            .find_map(|line| line.strip_prefix("VmRSS:").and_then(|it| it.trim().trim_end_matches(" kB").parse().ok())).unwrap_or(0)
    }
    let kind = std::env::var("ZO_KIND").unwrap_or("last".into());
    let many: usize = std::env::var("ZO_MANY").ok().and_then(|it| it.parse().ok()).unwrap_or(3000);
    let root = tempfile::tempdir()?;
    let (env, peer) = filesystem_session_with_peer(root.path()).await?;
    let env = &env;
    let (ours, theirs) = two(env, &peer, 1).await?;
    println!("ZO {kind} 0 {} kB", held());
    for at in 1..=many {
        for (who, stack) in [("ours", &ours), ("theirs", &theirs)] {
            match kind.as_str() {
                "idle" => {}
                "last" => { stack.assert(dialog_query::the!("p/x").of("doc:9".parse::<Entity>()?).is(format!("{who}{at}")).cardinality(dialog_query::Cardinality::One)).perform(env).await?; }
                _ => { stack.assert(note_in(&format!("{who}{at}"), 0)).perform(env).await?; }
            }
            stack.sync(Download::MinimalRanges).perform(env).await?;
        }
        if at % 250 == 0 { println!("ZO {kind} {} {} kB", at * 2, held()); }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq)]
enum Step { Write(usize), Pull(usize), Push(usize), Sync(usize), Over(usize, u64, bool) }

/// Every claim a replica's primary holds of the layer: revision, tree, elected or not.
async fn claims_of<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>, seen: &mut std::collections::BTreeMap<String, (String, Vec<String>)>) -> Result<String> {
    use crate::stack::durable::{elected, pointed, revision_of};
    let Some(head) = stack.primary().revision() else { return Ok("nothing".into()) };
    let archive = stack.durables().archive();
    let claims = pointed(&archive, &head.tree, &name(0), crate::erased(env)).await?;
    let first = elected(&claims).map(|it| it.revision.to_string());
    let mut out = Vec::new();
    for claim in &claims {
        let revision = revision_of(&archive, claim, crate::erased(env)).await?;
        let known = seen.len(); let entry = seen.entry(revision.entity().to_string()).or_insert_with(|| (format!("r{known}"), Vec::new()));
        let tree = format!("{:?}", claim.tree); if !entry.1.contains(&tree) { entry.1.push(tree.clone()); }
        let line: String = revision.branch.to_string().chars().rev().take(4).collect();
        out.push(format!("{}{}(line {line} edition {:?}{})", if Some(claim.revision.to_string()) == first { "*" } else { "" }, entry.0, revision.edition, if entry.1.len() > 1 { format!(", TREE {} OF THIS NUMBER", entry.1.iter().position(|it| *it == tree).unwrap_or(0) + 1) } else { String::new() }));
    }
    Ok(out.join(" + "))
}

async fn replayed<S: PeerSpace>(env: &Peer<S, Session>, peer: &Peer<S>, steps: &[Step], tell: bool) -> Result<bool> where Env<S>: Clone {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut stacks: Vec<Stack> = Vec::new();
    for who in ["a", "b", "c"] {
        let branch = repo.branch(who).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        branch.transaction().assert(LayerDeclaration::new(name(0), LayerType::Branch)).commit().publish().perform(env).await?;
        branch.refresh(env).await?;
        stacks.push(branch.stack().perform(env).await?);
    }
    stacks[0].primary().push().perform(env).await?;
    let mut want: Vec<String> = Vec::new(); let mut seen = Default::default();
    let mut all = steps.to_vec(); for _ in 0..3 { for who in 0..3 { all.push(Step::Sync(who)); } }
    for (at, step) in all.iter().enumerate() {
        let (who, ok) = match step {
            Step::Write(who) => { let text = format!("n{at}"); stacks[*who].refresh(env).await?; stacks[*who].assert(note_in(&text, 0)).perform(env).await?; want.push(text); (*who, true) }
            Step::Pull(who) => { let ok = stacks[*who].primary().pull(Download::MinimalRanges).perform(env).await.is_ok(); stacks[*who].refresh(env).await?; (*who, ok) }
            Step::Push(who) => (*who, stacks[*who].primary().push().perform(env).await.is_ok()),
            Step::Sync(who) => { let ok = stacks[*who].sync(Download::MinimalRanges).perform(env).await.is_ok(); stacks[*who].refresh(env).await?; (*who, ok) }
            Step::Over(who, read, layer) => {
                let stack = &stacks[*who]; let interposing = Interposing::new(env.clone());
                let start = 1000 + at * 100; let landed = Arc::new(AtomicUsize::new(start));
                let mut under = vec![*read % 1000]; if *read >= 1000 { under.extend(std::iter::repeat_n(16, 60)); }
                arm(&interposing, stack.clone(), under, landed.clone(), layer.then_some(0));
                let ok = stack.sync(Download::MinimalRanges).perform(&interposing).await.is_ok();
                interposing.disarm(); stack.refresh(env).await?;
                if *layer { for i in start..landed.load(Ordering::SeqCst) { want.push(format!("n{i}")); } }
                (*who, ok)
            }
        };
        if tell { println!("ZT {at:2} {step:?} {}: {} | reads {:?}", if ok { "ok" } else { "FAILED" }, claims_of(&stacks[who], env, &mut seen).await?, held_in(&stacks[who], env, 0).await?); }
    }
    want.sort(); let mut whole = true;
    for stack in &stacks { let anew = stack.primary().stack().perform(env).await?; whole &= held_in(&anew, env, 0).await? == want; }
    if tell { println!("ZT want {want:?} {}", if whole { "whole" } else { "LOST" }); }
    Ok(!whole)
}

/// The steps of seed `ZT_SEED` in the mode `once`, cut down while a loss is still seen in 12 tries.
#[dialog_common::test]
async fn zz_shrink() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let env = &env;
    let seed: u64 = std::env::var("ZT_SEED").ok().and_then(|it| it.parse().ok()).unwrap_or(108);
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x51ED;
    let mut next = move |below: u64| { state ^= state << 13; state ^= state >> 7; state ^= state << 17; (state >> 11) % below };
    let all = std::env::var("ZR_MODE").as_deref() == Ok("all");
    let mut steps = Vec::new();
    for _ in 0..14 { let who = next(3) as usize; steps.push(match next(10) { 0..=3 => Step::Write(who), 6 => Step::Push(who), 4 | 5 if all => Step::Pull(who), 4 | 5 | 7 => Step::Sync(who), _ => { let read = 10 + next(80) + if all { 1000 } else { 0 }; Step::Over(who, read, next(2) == 0) } }); }
    async fn lost<S: PeerSpace>(env: &Peer<S, Session>, peer: &Peer<S>, steps: &[Step], tries: usize) -> Result<usize> where Env<S>: Clone {
        let mut many = 0; for _ in 0..tries { if replayed(env, peer, steps, false).await? { many += 1; } } Ok(many)
    }
    println!("ZT seed {seed}: {} of 30 lose; {steps:?}", lost(env, &peer, &steps, 30).await?);
    loop {
        let mut cut = false;
        for at in (0..steps.len()).rev() {
            let mut fewer = steps.clone(); fewer.remove(at);
            if lost(env, &peer, &fewer, 12).await? > 0 { steps = fewer; cut = true; }
        }
        for at in 0..steps.len() { if let Step::Over(who, read, layer) = steps[at] { if read >= 1000 { let mut once = steps.clone(); once[at] = Step::Over(who, read % 1000, layer); if lost(env, &peer, &once, 12).await? > 0 { steps = once; cut = true; } } let mut plain = steps.clone(); plain[at] = Step::Sync(who); if lost(env, &peer, &plain, 12).await? > 0 { steps = plain; cut = true; } } }
        if !cut { break; }
    }
    println!("ZT cut to {}: {} of 100 lose; {steps:?}", steps.len(), lost(env, &peer, &steps, 100).await?);
    let mut whole = false; let mut told = false;
    for _ in 0..60 { if whole && told { break; }
        println!("ZT ---- a run"); if replayed(env, &peer, &steps, true).await? { told = true; } else { whole = true; } }
    Ok(())
}

/// Two replicas, `a` ahead of `b`: `a` writes one note, `b` syncs, `a` writes
/// `ahead` more, `b` writes `behind` and syncs, `a` syncs and is overtaken at read
/// `at` (and again `then` reads later, where that is not 0) by a note into the layer.
/// Then three rounds of syncs. `None` where the sync was over before read `at`.
async fn ahead_case<S: PeerSpace>(env: &Peer<S, Session>, peer: &Peer<S>, ahead: usize, behind: usize, at: u64, then: u64, plain: bool) -> Result<Option<Vec<String>>> where Env<S>: Clone {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut stacks: Vec<Stack> = Vec::new();
    for who in ["a", "b"] {
        let branch = repo.branch(who).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        branch.transaction().assert(LayerDeclaration::new(name(0), LayerType::Branch)).commit().publish().perform(env).await?;
        branch.refresh(env).await?;
        stacks.push(branch.stack().perform(env).await?);
    }
    let (a, b) = (&stacks[0], &stacks[1]);
    a.primary().push().perform(env).await?;
    let mut want = Vec::new();
    let reopen = std::env::var("ZH_REOPEN").is_ok(); let after: usize = std::env::var("ZH_AFTER").ok().and_then(|it| it.parse().ok()).unwrap_or(0);
    macro_rules! write { ($stack:ident, $text:expr) => {{ let text: String = $text; let anew = $stack.primary().stack().perform(env).await?; let $stack: &Stack = if reopen { &anew } else { $stack }; $stack.refresh(env).await?; $stack.assert(note_in(&text, 0)).perform(env).await?; want.push(text); }} }
    write!(a, "a0".into()); b.sync(Download::MinimalRanges).perform(env).await?;
    for i in 0..ahead { write!(a, format!("a{}", i + 1)); }
    for i in 0..behind { write!(b, format!("b{i}")); }
    b.sync(Download::MinimalRanges).perform(env).await?;
    if plain {
        // #2207: a plain pull leaves the layer at both sides, and a write lands there.
        a.primary().pull(Download::MinimalRanges).perform(env).await?; a.refresh(env).await?;
        write!(a, "n1000".into());
    } else {
        let interposing = Interposing::new(env.clone()); let landed = Arc::new(AtomicUsize::new(1000));
        arm(&interposing, a.clone(), if then == 0 { vec![at] } else { vec![at, then] }, landed.clone(), Some(0));
        let _ = a.sync(Download::MinimalRanges).perform(&interposing).await;
        interposing.disarm(); a.refresh(env).await?;
        let landed = landed.load(Ordering::SeqCst);
        if landed == 1000 { return Ok(None); }
        for i in 1000..landed { want.push(format!("n{i}")); }
    }
    for i in 0..after { write!(a, format!("z{i}")); }
    if after > 1 { if reopen { let anew = a.primary().stack().perform(env).await?; anew.sync(Download::MinimalRanges).perform(env).await?; } else { a.sync(Download::MinimalRanges).perform(env).await?; } write!(a, "y0".into()); write!(b, "y1".into()); }
    for _ in 0..3 { for stack in &stacks { stack.sync(Download::MinimalRanges).perform(env).await?; } }
    want.sort(); let mut lost = Vec::new();
    for stack in &stacks { let anew = stack.primary().stack().perform(env).await?; let holds = held_in(&anew, env, 0).await?; for note in &want { if !holds.contains(note) && !lost.contains(note) { lost.push(note.clone()); } } }
    Ok(Some(lost))
}

/// The short case of #2284, `ZH_TRIES` times.
#[dialog_common::test]
async fn zz_short() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let tries: usize = std::env::var("ZH_TRIES").ok().and_then(|it| it.parse().ok()).unwrap_or(400);
    let (mut lose, mut ran) = (0, 0);
    for i in 0..tries { if let Some(lost) = ahead_case(&env, &peer, 1, 1, 20 + (i as u64 % 50), 0, false).await? { ran += 1; if !lost.is_empty() { lose += 1; } } }
    println!("ZH short: {lose} of {ran} lose");
    Ok(())
}

async fn ahead_all<S: PeerSpace>(env: &Peer<S, Session>, peer: &Peer<S>, kind: &str, step: usize) -> Result<()> where Env<S>: Clone {
    let only: Option<usize> = std::env::var("ZH_ONLY").ok().and_then(|it| it.parse().ok());
    for ahead in [0usize, 1, 2, 4] { if only.is_some_and(|only| only != ahead) { continue; } for behind in [0usize, 1, 3] {
        for (what, then) in [("one", 0u64), ("two", 9), ("two apart", 40)] {
            let (mut ran, mut lose) = (0, 0); let mut first = String::new();
            for at in (1..140u64).step_by(step) { for _ in 0..2 {
                match ahead_case(env, peer, ahead, behind, at, then, false).await? { None => {} Some(lost) => { ran += 1; if !lost.is_empty() { lose += 1; if first.is_empty() { first = format!("at {at}: {lost:?}"); } } } }
            } }
            println!("ZH {kind} ahead {ahead} behind {behind} {what}: {lose} of {ran} lose {first}");
        }
        let mut lose = 0; for _ in 0..40 { if !ahead_case(env, peer, ahead, behind, 0, 0, true).await?.unwrap_or_default().is_empty() { lose += 1; } }
        println!("ZH {kind} ahead {ahead} behind {behind} plain pull (#2207): {lose} of 40 lose");
    } }
    Ok(())
}
#[dialog_common::test]
async fn zz_ahead() -> Result<()> { let (env, peer) = test_session_with_peer().await; ahead_all(&env, &peer, "volatile", 2).await }
#[dialog_common::test]
async fn zz_ahead_fs() -> Result<()> { let root = tempfile::tempdir()?; let (env, peer) = filesystem_session_with_peer(root.path()).await?; ahead_all(&env, &peer, "fs", 8).await }
