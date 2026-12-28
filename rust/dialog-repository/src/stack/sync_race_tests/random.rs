//! Races of a sync over a durable layer. `zz_random` is the run of three
//! replicas: `ZR_MODE` (`quiet`, `once`, `all`), `ZR_FROM` (first seed) and
//! `ZR_MANY` (how many).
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
