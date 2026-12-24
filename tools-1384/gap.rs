#![allow(deprecated)]
//! dialog-db#1384: replicas against a model of what each has seen.
use anyhow::{Result, ensure};
use dialog_corpus::{Cardinality, Changes, Selector, Update as _, Value};
use dialog_identity::SpaceHandle;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_repository::{Branch, Download, RepositoryExt as _};
use futures_util::StreamExt;
use std::collections::BTreeSet;

struct Rng(u64);
impl Rng { fn below(&mut self, n: usize) -> usize { self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9); z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb); ((z ^ (z >> 31)) % n as u64) as usize } }
#[derive(Clone, Debug)] enum Step { Put(usize, Vec<usize>), Drop(usize, usize), Burst(usize, usize), One(usize, usize, usize), Pull(usize, usize) }
#[derive(Clone, Default, PartialEq, Debug)] struct Model { vers: BTreeSet<(usize, String)>, ones: BTreeSet<(usize, usize, usize)>, puts: BTreeSet<(usize, usize)>, covered: BTreeSet<usize> }
impl Model { fn one(&self) -> Vec<String> { self.ones.iter().filter(|(_, _, id)| !self.covered.contains(id)).map(|(k, v, _)| format!("{k}={v}")).collect::<BTreeSet<_>>().into_iter().collect() } fn live(&self) -> Vec<String> { self.puts.iter().filter(|(_, id)| !self.covered.contains(id)).map(|(k, _)| format!("id:{k}")).collect::<BTreeSet<_>>().into_iter().collect() } }

fn var(name: &str, or: usize) -> usize { std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or) }

#[tokio::test]
async fn fixed() -> Result<()> {
    use Step::*;
    // 0 and 1 are the replicas, 2 stands for the remote.
    let mut two = vec![Put(0, vec![3]), Pull(2, 0), Pull(1, 2), Put(0, vec![3]), Pull(2, 0), Put(1, vec![4]), Put(1, vec![4]), Put(1, vec![4]), Pull(1, 2), Pull(2, 1)];
    two.extend((0..6).map(|_| Put(0, vec![5]))); two.push(Pull(0, 2));
    let mut part = vec![Put(0, vec![3]), Put(1, vec![3]), Pull(2, 0), Pull(2, 1)];
    part.extend((0..8).map(|_| Put(2, vec![5])));
    let mut whole = part.clone();
    part.extend([Drop(0, 3), Drop(1, 3), Pull(0, 1), Pull(2, 0)]);
    whole.extend([Drop(0, 3), Pull(1, 2), Drop(1, 3), Pull(0, 1), Pull(2, 0)]);
    let mut big = part.clone(); big.truncate(4); big.extend([Drop(0, 3), Drop(1, 3), Pull(0, 1), Put(0, vec![1]), Put(0, vec![1]), Put(0, vec![1]), Put(0, vec![1]), Pull(2, 0)]);
    for (name, steps) in [("two replicas", two), ("two retractions apart", part), ("one whole one apart", whole), ("bigger theirs", big)] {
        println!("FIXED {name}: {}", match run(3, &steps).await { Ok(_) => "holds".into(), Err(e) => e.to_string() });
    }
    Ok(())
}

#[tokio::test]
async fn converges() -> Result<()> {
    let (programs, n, len, drops, bursts) = (var("PROGRAMS", 150), var("N", 3), var("LEN", 12), var("DROPS", 0), var("BURSTS", 0));
    let (mut wrong, mut most) = (0, 0);
    for p in 0..programs {
        let mut g = Rng(p as u64 + 77 + var("SEED", 0) as u64);
        let mut steps = Vec::new();
        for _ in 0..len {
            let i = g.below(n);
            steps.push(match g.below(10) { 0..=4 => Step::Pull(i, (i + 1 + g.below(n - 1)) % n), 5 | 6 if drops > 0 => Step::Drop(i, g.below(6)), 8 | 9 if var("ONES", 0) == 1 => Step::One(i, g.below(3), g.below(3)), 7 if bursts > 0 => Step::Burst(i, 40),
                _ => Step::Put(i, (0..1 + g.below(3)).map(|_| g.below(6)).collect::<BTreeSet<_>>().into_iter().collect()) });
        }
        match run(n, &steps).await { Ok(rounds) => most = most.max(rounds), Err(error) => { wrong += 1; if error.to_string().starts_with("HURT") { println!("{error}"); } else if wrong <= 3 { println!("program {p}: {error}\n  {steps:?}"); } } }
    }
    println!("WRONG {wrong} of {programs} (n={n} len={len} drops={drops} bursts={bursts}), closed in at most {most} rounds");
    Ok(())
}

async fn run(n: usize, steps: &[Step]) -> Result<usize> {
    let (env, peer) = test_session_with_peer().await;
    let repo = SpaceHandle { peer: peer.did(), name: unique_name("repo") }.open().perform(&env).await?;
    let mut b: Vec<Branch> = Vec::new();
    for i in 0..n { b.push(repo.branch(format!("b{i}")).open().perform(&env).await?); }
    let mut m = vec![Model::default(); n];
    let mut next = 0;
    let mut rounds = 0;
    let mut hurt = (false, false);
    let mut queue: Vec<Step> = steps.to_vec();
    loop {
        let before: Vec<_> = b.iter().map(|b| b.revision()).collect();
        for step in queue.drain(..) {
            let at = match &step {
                Step::Put(i, ks) => { let mut put = Changes::new(); for k in ks { put.associate("x/n".parse()?, format!("id:{}", k / var("PER", 1)).parse()?, Value::String(k.to_string()), Cardinality::Many); m[*i].puts.insert((*k, next)); next += 1; }
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?; let v = format!("{:?}", b[*i].revision().unwrap().version()); for w in next - ks.len()..next { m[*i].vers.insert((w, v.clone())); } *i }
                Step::One(i, k, v) => { let mut put = Changes::new(); put.associate("x/one".parse()?, format!("id:{k}").parse()?, Value::String(v.to_string()), Cardinality::One);
                    let head = b[*i].revision(); let was = ones(&b[*i], &env).await?;
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?;
                    if b[*i].revision() != head { let now = ones(&b[*i], &env).await?;
                        ensure!(now.contains(&format!("{k}={v}")), "one: the write of {k}={v} does not stand");
                        let gone: Vec<_> = was.iter().filter(|c| !now.contains(c)).cloned().collect(); ensure!(gone.len() <= 1, "one write withdrew {gone:?}");
                        let ids: Vec<usize> = m[*i].ones.iter().filter(|(k, v, _)| gone.contains(&format!("{k}={v}"))).map(|t| t.2).collect(); m[*i].covered.extend(ids);
                        m[*i].ones.insert((*k, *v, next)); next += 1; } *i }
                Step::Burst(i, count) => { for c in 0..*count { let mut put = Changes::new(); put.associate("x/pad".parse()?, format!("pad:{next}-{c}").parse()?, Value::String("pad".repeat(60)), Cardinality::Many);
                    let k = c % 6; put.associate("x/n".parse()?, format!("id:{}", k / var("PER", 1)).parse()?, Value::String(k.to_string()), Cardinality::Many); m[*i].puts.insert((k, next)); next += 1;
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?; } *i }
                Step::Drop(i, k) => { if !m[*i].live().contains(&format!("id:{k}")) { continue; }
                    let mut put = Changes::new(); put.dissociate("x/n".parse()?, format!("id:{}", k / var("PER", 1)).parse()?, Value::String(k.to_string()));
                    let gone: Vec<usize> = m[*i].puts.iter().filter(|(key, _)| key == k).map(|(_, id)| *id).collect(); m[*i].covered.extend(gone);
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?; *i }
                Step::Pull(i, j) => {  if b[*j].revision().is_none() { continue; } b[*i].pull(Download::MinimalRanges).from(&b[*j]).perform(&env).await?;
                    let other = m[*j].clone(); m[*i].puts.extend(other.puts); m[*i].vers.extend(other.vers); m[*i].ones.extend(other.ones); m[*i].covered.extend(other.covered); *i }
            };
            let one = ones(&b[at], &env).await?; ensure!(var("OLDER", 0) == 1 || one == m[at].one(), "round {rounds}, {step:?}: ONE b{at} holds {one:?}, and should hold {:?}", m[at].one());
            let held = held(&b[at], &env).await?;
            if var("TELL", 0) == 1 { let gap = broken(&b[at], &env).await?; let lost = held != m[at].live(); let n = match (lost, gap.is_some()) { (true, true) => 0, (true, false) => 1, (false, true) => 2, (false, false) => 3 }; TOLD[n].fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
            if var("OLDER", 0) == 1 { if held != m[at].live() { if at == 0 { hurt.0 = true } else { hurt.1 = true } } } else { ensure!(held == m[at].live(), "round {rounds}, {step:?}: b{at} holds {held:?}, and should hold {:?}", m[at].live()); }
            if var("STRICT", 0) == 1 { let want: BTreeSet<String> = m[at].puts.iter().filter(|(_, w)| !m[at].covered.contains(w)).map(|(k, w)| format!("id:{k} {}", m[at].vers.iter().find(|(i, _)| i == w).unwrap().1)).collect();
                let got = versions(&b[at], &env).await?; ensure!(got == want, "VERSIONS step {step:?}: b{at} is missing {:?}, has beside {:?}", want.difference(&got).collect::<Vec<_>>(), got.difference(&want).collect::<Vec<_>>()); }
        }
        if rounds > 0 && before.iter().zip(&b).all(|(before, b)| *before == b.revision()) { break; }
        rounds += 1;
        ensure!(rounds < 12, "still moving after {rounds} rounds");
        for i in 0..n { for j in 0..n { if i != j { queue.push(Step::Pull(i, j)); } } }
    }
    let trees: BTreeSet<String> = b.iter().map(|b| format!("{:?}", b.revision().map(|r| r.tree))).collect();
    ensure!(trees.len() == 1, "settled on {} trees", trees.len());
    if var("OLDER", 0) == 1 {
        let end = held(&b[1], &env).await?; let want = m[1].live();
        let lost = want.iter().filter(|k| !end.contains(k)).count(); let back = end.iter().filter(|k| !want.contains(k)).count();
        ensure!(!hurt.0 && !hurt.1, "HURT old={} fixed={} end_lost={lost} end_back={back}", hurt.0, hurt.1);
    }
    Ok(rounds)
}

async fn held<E>(branch: &Branch, env: &E) -> Result<Vec<String>> where E: dialog_repository::registry::RegistryEnv {
    let mut held: Vec<String> = branch.claims().select(Selector::new().the("x/n".parse()?)).to_owned().perform(env).await?.collect::<Vec<_>>().await.into_iter().map(|f| f.map(|f| match f.is { Value::String(s) => format!("id:{s}"), _ => "?".into() })).collect::<Result<_, _>>()?;
    held.sort(); Ok(held)
}

async fn ones<E>(branch: &Branch, env: &E) -> Result<Vec<String>> where E: dialog_repository::registry::RegistryEnv {
    let mut held: Vec<String> = branch.claims().select(Selector::new().the("x/one".parse()?)).to_owned().perform(env).await?.collect::<Vec<_>>().await.into_iter().map(|f| f.map(|f| format!("{}={}", f.of.to_string().trim_start_matches("id:"), match f.is { Value::String(s) => s, _ => "?".into() }))).collect::<Result<_, _>>()?;
    held.sort(); Ok(held)
}


async fn versions<E>(branch: &Branch, env: &E) -> Result<BTreeSet<String>> where E: dialog_repository::registry::RegistryEnv {
    let rows: Vec<_> = branch.claims().select(Selector::new().the("x/n".parse()?)).perform(env).await?.collect().await;
    let mut all = BTreeSet::new(); for row in rows { let row = row?; let of = row.versions().map(|v| format!("{v:?}")).collect::<Vec<_>>(); let fact = row.to_owned()?; for v in of { all.insert(format!("id:{} {v}", match &fact.is { Value::String(s) => s.clone(), _ => "?".into() })); } } Ok(all)
}

#[tokio::test]
async fn named() -> Result<()> {
    use Step::*;
    let older = vec![Put(1, vec![5, 7]), Pull(2, 0), Put(0, vec![4, 7]), Put(2, vec![2, 3, 5]), Put(1, vec![0, 5]), Put(1, vec![2, 4, 5]), Pull(1, 2), Put(2, vec![1, 3]), Pull(0, 1), Pull(0, 1), Pull(1, 2), Pull(2, 0), Pull(0, 1), Pull(1, 2)];
    let a43 = vec![Put(2, vec![0]), Put(2, vec![0]), Put(1, vec![9]), Pull(1, 0), Pull(1, 2), Pull(0, 1), Put(0, vec![1]), Pull(0, 2), Put(2, vec![0]), Pull(0, 1), Pull(1, 2), Pull(2, 0), Pull(0, 1), Pull(1, 2)];
    let a43b = vec![Put(2, vec![0]), Put(2, vec![0]), Put(1, vec![9]), Pull(1, 0), Pull(1, 2), Pull(0, 1), Put(0, vec![1]), Pull(0, 2), Put(2, vec![1]), Pull(0, 1), Pull(1, 2), Pull(2, 0), Pull(0, 1), Pull(1, 2)];
    for (name, steps) in [("older version", older), ("41/43", a43), ("41/43, last write of the other row", a43b)] { println!("NAMED {name}: {}", match run(3, &steps).await { Ok(_) => "holds".into(), Err(e) => e.to_string() }); }
    Ok(())
}


#[tokio::test]
async fn wide() -> Result<()> {
    use Step::*;
    for retract in [true, false] { for (ours, theirs) in [(1, 0), (0, 3), (12, 12), (14, 10), (10, 14), (30, 10), (30, 1)] {
        let mut steps = vec![Put(0, vec![0, 1]), Pull(1, 0)]; if retract { steps.push(Drop(0, 0)); }
        steps.extend(vec![Put(0, vec![4]); theirs]); steps.extend(vec![Put(1, vec![5]); ours]); steps.extend([Pull(1, 0), Pull(0, 1)]);
        println!("WIDE retract={retract} ours={ours} theirs={theirs}: {}", match run(2, &steps).await { Ok(_) => "holds".into(), Err(e) => e.to_string().chars().take(230).collect::<String>() });
    } }
    Ok(())
}

/// Who retracts, which fact, how large the shared tree is, how many facts a commit holds, against how many commits each side has.
#[tokio::test]
async fn grid() -> Result<()> {
    use Step::*;
    let counts: Vec<usize> = if var("ALL", 0) == 1 { (1..=40).collect() } else { vec![0, 1, 2, 3, 5, 8, 9, 10, 12, 14, 20, 30, 40] };
    let part = var("PART", 9);
    for (at, seed) in [0usize, 4, 12, 40, 150].into_iter().enumerate() { if part != 9 && part != at { continue; } for who in ["none", "theirs", "ours", "both"] { for several in [false, true] {
        if var("ALL", 0) == 1 && (who == "none" || several) { continue; }
        let mut lost = Vec::new();
        for &ours in &counts { for &theirs in &counts {
            // Fact 0 is the first entry the branch ever stores.
            let mut steps = vec![Put(0, vec![0, 11, 12]), Pull(1, 0)]; if seed > 0 { steps.extend([Burst(0, seed), Pull(1, 0)]); }
            if who == "theirs" || who == "both" { steps.push(Drop(0, 0)); }
            if who == "ours" || who == "both" { steps.push(Drop(1, if who == "both" { 11 } else { 0 })); }
            steps.extend(vec![Put(0, if several { vec![14, 16, 17] } else { vec![14] }); theirs]);
            steps.extend(vec![Put(1, if several { vec![15, 18, 19] } else { vec![15] }); ours]);
            steps.extend([Pull(1, 0), Pull(0, 1)]);
            if let Err(e) = run(2, &steps).await { let at = if e.to_string().contains("Pull(1, 0)") { "" } else { "*" }; lost.push(format!("{ours}/{theirs}{at}")); }
        } }
        println!("GRID {seed} commits shared, retracted by {who}, {} a commit: {} of {} lose; ours/theirs {}", if several { "three facts" } else { "one fact" }, lost.len(), counts.len() * counts.len(), lost.join(" "));
    } } }
    Ok(())
}

/// How much a branch can hold and still lose it: 14 commits of ours against 10, the first fact retracted by the other side.
#[tokio::test]
async fn reach() -> Result<()> {
    use Step::*;
    for wide in [1usize, 10, 100] { for shared in [1usize, 2, 5, 10, 20, 40, 80, 160] {
        let facts: Vec<Step> = (0..shared).map(|at| Put(0, (0..wide).map(|f| 100 + at * wide + f).collect())).collect();
        let mut steps = vec![Put(0, vec![0])]; steps.extend(facts); steps.extend([Pull(1, 0), Drop(0, 0)]);
        steps.extend(vec![Put(0, vec![50]); 10]); steps.extend(vec![Put(1, vec![51]); 14]); steps.push(Pull(1, 0));
        println!("REACH {shared} commits of {wide}: {}", match run(2, &steps).await { Ok(_) => "holds".into(), Err(e) => { let e = e.to_string(); let held = e.split("and should hold").next().unwrap_or("").matches("id:").count(); format!("LOSES, {held} facts left of {}", shared * wide + 2) } });
    } }
    Ok(())
}

/// Whether what was lost can be got back.
#[tokio::test]
async fn back() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = SpaceHandle { peer: peer.did(), name: unique_name("repo") }.open().perform(&env).await?;
    let mut b = Vec::new(); for i in 0..2 { b.push(repo.branch(format!("b{i}")).open().perform(&env).await?); }
    macro_rules! put { ($i:expr, $($k:expr),*) => { { let mut c = Changes::new(); $( c.associate("x/n".parse()?, format!("id:{}", $k).parse()?, Value::String($k.to_string()), Cardinality::Many); )* b[$i].transaction().assert(c).commit().publish().perform(&env).await?; } } }
    macro_rules! show { ($what:expr, $b:expr) => { { let rows: Vec<_> = $b.claims().select(Selector::new().the("x/n".parse()?)).perform(&env).await?.collect().await; let mut all = Vec::new(); for row in rows { all.push(row?.to_owned()?.of.to_string()); } println!("BACK {}: {all:?}", $what); } } }
    put!(0, 0, 1); b[1].pull(Download::MinimalRanges).from(&b[0]).perform(&env).await?;
    let mut gone = Changes::new(); gone.dissociate("x/n".parse()?, "id:0".parse()?, Value::String("0".into())); b[0].transaction().assert(gone).commit().publish().perform(&env).await?;
    for _ in 0..10 { put!(0, 4); } for _ in 0..14 { put!(1, 5); }
    show!("ours before the pull", b[1]);
    let before = b[1].revision().unwrap(); let theirs = b[0].revision().unwrap();
    b[1].pull(Download::MinimalRanges).from(&b[0]).perform(&env).await?; show!("ours after the pull", b[1]);
    let after = b[1].revision().unwrap(); println!("BACK the merge is a revision of its own: {}", after.version() != before.version() && after.version() != theirs.version());
    b[0].pull(Download::MinimalRanges).from(&b[1]).perform(&env).await?; show!("theirs after pulling ours", b[0]);
    let old = repo.branch("old").open().perform(&env).await?; old.reset(before.clone()).perform(&env).await?; show!("a new branch at our revision before the pull", old);
    let merged = repo.branch("merged").open().perform(&env).await?; merged.reset(before.clone()).perform(&env).await?;
    b[1].pull(Download::MinimalRanges).from(&old).perform(&env).await?; show!("ours after pulling that branch", b[1]);
    merged.pull(Download::MinimalRanges).from(&b[1]).perform(&env).await?; show!("that branch after pulling ours", merged);
    put!(1, 1, 5); show!("ours after asserting them again", b[1]);
    b[0].pull(Download::MinimalRanges).from(&b[1]).perform(&env).await?; show!("theirs after pulling that", b[0]);
    Ok(())
}

static TOLD: [std::sync::atomic::AtomicUsize; 4] = [const { std::sync::atomic::AtomicUsize::new(0) }; 4];

/// A revision this branch's history names as a parent and holds no record of.
async fn broken<E>(branch: &Branch, env: &E) -> Result<Option<String>> where E: dialog_repository::registry::RegistryEnv {
    use dialog_corpus::history::History as _;
    let Some(head) = branch.revision() else { return Ok(None) };
    let history = branch.history(env); let mut next = vec![head.version()]; let mut seen = BTreeSet::new();
    while let Some(version) = next.pop() {
        if !seen.insert(format!("{version:?}")) { continue; }
        // The record cache answers for what the tree has lost: ask the tree first.
let rows: Vec<_> = branch.claims().select(Selector::new().the(dialog_corpus::history::REVISION_ATTRIBUTE.parse()?).of(version.entity())).perform(env).await?.collect().await; let stands = !rows.is_empty();
        match history.revision_record(&version).await?.filter(|_| stands) { Some(record) => next.extend(record.parents), None => return Ok(Some(format!("{version:?}"))) }
    }
    Ok(None)
}

#[tokio::test]
async fn tell() -> Result<()> {
    use Step::*;
    for shared in [0usize, 4, 12] { for retract in [0usize, 11] { for ours in [1usize, 3, 9, 12, 14, 20, 30] { for theirs in [1usize, 3, 8, 10, 12, 20] {
        let mut steps = vec![Put(0, vec![0, 11, 12]), Pull(1, 0)]; if shared > 0 { steps.extend([Burst(0, shared), Pull(1, 0)]); } steps.push(Drop(0, retract));
        steps.extend(vec![Put(0, vec![14]); theirs]); steps.extend(vec![Put(1, vec![15]); ours]); steps.push(Pull(1, 0));
        let _ = run(2, &steps).await;
    } } } }
    let n = |i: usize| TOLD[i].load(std::sync::atomic::Ordering::Relaxed);
    println!("TELL lost and told {}, lost and not told {}, whole and told broken {}, whole and told whole {}", n(0), n(1), n(2), n(3));
    Ok(())
}
