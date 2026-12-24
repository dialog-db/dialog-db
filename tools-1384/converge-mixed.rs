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
#[derive(Clone, Default, PartialEq, Debug)] struct Model { ones: BTreeSet<(usize, usize, usize)>, puts: BTreeSet<(usize, usize)>, covered: BTreeSet<usize> }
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
                Step::Put(i, ks) => { let mut put = Changes::new(); for k in ks { put.associate("x/n".parse()?, format!("id:{k}").parse()?, Value::String(k.to_string()), Cardinality::Many); m[*i].puts.insert((*k, next)); next += 1; }
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?; *i }
                Step::One(i, k, v) => { let mut put = Changes::new(); put.associate("x/one".parse()?, format!("id:{k}").parse()?, Value::String(v.to_string()), Cardinality::One);
                    let head = b[*i].revision(); let was = ones(&b[*i], &env).await?;
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?;
                    if b[*i].revision() != head { let now = ones(&b[*i], &env).await?;
                        ensure!(now.contains(&format!("{k}={v}")), "one: the write of {k}={v} does not stand");
                        let gone: Vec<_> = was.iter().filter(|c| !now.contains(c)).cloned().collect(); ensure!(gone.len() <= 1, "one write withdrew {gone:?}");
                        let ids: Vec<usize> = m[*i].ones.iter().filter(|(k, v, _)| gone.contains(&format!("{k}={v}"))).map(|t| t.2).collect(); m[*i].covered.extend(ids);
                        m[*i].ones.insert((*k, *v, next)); next += 1; } *i }
                Step::Burst(i, count) => { for c in 0..*count { let mut put = Changes::new(); put.associate("x/pad".parse()?, format!("pad:{next}-{c}").parse()?, Value::String("pad".repeat(60)), Cardinality::Many);
                    let k = c % 6; put.associate("x/n".parse()?, format!("id:{k}").parse()?, Value::String(k.to_string()), Cardinality::Many); m[*i].puts.insert((k, next)); next += 1;
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?; } *i }
                Step::Drop(i, k) => { if !m[*i].live().contains(&format!("id:{k}")) { continue; }
                    let mut put = Changes::new(); put.dissociate("x/n".parse()?, format!("id:{k}").parse()?, Value::String(k.to_string()));
                    let gone: Vec<usize> = m[*i].puts.iter().filter(|(key, _)| key == k).map(|(_, id)| *id).collect(); m[*i].covered.extend(gone);
                    b[*i].transaction().assert(put).commit().publish().perform(&env).await?; *i }
                Step::Pull(i, j) => { dialog_corpus::merge::OLD.store(var("ALLOLD", 0) == 1 || var("OLDER", 0) == 1 && *i == 0 && !(rounds > 0 && var("UPGRADE", 0) == 1), std::sync::atomic::Ordering::SeqCst); if b[*j].revision().is_none() { continue; } b[*i].pull(Download::MinimalRanges).from(&b[*j]).perform(&env).await?;
                    let other = m[*j].clone(); m[*i].puts.extend(other.puts); m[*i].ones.extend(other.ones); m[*i].covered.extend(other.covered); *i }
            };
            let one = ones(&b[at], &env).await?; ensure!(var("OLDER", 0) == 1 || one == m[at].one(), "round {rounds}, {step:?}: ONE b{at} holds {one:?}, and should hold {:?}", m[at].one());
            let held = held(&b[at], &env).await?;
            if var("OLDER", 0) == 1 { if held != m[at].live() { if at == 0 { hurt.0 = true } else { hurt.1 = true } } } else { ensure!(held == m[at].live(), "round {rounds}, {step:?}: b{at} holds {held:?}, and should hold {:?}", m[at].live()); }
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
    let mut held: Vec<String> = branch.claims().select(Selector::new().the("x/n".parse()?)).to_owned().perform(env).await?.collect::<Vec<_>>().await.into_iter().map(|f| f.map(|f| f.of.to_string())).collect::<Result<_, _>>()?;
    held.sort(); Ok(held)
}

async fn ones<E>(branch: &Branch, env: &E) -> Result<Vec<String>> where E: dialog_repository::registry::RegistryEnv {
    let mut held: Vec<String> = branch.claims().select(Selector::new().the("x/one".parse()?)).to_owned().perform(env).await?.collect::<Vec<_>>().await.into_iter().map(|f| f.map(|f| format!("{}={}", f.of.to_string().trim_start_matches("id:"), match f.is { Value::String(s) => s, _ => "?".into() }))).collect::<Result<_, _>>()?;
    held.sort(); Ok(held)
}

async fn told<E>(branch: &Branch, env: &E) -> Result<Vec<String>> where E: dialog_repository::registry::RegistryEnv {
    use dialog_corpus::history::History as _;
    let history = branch.history(env); let the = "x/n".parse()?;
    let log = branch.log(env, 10_000).await?;
    let versions: Vec<_> = log.iter().map(|(v, _)| *v).collect();
    let parents: std::collections::HashMap<_, _> = log.iter().map(|(v, r)| (*v, r.parents.clone())).collect();
    let mut standing = Vec::new();
    for k in 0..6 { let of = format!("id:{k}").parse()?; let (mut puts, mut covered) = (Vec::new(), Vec::new());
        for v in &versions { for claim in history.claims_at(v, &of, &the).await? { if claim.cause.is_genesis() { puts.push(*v) } else {
            covered.extend(claim.cause.versions().to_vec());
            if var("ANCESTORS", 0) == 1 { let mut todo = parents.get(v).cloned().unwrap_or_default(); let mut seen = std::collections::HashSet::new(); while let Some(a) = todo.pop() { if seen.insert(a) { covered.push(a); todo.extend(parents.get(&a).cloned().unwrap_or_default()); } } }
        } } }
        if puts.iter().any(|v| !covered.contains(v)) { standing.push(format!("id:{k}")); } }
    Ok(standing)
}

/// Does a replica's own history tell what it lost, when the merges are the old ones?
#[tokio::test]
async fn detects() -> Result<()> {
    let mut tally = std::collections::BTreeMap::new(); let (mut agree, mut n) = (0, 0);
    for p in 0..var("PROGRAMS", 1500) {
        let mut g = Rng(p as u64 + var("SEED", 70077) as u64); let (env, peer) = test_session_with_peer().await;
        let repo = SpaceHandle { peer: peer.did(), name: unique_name("repo") }.open().perform(&env).await?;
        let mut b = Vec::new(); for i in 0..3 { b.push(repo.branch(format!("b{i}")).open().perform(&env).await?); }
        let mut m = vec![Model::default(); 3]; let mut next = 0;
        dialog_corpus::merge::OLD.store(var("ALLOLD", 1) == 1, std::sync::atomic::Ordering::SeqCst);
        for _ in 0..30 { let i = g.below(3); let mut put = Changes::new(); match g.below(10) {
            0..=4 => { let j = (i + 1 + g.below(2)) % 3; if b[j].revision().is_none() { continue; } b[i].pull(Download::MinimalRanges).from(&b[j]).perform(&env).await?; let o = m[j].clone(); m[i].puts.extend(o.puts); m[i].covered.extend(o.covered); }
            5 | 6 => { let k = g.below(6); if !held(&b[i], &env).await?.contains(&format!("id:{k}")) { continue; } put.dissociate("x/n".parse()?, format!("id:{k}").parse()?, Value::String(k.to_string())); b[i].transaction().assert(put).commit().publish().perform(&env).await?; let gone: Vec<usize> = m[i].puts.iter().filter(|(f, _)| *f == k).map(|t| t.1).collect(); m[i].covered.extend(gone); }
            _ => { let k = g.below(6); put.associate("x/n".parse()?, format!("id:{k}").parse()?, Value::String(k.to_string()), Cardinality::Many); m[i].puts.insert((k, next)); next += 1; b[i].transaction().assert(put).commit().publish().perform(&env).await?; } } }
        for i in 0..3 { if b[i].revision().is_none() { continue; } n += 1; let (h, t, w) = (held(&b[i], &env).await?, told(&b[i], &env).await?, m[i].live());
            for k in 0..6 { let k = format!("id:{k}"); let (h, t, w) = (h.contains(&k), t.contains(&k), w.contains(&k)); *tally.entry(format!("should {w} holds {h} history {t}")).or_insert(0usize) += 1; } }
        agree += 1;
    }
    println!("DETECT {agree} programs, {n} replicas: {tally:#?}");
    Ok(())
}

#[tokio::test]
async fn saved() -> Result<()> {
    use dialog_query::{ConceptDescriptor, DeductiveRule, rule::DeductiveRuleDescriptor};
    dialog_corpus::merge::OLD.store(var("ALLOLD", 0) == 1, std::sync::atomic::Ordering::SeqCst);
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "name": { "the": "p/label", "as": "Text" } } },
        "when": [ { "assert": { "with": { "name": { "the": "p/name", "as": "Text" } } }, "where": { "this": { "?": { "name": "this" } }, "name": { "?": { "name": "name" } } } } ] }))?;
    let rule: DeductiveRule = rule.compile()?;
    let person: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": { "name": { "the": "p/name", "as": "Text" }, "tag": { "the": "p/tag", "as": "Text", "cardinality": "many" } } }))?;
    let (env, peer) = test_session_with_peer().await;
    let repo = SpaceHandle { peer: peer.did(), name: unique_name("repo") }.open().perform(&env).await?;
    let mut b = Vec::new(); for i in 0..3 { b.push(repo.branch(format!("b{i}")).open().perform(&env).await?); }
    let save = |name: &str| -> Result<Changes> { let mut c = Changes::new(); use dialog_corpus::Statement as _; rule.clone().assert(&mut c);
        person.edit("id:p".parse()?).with("name", name.to_string()).with("tag", "friend".to_string()).build()?.assert(&mut c); Ok(c) };
    let other = |k: String| -> Result<Changes> { let mut c = Changes::new(); c.associate("x/n".parse()?, format!("id:{k}").parse()?, Value::String(k), Cardinality::Many); Ok(c) };
    macro_rules! commit { ($i:expr, $c:expr) => { b[$i].transaction().assert($c).commit().publish().perform(&env).await? } }
    macro_rules! pull { ($i:expr, $j:expr) => { b[$i].pull(Download::MinimalRanges).from(&b[$j]).perform(&env).await? } }
    commit!(0, save("Ann")?); let wrote = b[0].claims().select(Selector::new().of(rule.this())).to_owned().perform(&env).await?.count().await; pull!(2, 0); pull!(1, 2); commit!(0, save("Anna")?); pull!(2, 0);
    for i in 0..3 { commit!(1, other(format!("b{i}"))?); } pull!(1, 2); pull!(2, 1);
    for i in 0..9 { commit!(0, other(format!("a{i}"))?); } pull!(0, 2); pull!(2, 0); pull!(1, 2); pull!(0, 1);
    for (i, b) in b.iter().enumerate() { let mut rows = Vec::new();
        for the in ["p/name", "p/tag", "dialog.rule/source", "dialog.rule/derives", "dialog.rule/reads", "dialog.rule/conclusion"] {
            let n = b.claims().select(Selector::new().the(the.parse()?)).to_owned().perform(&env).await?.count().await; rows.push(format!("{the}: {n}")); }
        let all = b.claims().select(Selector::new().of(rule.this())).to_owned().perform(&env).await?.count().await; let p = b.claims().select(Selector::new().of("id:p".parse()?)).to_owned().perform(&env).await?.count().await; println!("SAVED b{i} rule facts {all} (first save wrote {wrote}), person facts {p} {rows:?}"); }
    Ok(())
}
