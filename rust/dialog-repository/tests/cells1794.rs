//! Random replicas of one cell against a model of what each has seen: a value
//! stands where a write of it does that no commit seen took out. Commits hold
//! up to three writes: one more value, a replacement, a retraction.
use anyhow::{Result, ensure};
use dialog_corpus::{Cardinality, Changes, Fact, Selector, Update as _, Value};
use dialog_identity::SpaceHandle;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_repository::{Branch, Download, RepositoryExt as _};
use futures_util::StreamExt as _;
use std::collections::BTreeSet;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
}
#[derive(Clone, Debug)]
enum Write { Add(usize), Replace(usize), Retract(usize) }
#[derive(Clone, Debug)]
enum Step { Commit(usize, Vec<Write>), Pull(usize, usize) }
#[derive(Clone, Default, Debug)]
struct Model { puts: BTreeSet<(usize, usize)>, covered: BTreeSet<usize>, maybe: BTreeSet<usize> }
impl Model {
    /// Whether a replica that has seen this may hold `held`: every value a
    /// write that was made stands for, and beyond them only one whose write
    /// may have changed nothing.
    fn allows(&self, held: &[String]) -> bool {
        self.live(false).iter().all(|v| held.contains(v)) && held.iter().all(|v| self.live(true).contains(v))
    }
    fn live(&self, maybe: bool) -> Vec<String> {
        let mut live: Vec<String> = self.puts.iter().filter(|(_, id)| !self.covered.contains(id) && (maybe || !self.maybe.contains(id))).map(|(v, _)| *v)
            .collect::<BTreeSet<_>>().into_iter().map(|v| format!("{:?}", value(v))).collect();
        live.sort();
        live
    }
    fn cover(&mut self, which: impl Fn(usize) -> bool) {
        let gone: Vec<usize> = self.puts.iter().filter(|(v, _)| which(*v)).map(|(_, id)| *id).collect();
        self.covered.extend(gone);
    }
}
fn value(at: usize) -> Value {
    match at { 0 => Value::String("red".into()), 1 => Value::String("blue".into()), 2 => Value::UnsignedInt(4), 3 => Value::Float(4.5), _ => Value::String("long".repeat(400)) }
}
fn fact(at: usize) -> Fact { Fact { the: "x/tag".parse().unwrap(), of: "id:cell".parse().unwrap(), is: value(at) } }
fn var(name: &str, or: usize) -> usize { std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or) }

#[tokio::test]
async fn cells() -> Result<()> {
    let (programs, seed) = (var("PROGRAMS", 100), var("SEED", 0));
    for n in [2, 3, 4] {
        let mut wrong = 0;
        for p in 0..programs {
            let mut g = Rng((p + seed) as u64 * 7 + n as u64);
            let steps: Vec<Step> = (0..14).map(|_| {
                let i = g.below(n);
                if g.below(2) == 0 { return Step::Pull(i, (i + 1 + g.below(n - 1)) % n); }
                Step::Commit(i, (0..1 + g.below(3)).map(|_| { let v = g.below(5); match g.below(4) { 0 | 1 => Write::Add(v), 2 => Write::Replace(v), _ => Write::Retract(v) } }).collect())
            }).collect();
            if let Err(error) = run(n, &steps).await {
                wrong += 1;
                println!("BAD n {n} program {}", p + seed);
                if wrong <= var("SHOW", 3) {
                    let (mut steps, mut error) = (steps, error);
                    // Shrink: leave out a step, or a write of one, while it still fails.
                    'again: loop {
                        for at in 0..steps.len() {
                            let mut fewer = steps.clone();
                            fewer.remove(at);
                            if let Err(e) = run(n, &fewer).await { steps = fewer; error = e; continue 'again; }
                            if let Step::Commit(i, writes) = &steps[at] {
                                for w in 0..writes.len() {
                                    if writes.len() == 1 { break; }
                                    let mut less = writes.clone(); less.remove(w);
                                    let mut fewer = steps.clone(); fewer[at] = Step::Commit(*i, less);
                                    if let Err(e) = run(n, &fewer).await { steps = fewer; error = e; continue 'again; }
                                }
                            }
                        }
                        break;
                    }
                    println!("CELL n {n} program {}: {error}\n  {steps:?}", p + seed);
                }
            }
        }
        println!("CELL {wrong} wrong of {programs} programs of {n} replicas from {seed}");
    }
    Ok(())
}

async fn run(n: usize, steps: &[Step]) -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = SpaceHandle { peer: peer.did(), name: unique_name("repo") }.open().perform(&env).await?;
    let mut b: Vec<Branch> = Vec::new();
    for i in 0..n { b.push(repo.branch(format!("b{i}")).open().perform(&env).await?); }
    let mut m = vec![Model::default(); n];
    let (mut next, mut rounds) = (0, 0);
    let mut queue: Vec<Step> = steps.to_vec();
    loop {
        let before: Vec<_> = b.iter().map(|b| b.revision()).collect();
        for step in queue.drain(..) {
            let at = match &step {
                Step::Commit(i, writes) => {
                    let mut made = Changes::new();
                    for write in writes {
                        match write {
                            Write::Add(v) => { let f = fact(*v); made.associate(f.the, f.of, f.is, Cardinality::Many); }
                            Write::Replace(v) => { let f = fact(*v); made.associate(f.the, f.of, f.is, Cardinality::One); }
                            Write::Retract(v) => { let f = fact(*v); made.dissociate(f.the, f.of, f.is); }
                        }
                    }
                    let before = held(&b[*i], &env).await?;
                    b[*i].transaction().assert(made).commit().publish().perform(&env).await?;
                    // What the commit took out is what no longer stands where
                    // it was made: a merge is to take out that and no more.
                    let after = held(&b[*i], &env).await?;
                    let model = &mut m[*i];
                    model.cover(|v| !after.contains(&format!("{:?}", value(v))));
                    for (at, write) in writes.iter().enumerate() {
                        // A replacement by the value that is elected already
                        // writes nothing (`Cardinality::settle`).
                        if let Write::Replace(v) = write
                            && before.contains(&format!("{:?}", value(*v)))
                            && !writes[..at].iter().any(|w| matches!(w, Write::Retract(r) if r == v))
                        {
                            model.maybe.insert(next);
                        }
                        if let Write::Add(v) | Write::Replace(v) = write && after.contains(&format!("{:?}", value(*v))) {
                            model.puts.insert((*v, next));
                            next += 1;
                        }
                    }
                    ensure!(model.allows(&after), "the commit itself: holds {} for {}", short(&after), short(&model.live(false)));
                    *i
                }
                Step::Pull(i, j) => {
                    if b[*j].revision().is_none() { continue; }
                    b[*i].pull(Download::MinimalRanges).from(&b[*j]).perform(&env).await?;
                    let other = m[*j].clone();
                    m[*i].puts.extend(other.puts);
                    m[*i].covered.extend(other.covered);
                    m[*i].maybe.extend(other.maybe);
                    *i
                }
            };
            let held = held(&b[at], &env).await?;
            ensure!(m[at].allows(&held), "round {rounds}, {step:?}: b{at} holds {} and should hold {}", short(&held), short(&m[at].live(false)));
        }
        if rounds > 0 && before.iter().zip(&b).all(|(before, b)| *before == b.revision()) { break; }
        rounds += 1;
        ensure!(rounds < 14, "still moving after {rounds} rounds");
        for i in 0..n { for j in 0..n { if i != j { queue.push(Step::Pull(i, j)); } } }
    }
    let trees: BTreeSet<String> = b.iter().map(|b| format!("{:?}", b.revision().map(|r| r.tree))).collect();
    ensure!(trees.len() == 1, "settled on {} trees", trees.len());
    Ok(())
}
fn short(held: &[String]) -> String { format!("{:?}", held.iter().map(|h| h.chars().take(24).collect::<String>()).collect::<Vec<_>>()) }

async fn held<E>(branch: &Branch, env: &E) -> Result<Vec<String>>
where
    E: dialog_repository::registry::RegistryEnv,
{
    let mut held: Vec<String> = vec![];
    let rows = branch.claims().select(Selector::new().the("x/tag".parse()?)).to_owned().perform(env).await?;
    futures_util::pin_mut!(rows);
    while let Some(row) = rows.next().await { held.push(format!("{:?}", row?.is)); }
    held.sort();
    Ok(held)
}
