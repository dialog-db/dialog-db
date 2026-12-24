//! review probe: stored versions of every fact, after any commits, pulls and resets
use std::collections::{BTreeMap, BTreeSet};
use anyhow::Result; use futures_util::{StreamExt as _, stream::iter};
use dialog_corpus::{Cardinality, Datum, EntityKey, Fact, Instruction, Key, State, Value, history::Version, merge};
use dialog_peer::helpers::test_session_with_peer; use dialog_peer::{Peer, PeerSpace, Session};
use dialog_search_tree::Manifest; use crate::helpers::test_repo; use crate::{Branch, Download, Revision};
struct Rng(u64); impl Rng { fn below(&mut self, n: usize) -> usize { self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9); z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb); ((z ^ (z >> 31)) % n as u64) as usize } }
fn env(k: &str, d: usize) -> usize { std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d) }
#[derive(Clone, Copy, Debug, PartialEq)] enum W { Many, One, Drop }
#[derive(Clone, Debug)] enum Step { Commit(usize, Vec<(W, usize, usize)>), Burst(usize, usize), Pull(usize, usize), Reset(usize, usize) }
const ENTS: usize = 3;
fn value(v: usize) -> Value { match v { 0 => Value::String("a".into()), 1 => Value::String("b".into()), 2 => Value::SignedInt(4), 3 => Value::Float(4.3), 4 => Value::Float(4.0), _ => Value::String("long".repeat(3000)) } }
fn fact(e: usize, v: usize) -> Fact { Fact { the: "test/fact".parse().unwrap(), of: format!("id:{e}").parse().unwrap(), is: value(v) } }
type Id = (usize, usize, Version);
#[derive(Clone, Default)] struct Seen { writes: BTreeSet<Id>, covered: BTreeSet<Id> }
impl Seen { fn live(&self) -> BTreeSet<Id> { self.writes.iter().filter(|x| !self.covered.contains(x)).copied().collect() } fn see(&mut self, o: &Seen) { self.writes.extend(&o.writes); self.covered.extend(&o.covered); } }
async fn stored<S: PeerSpace>(b: &Branch, op: &Peer<S, Session>, vals: usize) -> Result<(BTreeSet<Id>, bool)> {
  let Some(head) = b.revision() else { return Ok((BTreeSet::new(), true)) }; let tree = crate::Index::at(b.subject(), dialog_common::Blake3Hash::from(*head.tree.hash()));
  let mut all: BTreeMap<Key, Datum> = BTreeMap::new(); { let s = tree.stream_range(merge::data_scope()[0].clone(), op); futures_util::pin_mut!(s); while let Some(x) = s.next().await { let x = x?; if let State::Added(d) = x.value { all.insert(x.key, d); } } }
  let mut out = BTreeSet::new(); let mut same = true;
  for e in 0..ENTS { for v in 0..vals { let k = EntityKey::from_fact(&fact(e, v), &Manifest::default()).into_key(); let ks = merge::covered_keys(&k).unwrap(); let d: Vec<_> = ks.iter().map(|k| all.get(k).cloned()).collect(); same &= d[0] == d[1] && d[1] == d[2]; if let Some(d) = &d[0] { out.extend(d.versions().map(|w| (e, v, *w))); } } } Ok((out, same)) }
fn say(s: &BTreeSet<Id>) -> String { s.iter().map(|(e, v, w)| format!("{e}/{v}@{:?}.{:02x}", w.edition, w.origin.key_bytes_first())).collect::<Vec<_>>().join(" ") }
trait First { fn key_bytes_first(&self) -> u8; } impl First for dialog_corpus::history::Origin { fn key_bytes_first(&self) -> u8 { format!("{self:?}").bytes().fold(7u8, |a, b| a.wrapping_mul(31).wrapping_add(b)) } }
async fn play<S: PeerSpace>(op: &Peer<S, Session>, peer: &Peer<S>, reps: usize, steps: &[Step], vals: usize) -> Result<Option<String>> {
  let repo = test_repo(op, peer).await; let mut b = vec![]; for i in 0..reps { b.push(repo.branch(format!("b{i}").as_str()).open().perform(op).await?); }
  let mut seen = vec![Seen::default(); reps]; let mut old: Vec<Vec<(Revision, Seen)>> = vec![vec![]; reps]; let mut pad = 0;
  let mut all = steps.to_vec(); let n = all.len(); for _ in 0..4 { for x in 0..reps { for y in 0..reps { if x != y { all.push(Step::Pull(x, y)); } } } }
  for (at, s) in all.iter().enumerate() { let mut commits: Vec<(usize, Vec<Instruction>)> = vec![]; let i = match s {
      Step::Commit(i, ws) => { commits.push((*i, ws.iter().map(|(w, e, v)| match w { W::Many => Instruction::Assert(fact(*e, *v), Cardinality::Many), W::One => Instruction::Assert(fact(*e, *v), Cardinality::One), W::Drop => Instruction::Retract(fact(*e, *v)) }).collect())); *i }
      Step::Burst(i, n) => { for _ in 0..*n { pad += 1; commits.push((*i, vec![Instruction::Assert(Fact { the: "test/pad".parse()?, of: format!("pad:{pad}").parse()?, is: Value::String("pad".repeat(60)) }, Cardinality::Many)])); } *i }
      Step::Pull(i, j) => { if b[*j].revision().is_none() { continue; } b[*i].pull(Download::MinimalRanges).from(&b[*j]).perform(op).await?; let o = seen[*j].clone(); seen[*i].see(&o); *i }
      Step::Reset(i, back) => { if old[*i].is_empty() { continue; } let k = old[*i].len() - 1 - back.min(&(old[*i].len() - 1)); let (r, m) = old[*i][k].clone(); b[*i].reset(r).perform(op).await?; old[*i].truncate(k + 1); seen[*i] = m; *i } };
    for (i, ins) in commits { let (before, _) = stored(&b[i], op, vals).await?; b[i].commit(iter(ins)).machinery().perform(op).await?; let (after, _) = stored(&b[i], op, vals).await?; seen[i].writes.extend(&after); seen[i].covered.extend(before.difference(&after)); }
    let (have, same) = stored(&b[i], op, vals).await?; let want = seen[i].live(); if env("TRACE", 0) == 1 && at < n { println!("  TR {at} {s:?}\n     holds [{}] model [{}]", say(&have), say(&want)); }
    if at + 1 == all.len() { if env("ONWARD", 0) == 1 { println!("  END holds [{}] model [{}]", say(&have), say(&want)); } } if (have != want || !same) && env("ONWARD", 0) == 1 { println!("  OFF step {at} {s:?} holds [{}] model [{}]", say(&have), say(&want)); }
    if env("ONWARD", 0) == 0 && (have != want || !same) { let f = |s: &BTreeSet<Id>| s.iter().map(|(e, v, _)| (*e, *v)).collect::<BTreeSet<_>>(); let kind = if !same { "ORDERINGS-DIFFER" } else if !f(&want).is_subset(&f(&have)) { "FACT-LOST" } else if !f(&have).is_subset(&f(&want)) { "FACT-BACK" } else { "VERSIONS" };
      return Ok(Some(format!("{kind} step {at} {s:?}: missing [{}] extra [{}]", say(&want.difference(&have).copied().collect()), say(&have.difference(&want).copied().collect())))); }
    if let Some(r) = b[i].revision() { old[i].push((r, seen[i].clone())); }
    if at + 1 == all.len() || at + 1 == n { let _ = n; } }
  let t: BTreeSet<String> = b.iter().filter_map(|b| b.revision()).map(|r| format!("{:?}", r.tree)).collect(); if t.len() > 1 { return Ok(Some(format!("APART {} trees after four rounds", t.len()))); } Ok(None) }
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn random() -> Result<()> {
  let (seed, programs, vals, one, resets, len, mixed) = (env("SEED", 1), env("PROGRAMS", 100), env("VALS", 3), env("ONE", 1), env("RESETS", 0), env("LEN", 24), env("MIXED", 1)); let root = tempfile::tempdir()?;
  let mut kinds: BTreeMap<String, usize> = BTreeMap::new(); let mut shown = 0;
  for p in 0..programs { let mut g = Rng((seed * 100_000 + p) as u64); let reps = 2 + g.below(3); let mut steps = vec![];
    for _ in 0..len { let i = g.below(reps); steps.push(match g.below(12) { 0..=4 => Step::Pull(i, (i + 1 + g.below(reps - 1)) % reps), 5 => Step::Burst(i, 3 + g.below(env("BURST", 9))), 6 if resets > 0 => Step::Reset(i, 1 + g.below(4)), _ => Step::Commit(i, (0..1 + g.below(3)).map(|_| (match g.below(7) { 0 | 1 => W::Drop, 2 | 3 if one > 0 => W::One, _ => W::Many }, g.below(ENTS), g.below(vals))).collect::<Vec<_>>().into_iter().take(if mixed > 0 { 3 } else { 1 }).fold(vec![], |mut a: Vec<(W, usize, usize)>, x| { if env("SOLO", 0) == 0 || a.iter().all(|y| y.1 != x.1 || y.2 == x.2) { a.push(x); } a })) }); }
    if env("YOUNG", 0) == 1 { let mut first = vec![Step::Commit(0, vec![(W::Many, 0, 0)])]; first.extend((1..reps).map(|i| Step::Pull(i, 0))); let at = steps.len() / 2; let who = g.below(reps); steps.insert(at, Step::Commit(who, vec![(W::Drop, 0, 0)])); steps.splice(0..0, first); }
    let go = async |steps: &[Step]| -> Result<Option<String>> { if env("FS", 0) == 1 { let (s, q) = crate::helpers::filesystem_session_with_peer(&root.path().join(format!("{p}-{}", steps.len()))).await?; play(&s, &q, reps, steps, vals).await } else { let (s, q) = test_session_with_peer().await; play(&s, &q, reps, steps, vals).await } };
    let r = go(&steps).await.unwrap_or_else(|e| Some(format!("ERROR {e:#}"))); let Some(r) = r else { continue }; let kind = r.split(' ').next().unwrap().to_string(); *kinds.entry(kind.clone()).or_default() += 1; if env("LIST", 0) == 1 { println!("PL {seed}/{p} {kind}"); } if shown >= env("SHOW", 2) { continue; } shown += 1;
    let mut at = 0; while at < steps.len() { let mut less = steps.clone(); less.remove(at); if go(&less).await.unwrap_or_else(|e| Some(format!("ERROR {e:#}"))).is_some_and(|x| x.starts_with(&kind)) { steps = less; } else { at += 1; } }
    println!("PK {seed}/{p} reps {reps} {r}\n   least {steps:?}\n   {:?}", go(&steps).await.unwrap_or_else(|e| Some(format!("ERROR {e:#}")))); }
  println!("PK seed {seed} programs {programs} vals {vals} one {one} resets {resets} mixed {mixed} solo {} fs {} wrong {kinds:?}", env("SOLO", 0), env("FS", 0)); Ok(()) }
/// 41/43 and 41/66 of the review of #1229, their rule rows as plain facts.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn rows() -> Result<()> { use Step::*;
  let put = |b: usize, rows: &[(usize, usize)]| Commit(b, rows.iter().map(|(e, v)| (W::Many, *e, *v)).collect()); let end = [Pull(0, 1), Pull(1, 2), Pull(2, 0), Pull(0, 1), Pull(1, 2)];
  // rule 1 is entity 0, rule 9 entity 1; the relation is the value.
  let mut a = vec![put(2, &[(0, 0), (0, 1)]), put(2, &[(0, 0), (0, 1)]), put(1, &[(1, 0), (1, 1)]), Pull(1, 2), Pull(0, 1), put(0, &[(0, 1)]), Pull(0, 2), put(2, &[(0, 0), (0, 1)])]; a.extend(end.clone());
  // rules 1, 4, 7 are entities 0, 1, 2; the rest one fact each beside them, as pads.
  let mut b = vec![Burst(1, 1), put(2, &[(0, 0), (2, 0), (2, 1)]), put(2, &[(2, 0)]), put(2, &[(0, 0)]), Pull(2, 1), Burst(2, 1), put(2, &[(0, 0), (1, 0), (1, 1)]), Pull(1, 2), Pull(0, 1), put(1, &[(1, 0)]), put(1, &[(2, 0), (2, 1)]), put(0, &[(1, 1)]), Burst(0, 1), put(2, &[(0, 0), (1, 0), (1, 1)]), put(1, &[(2, 0), (2, 1)]), Pull(0, 2)]; b.extend(end);
  for (name, steps) in [("41/43", a), ("41/66", b)] { let mut said = BTreeMap::<String, usize>::new(); for _ in 0..10 { let (s, q) = test_session_with_peer().await; *said.entry(play(&s, &q, 3, &steps, 3).await?.unwrap_or("right".into()).split(" step").next().unwrap().to_string()).or_default() += 1; } println!("RW {name}: {said:?}"); } Ok(()) }
/// Two tags written in one commit, one retracted, through a transaction and a select.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn third() -> Result<()> { use dialog_query::the; use dialog_corpus::Selector; use futures_util::TryStreamExt as _;
  for (name, together, pad_a, pad_b) in [("one commit", true, 0, 1), ("two commits", false, 0, 1), ("one commit, screen", true, 0, 3), ("one commit, graft", true, 12, 12)] { let (op, peer) = test_session_with_peer().await; let repo = test_repo(&op, &peer).await; let a = repo.branch("a").open().perform(&op).await?; let b = repo.branch("b").open().perform(&op).await?; let e: dialog_corpus::Entity = "id:doc".parse()?;
    let tags = |x: &str| the!("doc/tag").of(e.clone()).is(x.to_string()).cardinality(Cardinality::Many);
    if together { a.transaction().assert(tags("red")).assert(tags("blue")).commit().publish().perform(&op).await?; } else { a.transaction().assert(tags("red")).commit().publish().perform(&op).await?; a.transaction().assert(tags("blue")).commit().publish().perform(&op).await?; }
    b.pull(Download::MinimalRanges).from(&a).perform(&op).await?; a.transaction().retract(tags("red")).commit().publish().perform(&op).await?;
    for k in 0..pad_a { a.transaction().assert(the!("doc/n").of(e.clone()).is(format!("a{k}")).cardinality(Cardinality::Many)).commit().publish().perform(&op).await?; } for k in 0..pad_b { b.transaction().assert(the!("doc/n").of(e.clone()).is(format!("b{k}")).cardinality(Cardinality::Many)).commit().publish().perform(&op).await?; }
    let mut said = vec![]; for (x, y, n) in [(&b, &a, "b pulls a"), (&a, &b, "a pulls b")] { x.pull(Download::MinimalRanges).from(y).perform(&op).await?; let mut t = vec![]; for z in [&a, &b] { let f: Vec<_> = z.claims().select(Selector::new().the("doc/tag".parse()?)).to_owned().perform(&op).await?.try_collect().await?; t.push(f.into_iter().map(|f| format!("{:?}", f.is)).collect::<Vec<_>>()); } said.push(format!("{n}: a {:?} b {:?}", t[0], t[1])); }
    println!("TH {name}: {}", said.join("; ")); } Ok(()) }

/// The least mixed-number programs of seed 22, step by step.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn mixed() -> Result<()> { use Step::*; use W::*;
  let all: Vec<(&str, usize, Vec<Step>)> = vec![
    ("22/75", 2, vec![Commit(1, vec![(Many, 2, 3)]), Pull(0, 1), Commit(1, vec![(Many, 2, 2), (One, 2, 2), (One, 2, 2)]), Pull(1, 0)]),
    ("22/75 full", 2, vec![Commit(0, vec![(Drop, 0, 2), (Many, 1, 3)]), Commit(1, vec![(Many, 2, 3)]), Pull(0, 1), Commit(1, vec![(Many, 2, 2), (One, 2, 2), (One, 2, 2)]), Pull(1, 0)]),
    ("22/68", 4, vec![Burst(3, 4), Commit(1, vec![(One, 0, 3)]), Commit(1, vec![(Many, 0, 2)]), Pull(0, 1), Pull(2, 0), Commit(1, vec![(One, 0, 2)])]),
    ("22/16", 2, vec![Commit(1, vec![(Many, 1, 1)]), Commit(1, vec![(Many, 1, 2)]), Commit(0, vec![(One, 1, 3)]), Pull(1, 0), Pull(0, 1), Commit(1, vec![(One, 1, 2)]), Commit(0, vec![(Many, 2, 2)]), Pull(1, 0)]),
    ("4.3 one, 4 one", 2, vec![Commit(1, vec![(One, 2, 3)]), Pull(0, 1), Commit(1, vec![(One, 2, 2)]), Pull(1, 0), Pull(0, 1)])];
  for (name, reps, steps) in all { println!("MX {name}"); let (s, q) = test_session_with_peer().await; println!("MX {name}: {:?}", play(&s, &q, reps, &steps, 4).await?); } Ok(()) }

/// Steps of STEPS: `c1 m23 o22 d10`, `p01`, `b1 5`, split by `;`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn replay() -> Result<()> { let n = |c: Option<char>| c.and_then(|c| c.to_digit(10)).unwrap_or(0) as usize;
  let steps: Vec<Step> = std::env::var("STEPS")?.split(';').map(|t| { let mut w = t.split_whitespace(); let h = w.next().unwrap(); let mut c = h.chars(); let k = c.next(); let i = n(c.next()); match k { Some('c') => Step::Commit(i, w.map(|x| { let mut c = x.chars(); let k = match c.next() { Some('m') => W::Many, Some('o') => W::One, _ => W::Drop }; (k, n(c.next()), n(c.next())) }).collect()), Some('b') => Step::Burst(i, w.next().unwrap().parse().unwrap()), _ => Step::Pull(i, n(c.next())) } }).collect();
  let (s, q) = test_session_with_peer().await; println!("RP {:?}", play(&s, &q, env("REPS", 3), &steps, 4).await?); Ok(()) }
