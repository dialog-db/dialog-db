//! review probe
use super::*;
use dialog_query::rule::InduceDescriptor;
use dialog_common::Blake3Hash;
use std::collections::{BTreeMap, BTreeSet};
use serde_json::{Value as J, json};
type Key = (u64, [u8; 32]);
fn v(n: &str) -> J { json!({"?":{"name":n}}) }
fn reads(the: &str, as_: Option<&str>, is: J) -> J { json!({"assert":{"with":{"value":{"the":the,"as":as_,"cardinality":"many"}}},"where":{"this":v("this"),"value":is}}) }
fn clean(j: &mut J) { match j { J::Object(m)=>{ if m.get("as")==Some(&J::Null) {m.remove("as");} m.values_mut().for_each(clean) } J::Array(a)=>a.iter_mut().for_each(clean), _=>{} } }
fn build(mut body: J) -> Result<DeductiveRule> { clean(&mut body); Ok(serde_json::from_value::<DeduceDescriptor>(body)?.compile()?) }
#[derive(Clone, Debug)]
struct R { k: usize, head: usize, under: Option<usize>, from: Vec<(usize, Option<usize>)>, need: Option<(usize, Option<usize>)>, gives: Option<usize>, also: Option<(usize, Option<usize>)>, ids: BTreeMap<usize, Entity>, rule: DeductiveRule }
const T: [&str; 3] = ["text:", "integer:", "float:"];
impl R {
  fn new(k: usize, head: usize, under: Option<usize>, from: Vec<(usize, Option<usize>)>, need: Option<(usize, Option<usize>)>, gives: Option<usize>) -> Result<R> { Self::two(k, head, under, from, need, gives, None) }
  fn two(k: usize, head: usize, under: Option<usize>, from: Vec<(usize, Option<usize>)>, need: Option<(usize, Option<usize>)>, gives: Option<usize>, also: Option<(usize, Option<usize>)>) -> Result<R> {
    let to = match gives { Some(j) => format!("n/j{j}"), None => format!("r/a{head}") };
    let mut when = vec![reads(&format!("m/k{k}"), under.map(|t| T[t]).or(Some("text:")), v("v"))];
    for (r, t) in &from { when.push(reads(&format!("r/a{r}"), t.map(|t| T[t]), json!({"?":{}}))); }
    if let Some((j, t)) = need { when.push(reads(&format!("n/j{j}"), t.map(|t| T[t]), json!({"?":{}}))); }
    let mut heads = vec![json!({"attribute":{"the":to,"as":under.map(|t| T[t]),"cardinality":"many"},"of":v("this"),"is":v("v")})]; if let Some((h, t)) = also { heads.push(json!({"attribute":{"the":format!("r/a{h}"),"as":t.map(|t| T[t]),"cardinality":"many"},"of":v("this"),"is":v("v")})); }
    let not = NOT.with(|x| x.take()); let mut body = json!({"deduce":heads,"when":when}); if let Some(x) = not { body["unless"] = json!([reads(&format!("r/a{x}"), None, json!({"?":{}}))]); }
    let mut rule = build(body)?;
    if let Some((j, _)) = need { rule = rule.needing(vec![format!("n/j{j}")])?; }
    let mut ids = BTreeMap::new(); if gives.is_none() { let heads = rule.heads()?; for h in std::iter::once(head).chain(also.map(|(h, _)| h)) { let name = format!("a{h}"); let of: Vec<_> = heads.iter().filter(|x| format!("{:?}", x.field.the()).contains(&name)).collect(); assert_eq!(of.len(), 1, "{:?}", heads.iter().map(|x| format!("{:?}", x.field.the())).collect::<Vec<_>>()); ids.insert(h, of[0].rule.this()); } }
    Ok(R { k, head, under, from, need, gives, also, ids, rule })
  }
  fn concludes(&self) -> Vec<(usize, Option<usize>)> { let mut c = vec![(self.head, self.under)]; c.extend(self.also); c
  }
  fn mark(&self) -> String { match self.under { None | Some(0) => format!("text:k{}", self.k), Some(1) => format!("integer:{}", 1000 + self.k), _ => format!("float:{}", 2000.5 + self.k as f64) } }
}
thread_local! { static NOT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) }; }
type Item<'a> = (usize, Option<usize>, &'a [(usize, Option<usize>)]);
fn items<'a>(rules: &[&'a R]) -> Vec<Item<'a>> { rules.iter().flat_map(|r| r.concludes().into_iter().map(|(h, u)| (h, u, &r.from[..]))).collect() }
/// Types twice on a cycle of `rules` (relations 0..n).
fn typed(n: usize, rules: &[&R]) -> BTreeMap<usize, BTreeSet<usize>> { typed_of(n, &items(rules)) }
fn typed_of(n: usize, items: &[Item<'_>]) -> BTreeMap<usize, BTreeSet<usize>> {
  let mut reach = vec![vec![false; n]; n];
  for (h, _, from) in items { for (f, _) in *from { reach[*h][*f] = true; } }
  for k in 0..n { for i in 0..n { for j in 0..n { if reach[i][k] && reach[k][j] { reach[i][j] = true; } } } }
  let mut out: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
  for (h, u, from) in items { if !reach[*h][*h] { continue; }
    if let Some(t) = u { out.entry(*h).or_default().insert(*t); }
    for (f, t) in *from { if let Some(t) = t && reach[*f][*h] { out.entry(*f).or_default().insert(*t); } } }
  out
}
/// The rules in force of those held, by the text of the pull request, a head at a time.
fn by_head(n: usize, pool: &[R], held: &BTreeMap<usize, Key>, rows: &BTreeMap<(usize, usize), Key>) -> (BTreeSet<(usize, usize)>, BTreeSet<usize>) {
  let first = |j: usize| held.iter().filter(|(k, _)| pool[**k].gives == Some(j)).map(|(_, at)| *at).min();
  let mut order: Vec<(Key, (Entity, Entity), usize, usize, Option<usize>)> = vec![]; let mut waiting = BTreeSet::new();
  for (k, at) in held { let r = &pool[*k]; if r.gives.is_some() { continue; }
    let d = match r.need { None => None, Some((j, _)) => match first(j) { None => { waiting.insert(*k); continue; } d => d } };
    for (h, u) in r.concludes() { let own = rows.get(&(*k, h)).copied().unwrap_or(*at); order.push((d.map_or(own, |d| d.max(own)), (r.rule.this(), r.ids[&h].clone()), *k, h, u)); } }
  order.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
  let mut kept: Vec<Item<'_>> = vec![]; let mut aside = BTreeSet::new();
  for (_, _, k, h, u) in order { kept.push((h, u, &pool[k].from)); if typed_of(n, &kept).values().any(|t| t.len() > 1) { kept.pop(); aside.insert((k, h)); } }
  (aside, waiting)
}
fn oracle(n: usize, pool: &[R], held: &BTreeMap<usize, Key>) -> (BTreeSet<usize>, BTreeSet<usize>) { let (a, w) = by_head(n, pool, held, &BTreeMap::new()); (a.into_iter().map(|(k, _)| k).collect(), w) }
struct Rng(u64);
impl Rng { fn below(&mut self, n: usize) -> usize { self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9); z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb); ((z ^ (z >> 31)) % n as u64) as usize } }
fn key(b: &Branch) -> Key { let v = b.revision().unwrap().version(); let e: u64 = format!("{}", u64::from_be_bytes(v.key_bytes()[..8].try_into().unwrap())).parse().unwrap(); (e, *Blake3Hash::hash(&v.key_bytes()).as_bytes()) }
async fn facts<S: PeerSpace>(b: &Branch, op: &Peer<S, Session>, n: usize, pool: &[R]) -> Result<()> {
  let a: Entity = "id:alice".parse()?; let mut c = Changes::new();
  let mut put = |the: String, val: Value| { let the: dialog_corpus::Relation = the.parse().unwrap(); c.associate(the, a.clone(), val, dialog_corpus::Cardinality::Many); };
  for r in (0..n).map(|r| format!("r/a{r}")).chain((0..2).map(|j| format!("n/j{j}"))) { put(r.clone(), Value::String("base".into())); put(r.clone(), Value::SignedInt(1)); put(r, Value::Float(1.5)); }
  for r in pool { put(format!("m/k{}", r.k), match r.under { None | Some(0) => Value::String(format!("k{}", r.k)), Some(1) => Value::SignedInt(1000 + r.k as i128), _ => Value::Float(2000.5 + r.k as f64) }); }
  arrive(b, op, c).await?; Ok(())
}
/// Which rules answer: by a read of each head alone.
fn marks(rows: &[String], pool: &[R], head: usize) -> BTreeSet<usize> { pool.iter().filter(|r| r.gives.is_none() && r.concludes().iter().any(|(h, _)| *h == head) && rows.iter().any(|row| row.ends_with(&format!(" {}", r.mark())))).map(|r| r.k).collect() }
fn outer(n: usize, i: usize) -> Result<DeductiveRule> { let mut when = vec![reads(&format!("r/a{i}"), None, v("v"))]; for r in 0..n { when.push(reads(&format!("r/a{r}"), None, json!({"?":{}}))); } for j in 0..2 { when.push(reads(&format!("n/j{j}"), None, json!({"?":{}}))); } build(json!({"deduce":[{"attribute":{"the":format!("z/o{i}"),"cardinality":"many"},"of":v("this"),"is":v("v")}],"when":when})) }

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn random() -> Result<()> {
  let env = |k: &str, d: usize| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
  let (seed, programs, needs, fs) = (env("SEED", 1), env("PROGRAMS", 40), env("NEEDS", 1), env("FS", 0));
  let root = tempfile::tempdir()?;
  if fs == 1 { let (s, p) = filesystem_session_with_peer(root.path()).await?; run(&s, &p, seed, programs, needs).await } else { let (s, p) = test_session_with_peer().await; run(&s, &p, seed, programs, needs).await }
}
async fn run<S: PeerSpace>(op: &Peer<S, Session>, peer: &Peer<S>, seed: usize, programs: usize, needs: usize) -> Result<()> {
  let (mut tried, mut new_refusal, mut half, mut sound) = (0, 0, 0, 0); let mut split = 0; let mut rewrote = 0; let (mut with_aside, mut with_wait, mut wrong, mut refusals, mut landed, mut asides) = (0, 0, 0, 0, 0, 0);
  for program in std::env::var("ONLY").ok().and_then(|v| v.parse::<usize>().ok()).map_or(0..programs, |o| o..o + 1) {
    let mut g = Rng((seed * 100_000 + program) as u64); let repo = test_repo(op, peer).await;
    let n = 2 + g.below(3); let mut pool: Vec<R> = vec![]; let mut ids = BTreeSet::new();
    let size = 5 + g.below(6); let set = |k: &str| usize::from(std::env::var(k).is_ok()); let (heads, single) = (set("HEADS"), set("SINGLE"));
    while pool.len() < size {
      let k = pool.len(); let ty = |g: &mut Rng| match g.below(6) { 0 | 1 => Some(0), 2 | 3 => Some(1), 4 => Some(2), _ => None };
      let r = if needs > 0 && g.below(6) == 0 { R::new(k, 0, ty(&mut g), vec![], None, Some(g.below(2)))? } else {
        let from = (0..g.below(3)).map(|_| (g.below(n), ty(&mut g))).collect(); let need = (needs > 0 && g.below(4) == 0).then(|| (g.below(2), if needs > 1 { ty(&mut g) } else { None }));
        let (h, u) = (g.below(n), ty(&mut g)); let also = (heads > 0 && g.below(3) == 0).then(|| ((h + 1 + g.below(n - 1)) % n, u)); R::two(k, h, u, from, need, None, also)? };
      if ids.insert(r.rule.this()) { pool.push(r); } }
    let outers = (0..n).map(|i| outer(n, i)).collect::<Result<Vec<_>>>()?;
    let mut reps = vec![]; let mut held: Vec<BTreeMap<usize, Key>> = vec![BTreeMap::new(); 3]; let mut whole: Vec<BTreeSet<usize>> = vec![];
    let first = repo.branch("b0").open().perform(op).await?; facts(&first, op, n, &pool).await?; plant(&first, op, &outers.iter().collect::<Vec<_>>()).await?; reps.push(first);
    for i in 1..3 { let b = repo.branch(format!("b{i}").as_str()).open().perform(op).await?; pull(&b, &reps[0], op).await?; reps.push(b); }
    let mut log = vec![];
    let mut sub = vec![]; for i in 0..n { sub.push(reps[1].subscribe(query(&format!("r/a{i}"), None, None)?)); } let mut live: Vec<BTreeSet<String>> = vec![BTreeSet::new(); n];
    whole.resize(3, BTreeSet::new());
    let steps = 6 + g.below(8);
    for step in 0..steps {
      let b = g.below(3);
      if std::env::var("ROWS").is_ok() && g.below(3) == 0 { let two: Vec<usize> = held[b].keys().copied().filter(|k| pool[*k].also.is_some()).collect(); if !two.is_empty() { let k = two[g.below(two.len())]; let c = pool[k].concludes(); let h = c[g.below(2)].0; let mut ch = Changes::new(); ch.associate("dialog.rule/derives".parse::<dialog_corpus::Relation>()?, pool[k].rule.this(), Value::Entity(format!("on:r/a{h}").parse()?), dialog_corpus::Cardinality::Many); arrive(&reps[b], op, ch).await?; rewrote += 1; log.push(format!("row b{b} {k}/a{h}")); } }
      if std::env::var("IND").is_ok() && g.below(3) == 0 { let (h, f) = (g.below(n), g.below(n)); let (u, t) = (T[g.below(3)], T[g.below(3)]); let i = inducing(&format!("r/a{h}"), u, &format!("r/a{f}"), t)?; let mut ch = Changes::new(); i.assert(&mut ch); arrive(&reps[b], op, ch).await?; log.push(format!("induce b{b} r{h} {u} <- r{f} {t}")); }
      match g.below(10) {
        0..=5 => { let ks: BTreeSet<usize> = (0..if single == 1 { 1 } else { 1 + g.below(3) }).map(|_| g.below(pool.len())).collect(); let rules: Vec<&DeductiveRule> = ks.iter().map(|k| &pool[*k].rule).collect();
          if g.below(if std::env::var("SAVES").is_ok() { 1 } else { 3 }) == 0 {
            let before = reps[b].revision(); let answer = install(&reps[b], op, &rules).await;
            // The verdict against the text: a relation on a cycle has two types after, one of them new.
            let force = |ks: &BTreeSet<usize>| -> Vec<usize> { ks.iter().copied().filter(|k| pool[*k].gives.is_none() && pool[*k].need.is_none_or(|(j, _)| ks.iter().any(|d| pool[*d].gives == Some(j)))).collect() };
            let was: BTreeSet<usize> = held[b].keys().copied().collect(); let now: BTreeSet<usize> = was.union(&ks).copied().collect();
            let t = |ks: &BTreeSet<usize>| typed(n, &force(ks).iter().map(|k| &pool[*k]).collect::<Vec<_>>()); let _ = &t;
            let (hm, hw) = rows_key(&reps[b], op, &pool).await?; let was_out = by_head(n, &pool, &hm, &hw).0;
            let (mut am, mut aw) = (hm.clone(), hw.clone()); for k in &ks { let at = (u64::MAX, [255u8; 32]); am.insert(*k, at); for (h, _) in pool[*k].concludes() { aw.insert((*k, h), at); } }
            let out = by_head(n, &pool, &am, &aw).0; let brings = out.iter().any(|(k, _)| ks.contains(k) && !hm.contains_key(k)); let whole = ks.iter().any(|k| !hm.contains_key(k) && pool[*k].gives.is_none() && pool[*k].concludes().iter().all(|(h, _)| out.contains(&(*k, *h))));
            let live = |ks: &BTreeSet<usize>| -> BTreeMap<usize, BTreeSet<usize>> { let f = force(ks); let mut it: Vec<Item<'_>> = vec![]; for k in f { for (h, u) in pool[k].concludes() { if !was_out.contains(&(k, h)) || !hm.contains_key(&k) { it.push((h, u, &pool[k].from)); } } } typed_of(n, &it) };
            let (x, y) = (live(&was), live(&now));
            let caused = y.iter().any(|(r, ts)| ts.len() > 1 && ts.iter().any(|t| !x.get(r).is_some_and(|x| x.contains(t)))); let expect = caused || brings; tried += 1; new_refusal += usize::from(brings && !caused); if brings && !caused && !whole { half += 1; } if caused && !brings && out.is_subset(&was_out) { sound += 1; if sound == 1 { println!("SND {seed}/{program} write {ks:?} held {was:?} rules {:?}", was.union(&ks).map(|k| format!("{k}: r{} as {:?} <- {:?} also {:?}", pool[*k].head, pool[*k].under, pool[*k].from, pool[*k].also)).collect::<Vec<_>>()); } }
            let got = match &answer { Ok(()) => false, Err(CommitError::InvalidRule { reason: RuleError::TypedRecursion { .. }, .. }) => true, Err(e) => { println!("RV {seed}/{program} COMMIT ERR {e}"); wrong += 1; true } };
            if got != expect { wrong += 1; println!("RV {seed}/{program} step {step} VERDICT got {got} expect {expect} write {ks:?} held {was:?}"); }
            if got { refusals += 1; if reps[b].revision() != before { println!("RV WROTE ON REFUSAL"); wrong += 1; } log.push(format!("refused b{b} {ks:?}")); continue; }
          } else { plant(&reps[b], op, &rules).await?; }
          landed += 1; let at = key(&reps[b]); for k in &ks { held[b].insert(*k, at); } log.push(format!("put b{b} {ks:?}")); }
        _ => { let o = (b + 1 + g.below(2)) % 3; pull(&reps[b], &reps[o], op).await?; let from = held[o].clone(); for (k, at) in from { let e = held[b].entry(k).or_insert(at); *e = (*e).max(at); } log.push(format!("pull b{b}<-b{o}")); }
      }
      if std::env::var("TRACE").is_ok() { println!("TR step {step} {:?} b{b} head {:?}", log.last(), key(&reps[b]).0); for z in 0..3 { println!("TR    b{z} held {:?} rows {}", held[z].keys().collect::<Vec<_>>(), rows_of(&reps[z], op, &pool).await?); } }
      if b == 1 { for i in 0..n { if let Some(d) = sub[i].poll(op).await? { for r in spelled(&d.retracted)? { live[i].remove(&r); } for r in spelled(&d.asserted)? { live[i].insert(r); } } } }
    }
    // All three hold the same.
    for (a, b) in [(0, 1), (1, 2), (2, 0), (0, 1), (1, 2)] { pull(&reps[a], &reps[b], op).await?; if std::env::var("TRACE").is_ok() { println!("TR last b{a}<-b{b} head {} rows {}", key(&reps[a]).0, rows_of(&reps[a], op, &pool).await?); } let from = held[b].clone(); for (k, at) in from { let e = held[a].entry(k).or_insert(at); *e = (*e).max(at); } }
    for i in 0..n { if let Some(d) = sub[i].poll(op).await? { for r in spelled(&d.retracted)? { live[i].remove(&r); } for r in spelled(&d.asserted)? { live[i].insert(r); } } }
    let fresh = repo.branch("fresh").open().perform(op).await?; pull(&fresh, &reps[2], op).await?; let again = repo.branch("b0").open().perform(op).await?;
    let late = repo.branch("late").open().perform(op).await?; pull(&late, &reps[0], op).await?;
    // An induction over each relation, its commit reading the cycle.
    let mut c = Changes::new(); for i in 0..n { let mut body = json!({"induce":{"assert":[{"attribute":{"the":format!("log/i{i}"),"cardinality":"many"},"of":v("this"),"is":v("v")}]},"when":[reads("go/x", None, json!({"?":{}})), reads(&format!("r/a{i}"), None, v("v"))]}); clean(&mut body); serde_json::from_value::<InduceDescriptor>(body)?.compile()?.assert(&mut c); }
    arrive(&late, op, c).await?; let mut fired = true; if let Err(e) = late.transaction().assert(the!("go/x").of("id:alice".parse::<Entity>()?).is(1i64)).commit().publish().perform(op).await { println!("RV {seed}/{program} GO ERR {e}"); fired = false; }
    let mut bad = vec![];
    let mut actual: Vec<BTreeMap<usize, Key>> = vec![]; let mut rows_at: Vec<BTreeMap<(usize, usize), Key>> = vec![];
    for b in [&reps[0], &reps[1], &reps[2], &fresh, &again] { use futures_util::StreamExt as _; let mut m: BTreeMap<usize, Key> = BTreeMap::new(); let mut w = BTreeMap::new(); for r in &pool { let sel = dialog_corpus::Selector::new().the("dialog.rule/derives".parse::<dialog_corpus::Relation>()?).of(r.rule.this()); let mut st = Box::pin(b.claims().select(sel).perform(op).await?); while let Some(x) = st.next().await { let x = x?; if let Some((e, h)) = x.standing() { let at: Key = (u64::from_be_bytes(e.key_bytes()[..8].try_into().unwrap()), h); let old = m.entry(r.k).or_insert(at); *old = (*old).max(at); let is = format!("{:?}", x.value()?); for (c, _) in r.concludes() { if is.contains(&format!("on:r/a{c}")) { w.insert((r.k, c), at); } } } } } actual.push(m); rows_at.push(w); }
    for i in 0..3 { if actual[i] != held[i] { let lost: Vec<_> = held[i].keys().filter(|k| !actual[i].contains_key(k)).collect(); let mut said = String::new(); for round in 1..5 { for (x, y) in [(0, 1), (1, 2), (2, 0), (0, 1), (1, 2)] { let to = repo.branch(format!("h{program}-{i}-{x}").as_str()).open().perform(op).await?; if round == 1 && to.revision().is_none() { for z in 0..3 { let t = repo.branch(format!("h{program}-{i}-{z}").as_str()).open().perform(op).await?; t.reset(reps[z].revision().unwrap()).perform(op).await?; } } let from = repo.branch(format!("h{program}-{i}-{y}").as_str()).open().perform(op).await?; to.refresh(op).await?; pull(&to, &from, op).await?; } let mut n = vec![]; for x in 0..3 { let t = repo.branch(format!("h{program}-{i}-{x}").as_str()).open().perform(op).await?; let mut c = 0; for r in &pool { let q = query("dialog.rule/derives", None, Some(&r.rule.this()))?; c += usize::from(!t.select(q).perform(op).try_vec().await?.is_empty()); } n.push(c); } said += &format!(" round {round}: {n:?} of {:?};", held[i].len()); } let mut st = vec![]; for z in 0..3 { let t = repo.branch(format!("h{program}-{i}-{z}").as_str()).open().perform(op).await?; let x = rows_of(&t, op, &pool).await?; let a = set_aside(&t, op).await?.0; st.push((x, a, t.revision().map(|r| format!("{:?}", r.tree)))); } println!("RL after 20 more pulls each: standings alike {} set aside alike {} trees alike {}", st[0].0 == st[1].0 && st[1].0 == st[2].0, st[0].1 == st[1].1 && st[1].1 == st[2].1, st[0].2 == st[1].2 && st[1].2 == st[2].2); println!("RL heal {said}"); println!("RL {seed}/{program} b{i} lost {lost:?} other standing {:?}", held[i].iter().filter(|(k, at)| actual[i].get(k).is_some_and(|x| x != *at)).map(|(k, _)| *k).collect::<Vec<_>>()); } }
    for (name, b, h, at) in [("b0", &reps[0], &actual[0], 0), ("b1", &reps[1], &actual[1], 1), ("b2", &reps[2], &actual[2], 2), ("fresh", &fresh, &actual[3], 3), ("reopened", &again, &actual[4], 4)] {
      let (heads_out, waiting) = by_head(n, &pool, h, &rows_at[at]); let aside: BTreeSet<usize> = heads_out.iter().map(|(k, _)| *k).collect(); split += usize::from(name == "b0" && heads_out.iter().any(|(k, _)| pool[*k].concludes().iter().any(|(h, _)| !heads_out.contains(&(*k, *h))))); if name == "b0" { with_aside += usize::from(!aside.is_empty()); with_wait += usize::from(!waiting.is_empty()); asides += aside.len(); }
      let (listed, errors) = set_aside(b, op).await?; let listed: BTreeSet<usize> = pool.iter().filter(|r| listed.contains(&r.rule.this())).map(|r| r.k).collect();
      if listed != aside { bad.push(format!("{name}: listed {listed:?} oracle {aside:?} {errors:?}")); }
      for i in 0..n {
        let expect: BTreeSet<usize> = h.keys().copied().filter(|k| pool[*k].gives.is_none() && pool[*k].concludes().iter().any(|(h, _)| *h == i) && !heads_out.contains(&(*k, i)) && !waiting.contains(k)).collect();
        let rows = read(b, op, &format!("r/a{i}"), None).await?; if marks(&rows, &pool, i) != expect { bad.push(format!("{name}: r/a{i} answers {:?} oracle {expect:?}", marks(&rows, &pool, i))); }
        let wide = read(b, op, &format!("z/o{i}"), None).await?; if wide != rows { bad.push(format!("{name}: z/o{i} {wide:?} and r/a{i} {rows:?}")); }
        if name == "b1" { let l: Vec<String> = live[i].iter().cloned().collect(); if l != rows { bad.push(format!("live r/a{i} {l:?} and {rows:?}")); } }
        if name == "b0" && fired { let l: Vec<String> = read(&late, op, &format!("log/i{i}"), None).await?.into_iter().map(|r| r.replace("natural", "integer")).collect::<BTreeSet<_>>().into_iter().collect(); let rows: Vec<String> = rows.iter().map(|r| r.replace("natural", "integer")).collect::<BTreeSet<_>>().into_iter().collect(); if l != rows { bad.push(format!("induced r/a{i} {l:?} and {rows:?}")); } }
        for t in T { let of = read(b, op, &format!("r/a{i}"), Some(t)).await?; let want: BTreeSet<usize> = expect.iter().copied().filter(|k| pool[*k].under.map(|u| T[u]) == Some(t)).collect(); let got: BTreeSet<usize> = marks(&of, &pool, i).into_iter().filter(|k| pool[*k].under.is_some()).filter(|k| pool[*k].under.map(|u| T[u]) == Some(t)).collect(); if got != want { bad.push(format!("{name}: r/a{i} as {t} answers {got:?} oracle {want:?}")); } }
      }
    }
    if !bad.is_empty() {
      for (name, b) in [("b0", &reps[0]), ("b1", &reps[1]), ("b2", &reps[2]), ("fresh", &fresh), ("late", &late)] {
        println!("RD {seed}/{program} {name} head {:?} tree {:?}", key(b).0, b.revision().map(|r| format!("{:?}", r.tree)));
        for r in &pool { let id = r.rule.this(); for the in ["dialog.rule/derives", "dialog.rule/source", "dialog.rule/reads"] {
          let sel = dialog_corpus::Selector::new().the(the.parse::<dialog_corpus::Relation>()?).of(id.clone()); let rows: Vec<String> = { use futures_util::StreamExt as _; let mut st = Box::pin(b.claims().select(sel).perform(op).await?); let mut o = vec![]; while let Some(x) = st.next().await { o.push(format!("{:?}", x.map(|f| f.standing().map(|(e, h)| (format!("{e:?}"), h[0]))))); } o };
          if the.ends_with("source") || the.ends_with("derives") { println!("RD {seed}/{program} {name} rule {} {the} {}", r.k, rows.join(";").chars().take(400).collect::<String>()); } } } }
      wrong += 1; println!("RV {seed}/{program} WRONG n={n}\n  rules {:?}\n  log {log:?}\n  {}", pool.iter().map(|r| format!("{}: {}{} as {:?} <- {:?} need {:?} also {:?}", r.k, if r.gives.is_some() { "n" } else { "r" }, r.gives.unwrap_or(r.head), r.under, r.from, r.need, r.also)).collect::<Vec<_>>(), bad.iter().take(8).cloned().collect::<Vec<_>>().join("\n  ")); }
  }
  println!("RV seed {seed} programs {programs} with-aside {with_aside} asides {asides} with-waiting {with_wait} landed {landed} refusals {refusals} tried {tried} refused-as-left-out {new_refusal} of-which-one-head-only {half} refused-though-all-would-answer {sound} split {split} rewrote {rewrote} WRONG {wrong}");
  Ok(())
}

/// Two replicas hold what an earlier release stored, in unlike orders; each upgrades alone, before or after it pulls.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn upgraded() -> Result<()> {
  let (op, peer) = test_session_with_peer().await; let mut wrong = 0; let mut sides = BTreeSet::new();
  for program in 0..24 { let mut g = Rng(program); let repo = test_repo(&op, &peer).await; let Program { i1, i2, r, t, r2 } = Program::new(Order::Written)?; let rules = [&i1, &i2, &r, &t, &r2];
    let one = seeded(&repo, &op, "one").await?; let two = repo.branch("two").open().perform(&op).await?; pull(&two, &one, &op).await?;
    let mut order: Vec<usize> = (0..5).collect(); for i in (1..5).rev() { order.swap(i, g.below(i + 1)); }
    let mut n = 0; for k in order { let to = if g.below(2) == 0 { &one } else { &two }; if g.below(3) == 0 { plant(to, &op, &[rules[k]]).await?; } else { n += 1; super::caused::stored_earlier(&repo, to, &op, &format!("scratch{n}"), &[rules[k]]).await?; } if g.below(3) == 0 { pull(&one, &two, &op).await?; } }
    if g.below(2) == 0 { pull(&two, &one, &op).await?; } one.upgrade_rules().perform(&op).await?; if g.below(2) == 0 { pull(&two, &one, &op).await?; } two.upgrade_rules().perform(&op).await?;
    for _ in 0..3 { pull(&one, &two, &op).await?; pull(&two, &one, &op).await?; } one.upgrade_rules().perform(&op).await?; for _ in 0..3 { pull(&two, &one, &op).await?; pull(&one, &two, &op).await?; }
    let mut seen = vec![]; for b in [&one, &two] { seen.push((set_aside(b, &op).await?, read(b, &op, "x/v", None).await?, read(b, &op, "y/w", None).await?)); }
    sides.insert(format!("{:?}", seen[0].0.0)); if seen[0] != seen[1] || seen[0].0.0.is_empty() { wrong += 1; println!("UP {program} WRONG {seen:?}"); } }
  println!("UP wrong {wrong} of 24, {} different sets", sides.len()); Ok(()) }

/// A need read as `t`, given by rules of types `gs`, installed in the same edition by another replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn needed() -> Result<()> {
  let (op, peer) = test_session_with_peer().await;
  for (name, t, gs) in [("untyped<-int", None, vec![1]), ("int<-int", Some(1), vec![1]), ("text<-int", Some(0), vec![1]), ("int<-text", Some(1), vec![0]), ("int<-int,text", Some(1), vec![1, 0]), ("untyped<-int,text", None, vec![1, 0])] { for later in [false, true] { for alone in [false, true] {
    let (mut wrong, mut giver_later, mut apart) = (0, 0, 0);
    for _ in 0..16 { let repo = test_repo(&op, &peer).await;
      let mut pool = vec![R::new(0, 0, Some(0), vec![(0, None)], Some((0, t)), None)?, R::new(1, 0, Some(1), vec![(0, Some(1))], None, None)?]; for (i, g) in gs.iter().enumerate() { pool.push(R::new(2 + i, 0, Some(*g), vec![], None, Some(0))?); } if !alone { pool.push(R::new(9, 1, None, vec![(1, None)], None, None)?); }
      let b0 = repo.branch("b0").open().perform(&op).await?; facts(&b0, &op, 2, &pool).await?; let mut bs = vec![]; for i in 0..1 + gs.len() { let b = repo.branch(format!("x{i}").as_str()).open().perform(&op).await?; pull(&b, &b0, &op).await?; bs.push(b); }
      let mut held = BTreeMap::new(); plant(&bs[0], &op, &[&pool[0].rule, &pool[1].rule]).await?; held.insert(0, key(&bs[0])); held.insert(1, key(&bs[0]));
      for i in 0..gs.len() { if later { for z in 0..i + 1 { bs[1 + i].transaction().assert(the!("w/z").of("id:w".parse::<Entity>()?).is(z as i64)).commit().publish().perform(&op).await?; } } plant(&bs[1 + i], &op, &[&pool[2 + i].rule]).await?; held.insert(2 + i, key(&bs[1 + i])); }
      for i in 1..bs.len() { pull(&bs[0], &bs[i], &op).await?; }
      let pool2: Vec<R> = pool.iter().cloned().collect(); let (aside, _) = oracle(2, &pool2, &held); giver_later += usize::from(held[&2] > held[&0]);
      let (listed, _) = set_aside(&bs[0], &op).await?; let listed: BTreeSet<usize> = pool.iter().filter(|r| listed.contains(&r.rule.this())).map(|r| r.k).collect();
      let answers = marks(&read(&bs[0], &op, "r/a0", None).await?, &pool, 0); let typed: BTreeSet<usize> = [0usize, 1].into_iter().filter(|k| !answers.contains(k)).collect();
      if listed != aside && wrong == 0 { println!("NX {name} listed {listed:?} oracle {aside:?} ids {:?} standings {:?}", pool.iter().map(|r| r.rule.this().to_string()).collect::<Vec<_>>(), { let mut out = vec![]; for r in &pool { use futures_util::StreamExt as _; let sel = dialog_corpus::Selector::new().the("dialog.rule/derives".parse::<dialog_corpus::Relation>()?).of(r.rule.this()); let mut st = Box::pin(bs[0].claims().select(sel).perform(&op).await?); while let Some(x) = st.next().await { let x = x?; out.push(format!("{} {:?}", r.k, x.standing().map(|(e, h)| (e, h[0])))); } } out }); } wrong += usize::from(listed != aside); apart += usize::from(listed != typed); }
    println!("ND {name} later={later} alone={alone}: listing differs from oracle {wrong}/16, read differs from listing {apart}/16, giver later {giver_later}/16"); } } }
  Ok(()) }

/// The giver is installed first, then the needing rule and its rival in one commit, for rivals of many identities.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn tied() -> Result<()> {
  let (op, peer) = test_session_with_peer().await;
  for t in [None, Some(0), Some(1), Some(2)] { for g in [0, 1] { let (mut wrong, mut zero_first, mut said) = (0, 0, String::new());
    for i in 0..10 { let repo = test_repo(&op, &peer).await;
      let pool = vec![R::new(0, 0, Some(0), vec![(0, None)], Some((0, t)), None)?, R::new(10 + i, 0, Some(1), vec![(0, Some(1))], None, None)?, R::new(2, 0, Some(g), vec![], None, Some(0))?];
      let b0 = repo.branch("b0").open().perform(&op).await?; facts(&b0, &op, 1, &pool).await?; plant(&b0, &op, &[&pool[2].rule]).await?; plant(&b0, &op, &[&pool[0].rule, &pool[1].rule]).await?;
      let first = pool[0].rule.this() < pool[1].rule.this(); zero_first += usize::from(first);
      let (listed, _) = set_aside(&b0, &op).await?; let expect = if first { pool[1].rule.this() } else { pool[0].rule.this() };
      if listed != vec![expect.clone()] { wrong += 1; said = format!("listed {:?} expect {expect} ids {:?}", listed.iter().map(|e| e.to_string()).collect::<Vec<_>>(), pool.iter().map(|r| r.rule.this().to_string()).collect::<Vec<_>>()); } }
    for r in [R::new(0, 0, Some(0), vec![(0, None)], Some((0, t)), None)?] { println!("ID need {t:?} stored {} heads {:?}", r.rule.this(), r.rule.heads()?.iter().map(|h| h.rule.this().to_string()).collect::<Vec<_>>()); }
    println!("TD need as {t:?} given as {g}: wrong {wrong}/10, needing rule first by identity {zero_first}/10 {said}"); } }
  Ok(()) }

async fn rows_of<S: PeerSpace>(b: &Branch, op: &Peer<S, Session>, pool: &[R]) -> Result<String> { use futures_util::StreamExt as _; let mut out = String::new(); for r in pool { let sel = dialog_corpus::Selector::new().the("dialog.rule/derives".parse::<dialog_corpus::Relation>()?).of(r.rule.this()); let mut st = Box::pin(b.claims().select(sel).perform(op).await?); while let Some(x) = st.next().await { let x = x?; out += &format!("{}@{:?} ", r.k, x.standing().map(|(e, h)| (u64::from_be_bytes(e.key_bytes()[..8].try_into().unwrap()), h[0]))); } } Ok(out) }

fn inducing(to: &str, u: &str, from: &str, t: &str) -> Result<dialog_query::InductiveRule> { let mut body = json!({"induce":{"assert":[{"attribute":{"the":to,"as":u,"cardinality":"many"},"of":v("this"),"is":v("v")}]},"when":[reads("go/never", None, json!({"?":{}})), reads(from, Some(t), json!({"?":{}})), reads("m/k0", Some(u), v("v"))]}); clean(&mut body); Ok(serde_json::from_value::<InduceDescriptor>(body)?.compile()?) }
async fn rows_key<S: PeerSpace>(b: &Branch, op: &Peer<S, Session>, pool: &[R]) -> Result<(BTreeMap<usize, Key>, BTreeMap<(usize, usize), Key>)> { use futures_util::StreamExt as _; let mut m: BTreeMap<usize, Key> = BTreeMap::new(); let mut w = BTreeMap::new(); for r in pool { let sel = dialog_corpus::Selector::new().the("dialog.rule/derives".parse::<dialog_corpus::Relation>()?).of(r.rule.this()); let mut st = Box::pin(b.claims().select(sel).perform(op).await?); while let Some(x) = st.next().await { let x = x?; if let Some((e, h)) = x.standing() { let at: Key = (u64::from_be_bytes(e.key_bytes()[..8].try_into().unwrap()), h); let old = m.entry(r.k).or_insert(at); *old = (*old).max(at); let is = format!("{:?}", x.value()?); for (c, _) in r.concludes() { if is.contains(&format!("on:r/a{c}")) { w.insert((r.k, c), at); } } } } } Ok((m, w)) }

/// Off any cycle two types answer; a peer's rule closes a loop over them and is set aside. A third type: refused or not?
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn peer_closes() -> Result<()> {
  let (op, peer) = test_session_with_peer().await; let repo = test_repo(&op, &peer).await;
  let pool = vec![R::new(0, 0, Some(0), vec![], None, None)?, R::new(1, 0, Some(1), vec![], None, None)?, R::new(2, 0, None, vec![(0, None)], None, None)?, R::new(3, 0, Some(2), vec![], None, None)?, R::new(4, 1, None, vec![], None, None)?];
  for closing in [false, true] { for own_first in [false, true] { let b = repo.branch(format!("c{closing}{own_first}").as_str()).open().perform(&op).await?; facts(&b, &op, 2, &pool).await?;
    println!("PC two types saved: {:?}", install(&b, &op, &[&pool[0].rule, &pool[1].rule]).await.is_ok());
    if own_first { println!("PC third type saved before the peer's: {:?}", install(&b, &op, &[&pool[3].rule]).await.is_ok()); }
    if closing { plant(&b, &op, &[&pool[2].rule]).await?; }
    let out: Vec<_> = { let l = set_aside(&b, &op).await?.0; pool.iter().filter(|r| l.contains(&r.rule.this())).map(|r| r.k).collect() };
    let saved = install(&b, &op, &[&pool[3].rule]).await; let as_peer = repo.branch(format!("d{closing}{own_first}").as_str()).open().perform(&op).await?; pull(&as_peer, &b, &op).await?; plant(&as_peer, &op, &[&pool[3].rule]).await?;
    println!("PC peer closes loop {closing}, own first {own_first}: aside {out:?}; saving the third type: {}; brought by a peer instead: answers {:?} aside {:?}", match &saved { Ok(()) => "accepted".to_string(), Err(e) => format!("{e}") }, marks(&read(&as_peer, &op, "r/a0", None).await?, &pool, 0), { let l = set_aside(&as_peer, &op).await?.0; pool.iter().filter(|r| l.contains(&r.rule.this())).map(|r| r.k).collect::<Vec<_>>() }); } }
  // One head of two left out.
  let pool = vec![R::new(0, 0, Some(1), vec![(0, Some(1))], None, None)?, R::new(1, 0, Some(0), vec![], None, None)?, R::two(2, 0, Some(0), vec![], None, None, Some((1, Some(0))))?];
  let b = repo.branch("half").open().perform(&op).await?; facts(&b, &op, 2, &pool).await?; install(&b, &op, &[&pool[0].rule]).await?; plant(&b, &op, &[&pool[1].rule]).await?; let saved = install(&b, &op, &[&pool[2].rule]).await; let c = repo.branch("half-peer").open().perform(&op).await?; pull(&c, &b, &op).await?; plant(&c, &op, &[&pool[2].rule]).await?;
  println!("PC two heads: saved {:?}; brought by a peer: r/a0 {:?} r/a1 {:?}", saved.map_err(|e| e.to_string()), marks(&read(&c, &op, "r/a0", None).await?, &pool, 0), marks(&read(&c, &op, "r/a1", None).await?, &pool, 1));
  Ok(()) }

/// Two stores and an upstream between them, with inductive rules beside.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn stores() -> Result<()> {
  let env = |k: &str, d: usize| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d); let (seed, programs) = (env("SEED", 1), env("PROGRAMS", 30)); let (mut wrong, mut asides, mut both, mut inductive, mut early) = (0, 0, 0, 0, 0);
  for program in 0..programs { let mut g = Rng((seed * 100_000 + program) as u64); let (owner, op) = test_session_with_peer().await; let shared = super::remote::Shared::new(&owner, &op).await?;
    let n = 2 + g.below(2); let mut pool: Vec<R> = vec![]; let mut ids = BTreeSet::new(); let size = 5 + g.below(4);
    while pool.len() < size { let k = pool.len(); let ty = |g: &mut Rng| match g.below(6) { 0 | 1 => Some(0), 2 | 3 => Some(1), 4 => Some(2), _ => None }; let r = if g.below(7) == 0 { R::new(k, 0, ty(&mut g), vec![], None, Some(g.below(2)))? } else { let from = (0..1 + g.below(2)).map(|_| (g.below(n), ty(&mut g))).collect(); let need = (g.below(5) == 0).then(|| (g.below(2), ty(&mut g))); let (h, u) = (g.below(n), ty(&mut g)); let also = (g.below(4) == 0).then(|| ((h + 1 + g.below(n - 1)) % n, u)); R::two(k, h, u, from, need, None, also)? }; if ids.insert(r.rule.this()) { pool.push(r); } }
    facts(&shared.main, &owner, n, &pool).await?; let outers = (0..n).map(|i| outer(n, i)).collect::<Result<Vec<_>>>()?; plant(&shared.main, &owner, &outers.iter().collect::<Vec<_>>()).await?; shared.main.push().perform(&owner).await?;
    let (s1, p1) = test_session_with_peer().await; let (s2, p2) = test_session_with_peer().await; let one = shared.replica(&owner, &s1, &p1).await?; let two = shared.replica(&owner, &s2, &p2).await?; one.pull(Download::MinimalRanges).perform(&s1).await?; two.pull(Download::MinimalRanges).perform(&s2).await?;
    let mut log = vec![]; let mut wrote = [BTreeSet::new(), BTreeSet::new()];
    for _ in 0..5 + g.below(6) { let z = g.below(2); let (b, op) = if z == 0 { (&one, &s1) } else { (&two, &s2) };
      match g.below(8) { 0..=3 => { let k = g.below(pool.len()); let planted = g.below(2) == 0; if planted { plant(b, op, &[&pool[k].rule]).await?; } else if install(b, op, &[&pool[k].rule]).await.is_err() { log.push(format!("refused {z} {k}")); continue; } wrote[z].insert(k); log.push(format!("put {z} {k}")); }
        4 | 5 => { let i = inducing(&format!("r/a{}", g.below(n)), T[g.below(3)], &format!("r/a{}", g.below(n)), T[g.below(3)])?; let mut ch = Changes::new(); i.clone().assert(&mut ch); if g.below(2) == 0 { arrive(b, op, ch).await?; } else { b.transaction().assert(i).commit().publish().perform(op).await?; } inductive += 1; log.push(format!("induce {z}")); }
        6 => { b.pull(Download::MinimalRanges).perform(op).await?; log.push(format!("pull {z}")); }
        _ => { b.pull(Download::MinimalRanges).perform(op).await?; b.push().perform(op).await?; log.push(format!("push {z}")); } } }
    let mut apart = true; for round in 0..4 { for z in [0, 1] { let (b, op) = if z == 0 { (&one, &s1) } else { (&two, &s2) }; b.pull(Download::MinimalRanges).perform(op).await?; b.push().perform(op).await?; } one.pull(Download::MinimalRanges).perform(&s1).await?;
      let (a, _) = set_aside(&one, &s1).await?; let (c, _) = set_aside(&two, &s2).await?; let same = a == c && rows_of(&one, &s1, &pool).await? == rows_of(&two, &s2, &pool).await?; if round == 0 { early += usize::from(!same); } apart = !same; }
    both += usize::from(wrote[0].intersection(&wrote[1]).count() > 0);
    let mut bad = vec![]; if apart { bad.push("the two differ after 4 rounds".to_string()); }
    for (name, b, op) in [("one", &one, &s1), ("two", &two, &s2)] { let (m, w) = rows_key(b, op, &pool).await?; let (out, waiting) = by_head(n, &pool, &m, &w); if name == "one" { asides += out.len(); }
      let lost: Vec<_> = wrote[0].union(&wrote[1]).filter(|k| !m.contains_key(k)).collect(); if !lost.is_empty() { bad.push(format!("{name} lost {lost:?}")); }
      let l = set_aside(b, op).await?.0; let listed: BTreeSet<usize> = pool.iter().filter(|r| l.contains(&r.rule.this())).map(|r| r.k).collect(); let expect: BTreeSet<usize> = out.iter().map(|(k, _)| *k).collect(); if listed != expect { bad.push(format!("{name} listed {listed:?} oracle {expect:?}")); }
      for i in 0..n { let rows = read(b, op, &format!("r/a{i}"), None).await?; let want: BTreeSet<usize> = m.keys().copied().filter(|k| pool[*k].gives.is_none() && pool[*k].concludes().iter().any(|(h, _)| *h == i) && !out.contains(&(*k, i)) && !waiting.contains(k)).collect(); let got = marks(&rows, &pool, i); if got != want { bad.push(format!("{name} r/a{i} {got:?} oracle {want:?}")); } if read(b, op, &format!("z/o{i}"), None).await? != rows { bad.push(format!("{name} wide read of {i} differs")); } } }
    if !bad.is_empty() { wrong += 1; println!("ST {seed}/{program} WRONG\n  log {log:?}\n  {}", bad.join("\n  ")); } }
  println!("ST seed {seed} programs {programs} asides {asides} rule-written-on-both {both} inductive {inductive} differ-after-one-round {early} WRONG {wrong}"); Ok(()) }

/// A save against what the change promises of it, with rules waiting and rules testing for absence.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn saves() -> Result<()> {
  let env = |k: &str, d: usize| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d); let (seed, programs, nots, heads) = (env("SEED", 1), env("PROGRAMS", 60), env("NOT", 0), env("HEADS", 0));
  let (op, peer) = test_session_with_peer().await; let mut c: BTreeMap<&str, usize> = BTreeMap::new(); let mut said = 0;
  for program in 0..programs { let mut g = Rng((seed * 100_000 + program) as u64); let repo = test_repo(&op, &peer).await; let n = 1 + g.below(3); let mut pool: Vec<R> = vec![]; let mut ids = BTreeSet::new(); let mut texts = vec![]; let size = 6 + g.below(4);
    while pool.len() < size { let k = pool.len(); let ty = |g: &mut Rng| match g.below(6) { 0 | 1 => Some(0), 2 | 3 => Some(1), 4 => Some(2), _ => None }; let mut not = None;
      let r = if g.below(5) == 0 { R::new(k, 0, ty(&mut g), vec![], None, Some(g.below(2)))? } else { let from = (0..g.below(3)).map(|_| (g.below(n), ty(&mut g))).collect(); let need = (g.below(3) == 0).then(|| (g.below(2), None)); let (h, u) = (g.below(n), ty(&mut g)); let also = (heads > 0 && n > 1 && g.below(4) == 0).then(|| ((h + 1 + g.below(n - 1)) % n, u)); if nots > 0 && g.below(3) == 0 { not = Some(g.below(n)).filter(|x| *x != h && also.is_none_or(|(a, _)| a != *x)); } NOT.with(|x| x.set(not)); R::two(k, h, u, from, need, None, also)? };
      if ids.insert(r.rule.this()) { texts.push(format!("{k}: {}{} as {:?} <- {:?} need {:?} not {not:?} also {:?}", if r.gives.is_some() { "n" } else { "r" }, r.gives.unwrap_or(r.head), r.under, r.from, r.need, r.also)); pool.push(r); } }
    let b = repo.branch("b").open().perform(&op).await?; facts(&b, &op, n, &pool).await?; let mut held = BTreeSet::new(); let mut hist = vec![];
    for _ in 0..2 + g.below(5) { let k = g.below(pool.len()); if held.insert(k) { hist.push(k); plant(&b, &op, &[&pool[k].rule]).await?; } }
    let named = |list: &[Entity]| -> BTreeSet<usize> { pool.iter().filter(|r| list.contains(&r.rule.this())).map(|r| r.k).collect() };
    let typed = |errors: &[(Entity, String)]| -> BTreeSet<usize> { named(&errors.iter().filter(|(_, e)| e.starts_with("typed-recursion")).map(|(r, _)| r.clone()).collect::<Vec<_>>()) };
    let (_, before) = set_aside(&b, &op).await?; let idle: BTreeSet<usize> = named(&before.iter().map(|(r, _)| r.clone()).collect::<Vec<_>>()).into_iter().filter(|k| pool[*k].also.is_none()).collect(); let was = typed(&before);
    for trial in 0..4 { let left: Vec<usize> = (0..pool.len()).filter(|k| !held.contains(k)).collect(); if left.is_empty() { break; } let ks: BTreeSet<usize> = (0..1 + g.below(2)).map(|_| left[g.below(left.len())]).collect(); let write: Vec<&DeductiveRule> = ks.iter().map(|k| &pool[*k].rule).collect();
      let copy = async |name: &str| -> Result<Branch> { let x = repo.branch(format!("{name}{trial}").as_str()).open().perform(&op).await?; pull(&x, &b, &op).await?; Ok(x) };
      let s = copy("s").await?; let p = copy("p").await?; plant(&p, &op, &write).await?; let errors_then = set_aside(&p, &op).await?.1; let then = typed(&errors_then); let worse: BTreeSet<usize> = then.iter().copied().filter(|k| ks.contains(k) || !(was.contains(k) || idle.contains(k))).collect(); let woken = then.iter().any(|k| idle.contains(k) && !was.contains(k));
      let mut bad: Vec<String> = vec![]; *c.entry("tried").or_default() += 1; let head = s.revision(); let got = install(&s, &op, &write).await;
      // Laid over a read of each relation.
      let mut laid_refused = false; let laid = async |b: &Branch, i: usize| -> Result<(BTreeSet<usize>, BTreeSet<usize>)> { let mut q = b.query().with(write[0]); for w in &write[1..] { q = q.with(*w); } let rows = q.select(query(&format!("r/a{i}"), None, None)?).perform(&op).try_vec().await?; let aside = q.select(query("dialog.rule/quarantined", Some("entity:"), None)?).perform(&op).try_vec().await?; let aside: Vec<Entity> = aside.iter().map(|r| r.get::<Entity>("this")).collect::<Result<_, _>>()?; Ok((marks(&spelled(&rows)?, &pool, i), named(&aside))) };
      let as_peer = named(&set_aside(&p, &op).await?.0);
      for i in 0..n { match laid(&b, i).await { Err(e) => { laid_refused = true; bad.push(format!("laid over r{i} fails: {e:#}")); } Ok((got, aside)) => { let want = marks(&read(&p, &op, &format!("r/a{i}"), None).await?, &pool, i); if got != want { bad.push(format!("laid over r{i} answers {got:?}, a peer's just arrived {want:?}")); } if aside != as_peer { bad.push(format!("laid lists {aside:?} as set aside, a peer's {as_peer:?}")); } } } }
      *c.entry("laid refused").or_default() += usize::from(laid_refused);
      match &got { Ok(()) => { if !worse.is_empty() { bad.push(format!("accepted, and reads leave out {worse:?}")); }  }
        Err(CommitError::InvalidRule { reason: RuleError::TypedRecursion { beside, .. }, rule }) => { *c.entry("refused").or_default() += 1; if s.revision() != head { bad.push("wrote".into()); } if !named(&[rule.clone()]).is_subset(&ks) { bad.push(format!("names {:?}", named(&[rule.clone()]))); }
          let by = named(beside); if by.len() != beside.len() { bad.push("beside names an unknown rule".into()); }
          if !by.is_empty() { *c.entry("with beside").or_default() += 1; if by.len() > 1 { *c.entry("beside several").or_default() += 1; } let old: Vec<&DeductiveRule> = by.iter().map(|k| &pool[*k].rule).collect();
            if !by.is_subset(&named(&before.iter().map(|(r, _)| r.clone()).collect::<Vec<_>>())) { let mut a = vec![]; for i in 0..n { a.push(marks(&read(&b, &op, &format!("r/a{i}"), None).await?, &pool, i)); } bad.push(format!("beside {by:?} names one that answers, idle {idle:?}, before the save the relations are answered by {a:?}")); }
            let one = replace_in(&s, &op, &old, &write).await; if let Err(e) = one { bad.push(format!("beside {by:?} retracted in the same commit, still refused: {e}")); }
            let t = copy("t").await?; replace_in(&t, &op, &old, &[]).await?; if let Err(e) = install(&t, &op, &write).await { bad.push(format!("beside {by:?} retracted before, still refused: {e}")); }
            if by.len() > 1 { for k in &by { let t = copy(&format!("m{k}-")).await?; replace_in(&t, &op, &by.iter().filter(|x| *x != k).map(|k| &pool[*k].rule).collect::<Vec<_>>(), &[]).await?; if install(&t, &op, &write).await.is_ok() { bad.push(format!("beside {by:?} is not the least: {k} may stay")); } } }
          } else { let t = copy("t").await?; let old: Vec<&DeductiveRule> = idle.iter().map(|k| &pool[*k].rule).collect(); if !old.is_empty() { *c.entry("empty beside, idle held").or_default() += 1; replace_in(&t, &op, &old, &[]).await?; if install(&t, &op, &write).await.is_ok() { bad.push(format!("beside is empty, and it lands with the idle {idle:?} retracted")); } }
            if worse.is_empty() && !errors_then.iter().any(|(e, m)| m.starts_with("cycle") && ks.iter().any(|k| pool[*k].rule.this() == *e)) { bad.push(format!("refused, beside empty, and every rule answers as a peer's (woken {woken})")); } } }
        Err(e) => bad.push(format!("another error {e}")) }
      // A peer's rule arriving under a standing laid rule: the poll answers what a select does, and neither fails.
      { let left: Vec<usize> = left.iter().copied().filter(|k| !ks.contains(k)).collect(); if !left.is_empty() { let k = left[g.below(left.len())]; let l = copy("l").await?; let mut subs = vec![]; for i in 0..n { let mut sub = l.subscribe(query(&format!("r/a{i}"), None, None)?).with(write[0].clone()); for w in &write[1..] { sub = sub.with((*w).clone()); } if let Err(e) = sub.poll(&op).await { bad.push(format!("first poll fails: {e}")); } subs.push(sub); } plant(&l, &op, &[&pool[k].rule]).await?;
        for (i, sub) in subs.iter_mut().enumerate() { *c.entry("standing").or_default() += 1; if let Err(e) = sub.poll(&op).await { bad.push(format!("rule {k} arrives, the poll fails: {e}")); continue; } let polled = marks(&spelled(sub.results())?, &pool, i); let selected = laid(&l, i).await?.0; if polled != selected { bad.push(format!("rule {k} arrives, the poll of r{i} answers {polled:?}, a select {selected:?}")); } } } }
      if !bad.is_empty() { *c.entry("WRONG").or_default() += 1; said += 1; if said < 9 { println!("SV {seed}/{program}.{trial} write {ks:?} over {hist:?} idle {idle:?} errors before {:?} errors as a peer's {:?}\n  {}\n  rules {}", short(&pool, &before), short(&pool, &errors_then), bad.join("\n  "), texts.join("\n        ")); } } } }
  println!("SV seed {seed} programs {programs} {c:?}"); Ok(()) }
async fn replace_in<S: PeerSpace>(b: &Branch, op: &Peer<S, Session>, old: &[&DeductiveRule], new: &[&DeductiveRule]) -> Result<(), CommitError> { super::caused::replace(b, op, old, new).await }

fn short(pool: &[R], errors: &[(Entity, String)]) -> Vec<String> { pool.iter().flat_map(|r| errors.iter().filter(|(e, _)| *e == r.rule.this()).map(|(_, m)| format!("{}: {}", r.k, m.split(':').next().unwrap()))).collect() }
/// Does `beside` name a rule that answers?
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn beside_answers() -> Result<()> {
  let (op, peer) = test_session_with_peer().await; let repo = test_repo(&op, &peer).await;
  let p = |k, h, u, f: Vec<(usize, Option<usize>)>| R::new(k, h, u, f, None, None);
  let cases = vec![
    ("held r1 <- r2 as float; saved r2 as integer <- r1", vec![p(7, 1, None, vec![(2, Some(2))])?], vec![p(4, 2, Some(1), vec![(1, None)])?]),
    ("the same, and a set-aside loop of r2 held", vec![p(7, 1, None, vec![(2, Some(2))])?, p(1, 2, Some(1), vec![(2, Some(0))])?], vec![p(4, 2, Some(1), vec![(1, None)])?]),
    ("the same, the save typing r1 as text", vec![p(7, 1, None, vec![(2, Some(2))])?, p(1, 2, Some(1), vec![(2, Some(1))])?], vec![p(4, 2, Some(1), vec![(1, Some(0)), (2, Some(1))])?]),
    ("held r1 <- r2 as float; saved r2 as integer <- r1 as text", vec![p(7, 1, None, vec![(2, Some(2))])?], vec![p(4, 2, Some(1), vec![(1, Some(0))])?]),
    ("held r1 as float <- r2; saved r2 <- r1 as integer", vec![p(7, 1, Some(2), vec![(2, None)])?], vec![p(4, 2, None, vec![(1, Some(1))])?]),
    ("held r1 <- r2, r2 as float <- r0; saved r2 as integer <- r1", vec![p(7, 1, None, vec![(2, None)])?, p(6, 2, Some(2), vec![(0, None)])?], vec![p(4, 2, Some(1), vec![(1, None)])?]),
    ("held r1 <- r2, r0 as float <- r1; saved r2 <- r0 as integer", vec![p(7, 1, None, vec![(2, None)])?, p(6, 0, Some(2), vec![(1, None)])?], vec![p(4, 2, None, vec![(0, Some(1))])?]),
  ];
  for (i, (name, held, saved)) in cases.iter().enumerate() { let b = repo.branch(format!("q{i}").as_str()).open().perform(&op).await?; let pool: Vec<R> = held.iter().chain(saved).cloned().collect(); facts(&b, &op, 3, &pool).await?;
    for h in held { plant(&b, &op, &[&h.rule]).await?; } let errors = set_aside(&b, &op).await?.1; let mut a = vec![]; for r in 0..3 { a.push(marks(&read(&b, &op, &format!("r/a{r}"), None).await?, &pool, r)); }
    let got = install(&b, &op, &saved.iter().map(|r| &r.rule).collect::<Vec<_>>()).await;
    println!("BA {name}: set aside before {:?}, answering before {a:?}, saved: {}", short(&pool, &errors), match &got { Ok(()) => "accepted".into(), Err(CommitError::InvalidRule { reason: RuleError::TypedRecursion { beside, .. }, .. }) => format!("refused, beside {:?}", beside.iter().map(|e| pool.iter().find(|r| r.rule.this() == *e).map(|r| r.k)).collect::<Vec<_>>()), Err(e) => format!("{e}") }); if i == 0 && let Err(e) = got { println!("BA says: {e}"); } }
  Ok(()) }

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn standing() -> Result<()> {
  let (op, peer) = test_session_with_peer().await; let repo = test_repo(&op, &peer).await;
  let pool = vec![R::new(0, 0, Some(0), vec![], None, None)?, R::new(1, 0, Some(1), vec![], None, None)?, R::new(2, 0, None, vec![(0, None)], None, None)?, R::new(3, 0, Some(1), vec![(0, Some(1))], None, None)?];
  for (name, held, arrives) in [("text held, integer laid, a peer closes the loop", vec![0], 2), ("nothing held, integer laid, a peer's integer loop", vec![], 3), ("a loop held, integer laid, a peer's text rule", vec![2], 0)] {
    let b = repo.branch(name.replace([' ', ',', '\''], "-").as_str()).open().perform(&op).await?; facts(&b, &op, 1, &pool).await?; for k in held { install(&b, &op, &[&pool[k].rule]).await?; }
    let mut sub = b.subscribe(query("r/a0", None, None)?).with(pool[1].rule.clone()); let first = sub.poll(&op).await.map(|_| ()); let before = marks(&spelled(sub.results())?, &pool, 0);
    plant(&b, &op, &[&pool[arrives].rule]).await?; let then = sub.poll(&op).await.map(|_| ()).map_err(|e| format!("{e}")); let read = b.query().with(&pool[1].rule).select(query("r/a0", None, None)?).perform(&op).try_vec().await.map(|r| r.len()).map_err(|e| format!("{e}"));
    println!("SB {name}: first poll {first:?} answered by {before:?}; after the arrival poll {then:?} answered by {:?}; a select {read:?}", marks(&spelled(sub.results())?, &pool, 0)); }
  Ok(()) }
/// A laid rule needing a relation it does not read: is it reported beside the answer and in dialog.rule/error?
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn unread() -> Result<()> { let (op, peer) = test_session_with_peer().await; let repo = test_repo(&op, &peer).await; let o = Order::Written;
  let b = repo.branch("u").open().perform(&op).await?; let e: Entity = "id:alice".parse()?; b.transaction().assert(the!("x/m").of(e.clone()).is(1i64)).assert(the!("x/f").of(e.clone()).is(2.5f64)).assert(the!("x/ok").of(e.clone()).is(true)).commit().publish().perform(&op).await?;
  let good = copy(o, "x/v", None, "x/m", None)?; let bad = copy(o, "x/v", None, "x/f", None)?.needing(vec!["q/d".to_string()])?;
  for held in [false, true] { if held { install(&b, &op, &[&good]).await?; } let q = b.query().with(&bad); for the in ["x/v", "x/m"] { let a = q.select(query(the, None, None)?).perform(&op); let rep = a.report(); let rows = spelled(&a.try_vec().await?)?; let errs = q.select(query("dialog.rule/error", None, None)?).perform(&op).try_vec().await?; let errs: Vec<String> = errs.iter().map(|r| format!("{} {}", r.get::<Entity>("this").map(|x| x == bad.this()).unwrap_or(false), format!("{r:?}").contains("eeds"))).collect(); println!("UR held {held} read {the}: {rows:?}; report {:?}; error rows naming it {errs:?}", rep.entries()); } } println!("UR bad is {}; a save of it: {:?}", bad.this(), install(&b, &op, &[&bad]).await.map(|_| ()).map_err(|e| format!("{e:#}"))); Ok(()) }
