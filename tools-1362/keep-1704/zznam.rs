#![allow(warnings)]
//! Random bodies over relations each read once, under many namings of the relations: the rows each plan reads over random facts.
//! SEED COUNT NAMINGS
use dialog_query::{Environment, Planner, Premise, Proposition};
use serde_json::{json, Value as J};
use std::collections::{BTreeMap, BTreeSet, HashMap};
struct R(u64);
impl R { fn n(&mut self, k: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; ((self.0 >> 20) % k as u64) as usize } fn mix<T>(&mut self, v: &mut Vec<T>) { for i in (1..v.len()).rev() { let j = self.n(i + 1); v.swap(i, j) } } }
fn rng(s: u64) -> R { let mut r = R(s.wrapping_mul(0x9E3779B97F4A7C15) | 1); for _ in 0..5 { r.n(2); } r }
type B = Vec<(usize, usize)>;
/// shape 0: paths from ?0 that meet; 1: a tree of paths; 2: any connected graph; 3: paths that end in a value given
fn body(r: &mut R, shape: usize) -> (B, usize) {
  let mut b = vec![]; let mut nv = 1;
  match shape {
    0 => { let k = 2 + r.n(2); let mut ends = vec![]; for _ in 0..k { let len = 1 + r.n(if k == 2 { 3 } else { 2 }); let mut at = 0; for _ in 0..len { b.push((at, nv)); at = nv; nv += 1 } ends.push(at) } let to = nv; nv += 1; for e in ends { b.push(if r.n(4) == 0 { (to, e) } else { (e, to) }) } }
    1 => { let n = 4 + r.n(3); for _ in 0..n { let at = r.n(nv); b.push(if r.n(4) == 0 { (nv, at) } else { (at, nv) }); nv += 1 } }
    _ => { let n = 3 + r.n(2); for _ in 0..n { let at = r.n(nv); b.push(if r.n(3) == 0 { (nv, at) } else { (at, nv) }); nv += 1 } for _ in 0..1 + r.n(2) { let (x, y) = (r.n(nv), r.n(nv)); if x != y { b.push((x, y)) } } }
  }
  (b, nv) }
fn main() {
  let a: Vec<usize> = std::env::args().skip(1).map(|x| x.parse().unwrap()).collect();
  for shape in 0..3 { let mut ratios = vec![]; let (mut total, mut worst_total, mut best_total, mut plans_n) = (0u64, 0u64, 0u64, 0usize); let mut out = vec![];
    for i in 0..a[1] { let mut r = rng((a[0] * 1_000_003 + shape * 100_000 + i) as u64);
      let (b, nv) = body(&mut r, shape); let n = b.len(); let card: Vec<bool> = (0..n).map(|_| r.n(3) > 0).collect(); // many
      let big = 60;
      let facts: Vec<(HashMap<usize, Vec<usize>>, HashMap<usize, Vec<usize>>)> = (0..n).map(|k| { let mut f = BTreeSet::new(); let count = [20, 60, 60, 200][r.n(4)]; let hub = r.n(2) == 0; for _ in 0..count { let x = if hub && r.n(2) == 0 { 0 } else { r.n(big) }; f.insert((x, r.n(big))); } if !card[k] { let mut m = BTreeMap::new(); for (x, y) in f { m.insert(x, y); } f = m.into_iter().collect() }
        let (mut fw, mut bw) = (HashMap::new(), HashMap::new()); for (x, y) in f { fw.entry(x).or_insert(vec![]).push(y); bw.entry(y).or_insert(vec![]).push(x) } (fw, bw) }).collect();
      let mut seen: BTreeMap<Vec<usize>, u64> = BTreeMap::new(); let mut all = vec![];
      let mut names: Vec<usize> = (0..n).collect();
      for t in 0..a[2] { if t > 0 { r.mix(&mut names) }
        let mut by: Vec<usize> = (0..n).collect(); by.sort_by_key(|k| names[*k]); let ps: Vec<Premise> = by.into_iter().map(|k| { let v = |x: usize| json!({"?": {"name": format!("v{x}")}}); Premise::Assert(serde_json::from_value::<Proposition>(json!({"assert": {"the": {"symbol:": format!("r/a{}", names[k])}, "cardinality": if card[k] { "many" } else { "one" }}, "where": {"of": v(b[k].0), "is": v(b[k].1)}})).unwrap()) }).collect();
        let mut env = Environment::new(); env.add("v0"); let plan = Planner::from(ps).plan(&env).unwrap();
        let order: Vec<usize> = plan.steps.iter().map(|s| { let t = s.as_premise().to_string(); (0..n).find(|k| t.contains(&format!("r/a{}", names[*k]))).unwrap() }).collect();
        let rows = *seen.entry(order.clone()).or_insert_with(|| { let mut at: Vec<Vec<usize>> = vec![{ let mut m = vec![usize::MAX; nv]; m[0] = 0; m }]; let mut read = 0u64;
          for k in &order { let (x, y) = b[*k]; let (fw, bw) = &facts[*k]; let mut next = vec![]; for m in &at { let mut hit = |s: usize, o: usize| { read += 1; let mut q = m.clone(); if (q[x] == usize::MAX || q[x] == s) { q[x] = s; if q[y] == usize::MAX || q[y] == o { q[y] = o; next.push(q) } } };
              if m[x] != usize::MAX { if m[y] != usize::MAX { if fw.get(&m[x]).is_some_and(|v| v.contains(&m[y])) { hit(m[x], m[y]) } else { read += 1 } } else { for o in fw.get(&m[x]).into_iter().flatten() { hit(m[x], *o) } } } else if m[y] != usize::MAX { for s in bw.get(&m[y]).into_iter().flatten() { hit(*s, m[y]) } } else { for (s, os) in fw { for o in os { hit(*s, *o) } } } }
            at = next; if at.len() > 400_000 { read = read.max(400_000); break } } read });
        all.push(rows); }
      let (lo, hi) = (*all.iter().min().unwrap(), *all.iter().max().unwrap()); total += all.iter().sum::<u64>() / a[2] as u64; worst_total += hi; best_total += lo; plans_n += seen.len(); ratios.push((hi + 20) as f64 / (lo + 20) as f64); out.push((i, all.iter().sum::<u64>() / a[2] as u64)); }
    ratios.sort_by(|a, b| a.total_cmp(b)); let c = ratios.len(); let over = |x: f64| ratios.iter().filter(|r| **r >= x).count();
    println!("shape {shape}: bodies {c} plans per body {:.2}; rows mean {total} worst {worst_total} best {best_total}; worst/best median {:.2} p90 {:.2} max {:.1}; over 2x {} over 10x {} over 100x {}", plans_n as f64 / c as f64, ratios[c / 2], ratios[c * 9 / 10], ratios[c - 1], over(2.0), over(10.0), over(100.0));
    if a.len() > 3 { for (i, t) in out { println!("B {shape} {i} {t}"); } } } }
