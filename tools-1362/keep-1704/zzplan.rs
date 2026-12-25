//! One plan for one body? Random bodies, each planned in many orders and namings.
use dialog_query::{Environment, Planner, Premise};
use serde_json::{Value as J, json};
use std::collections::{BTreeMap, BTreeSet};
/// The rows a plan reads over random facts, some of whose values many share.
fn rows(steps: &[P], scope: &BTreeSet<usize>, seed: u64) -> u64 { let mut r = R(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1); for _ in 0..5 { r.n(2); } let z = |r: &mut R| { let a = r.n(40); if r.p(50) { a } else { r.n(a + 1).min(3) } };
  let facts: Vec<BTreeSet<(usize, usize)>> = (0..6).map(|k| if CARD[k] == "one" { (0..40).map(|x| (x, z(&mut r))).collect() } else { (0..90).map(|_| (z(&mut r), z(&mut r))).collect() }).collect();
  let start: BTreeMap<usize, usize> = scope.iter().map(|v| (*v, r.n(6))).collect(); let mut at = vec![start]; let mut read = 0u64;
  for p in steps { let mut next = vec![]; let P::Read(k, x, y) = p else { return 0 }; for m in &at { let g = |v: &usize| if *v >= 900 { Some(*v - 900) } else { m.get(v).copied() }; let (a, b) = (g(x), g(y)); for (f, t) in &facts[*k] { if a.is_some_and(|a| a != *f) || b.is_some_and(|b| b != *t) { continue } read += 1; if x == y && f != t { continue } let mut m = m.clone(); if *x < 900 { m.insert(*x, *f); } if *y < 900 { m.insert(*y, *t); } next.push(m) } if read > 60_000 { return read } } at = next } read }
struct R(u64);
impl R { fn n(&mut self, k: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; ((self.0 >> 20) % k as u64) as usize } fn p(&mut self, c: usize) -> bool { self.n(100) < c } fn mix<T>(&mut self, v: &mut [T]) { for i in (1..v.len()).rev() { let j = self.n(i + 1); v.swap(i, j) } } }
const CARD: [&str; 6] = ["many", "many", "one", "one", "many", "one"];
fn t(v: usize, name: &[usize]) -> J { if v >= 900 { json!(format!("e:{}", v - 900)) } else { json!({"?": {"name": format!("v{:02}_", name[v])}}) } }
fn read(r: usize, of: J, is: J) -> J { json!({"assert": {"the": {"symbol:": format!("r/a{r}")}, "cardinality": CARD[r]}, "where": {"of": of, "is": is}}) }
#[derive(Clone, Debug)] enum P { Read(usize, usize, usize), Not(usize, usize, usize), Cmp(&'static str, usize, usize) }
fn premises(b: &[P], order: &[usize], name: &[usize]) -> Vec<Premise> {
  let mut when = vec![]; let mut not = vec![]; let mut place = vec![];
  for i in order { match &b[*i] { P::Read(r, a, c) => { place.push((false, when.len())); when.push(read(*r, t(*a, name), t(*c, name))) } P::Not(r, a, c) => { place.push((true, not.len())); not.push(read(*r, t(*a, name), t(*c, name))) } P::Cmp(o, a, c) => { place.push((false, when.len())); when.push(json!({"assert": o, "where": {"of": t(*a, name), "with": t(*c, name)}})) } } }
  let mut out = vec![];
  for (n, i) in place { if n { let Premise::Assert(p) = one(&not[i]) else { panic!() }; out.push(Premise::Unless(dialog_query::negation::Negation(p))) } else { out.push(one(&when[i])) } }
  out }
fn one(j: &J) -> Premise { Premise::Assert(serde_json::from_value(j.clone()).unwrap()) }
fn canon(text: &str, back: &BTreeMap<String, usize>, scope: &BTreeSet<usize>, seen: &mut Vec<usize>, keep: bool) -> String {
  let mut o = String::new(); let b: Vec<char> = text.chars().collect(); let mut i = 0;
  while i < b.len() { if b[i] == 'v' && i + 3 < b.len() && b[i+1].is_ascii_digit() && b[i+2].is_ascii_digit() && b[i+3] == '_' { let n: String = b[i..i+4].iter().collect(); let v = back[&n]; if keep { o += &format!("V{v}") } else { if scope.contains(&v) { o += "S" } let k = seen.iter().position(|x| *x == v).unwrap_or_else(|| { seen.push(v); seen.len() - 1 }); o += &format!("<{k}>") } i += 4 } else { o.push(b[i]); i += 1 } } o }
fn body(r: &mut R, shape: usize) -> (Vec<P>, usize, BTreeSet<usize>) {
  let rels = 1 + r.n(3); let mut b = vec![]; let mut nv;
  match shape {
    // any graph
    0 => { nv = 2 + r.n(8); let n = 2 + r.n(11); for _ in 0..n { b.push(P::Read(r.n(rels), r.n(nv), if r.p(10) { 900 + r.n(2) } else { r.n(nv) })) } }
    // a star of rays, each going on, some joined in pairs
    1 => { let k = 3 + r.n(5); let len = 1 + r.n(2); nv = 1; for _ in 0..k { let mut at = 0; for l in 0..len { b.push(if r.p(80) { P::Read(l % rels, at, nv) } else { P::Read(l % rels, nv, at) }); at = nv; nv += 1 } } for _ in 0..r.n(k) { let (x, y) = (1 + r.n(nv - 1), 1 + r.n(nv - 1)); b.push(P::Read(r.n(4), x, y)) } }
    // copies of one piece, one of them tied to something
    2 => { let k = 2 + r.n(6); let m = 1 + r.n(2); nv = 0; for _ in 0..k { for l in 0..m { b.push(P::Read(l % rels, nv + l, nv + l + 1)) } nv += m + 1 } for _ in 0..1 + r.n(3) { let (x, y) = (r.n(nv), r.n(nv)); b.push(P::Read(r.n(4), x, y)) } }
    // rings of one relation
    3 => { nv = 0; for _ in 0..1 + r.n(4) { let m = 2 + r.n(5); for l in 0..m { b.push(P::Read(0, nv + l, nv + (l + 1) % m)) } nv += m } }
    // copies alone, the scope tells them apart
    _ => { let k = 2 + r.n(6); let m = 1 + r.n(3); nv = 0; for _ in 0..k { for l in 0..m { b.push(P::Read(l % rels, nv + l, nv + l + 1)) } nv += m + 1 } }
  }
  if r.p(30) { for _ in 0..1 + r.n(2) { let (x, y) = (r.n(nv), r.n(nv)); b.push(P::Cmp(["<", "<=", ">", ">="][r.n(4)], x, y)) } }
  if r.p(30) { for _ in 0..1 + r.n(2) { let (x, y) = (r.n(nv), r.n(nv)); b.push(P::Not(r.n(4), x, y)) } }
  // only variables a read holds
  let held: BTreeSet<usize> = b.iter().flat_map(|p| match p { P::Read(_, x, y) => vec![*x, *y], _ => vec![] }).filter(|v| *v < 900).collect();
  b.retain(|p| match p { P::Read(..) => true, P::Not(_, x, y) | P::Cmp(_, x, y) => held.contains(x) && held.contains(y) });
  let mut scope = BTreeSet::new(); if r.p(if shape == 4 { 100 } else { 35 }) { for _ in 0..1 + r.n(3) { scope.insert(r.n(nv)); } }
  (b, nv, scope) }
/// Small rings with one variable bound: the distinct plans over every naming.
fn show() { for n in [3usize, 4] { let b: Vec<P> = (0..n).map(|k| P::Read(0, k, (k + 1) % n)).collect(); let mut seen: BTreeMap<String, (Vec<usize>, Vec<String>)> = BTreeMap::new();
  let mut names = vec![vec![0usize]]; for _ in 1..n { names = names.into_iter().flat_map(|p| (1..n).filter(|v| !p.contains(v)).map(|v| { let mut q = p.clone(); q.push(v); q }).collect::<Vec<_>>()).collect(); }
  for name in names { let mut env = Environment::new(); env.add("v00_"); let back: BTreeMap<String, usize> = (0..n).map(|v| (format!("v{:02}_", name[v]), v)).collect(); let order: Vec<usize> = (0..n).collect(); let plan = Planner::from(premises(&b, &order, &name)).plan(&env).unwrap();
    let steps: Vec<String> = plan.steps.iter().map(|s| format!("{} {}", s.cost(), canon(&s.as_premise().to_string(), &back, &BTreeSet::from([0]), &mut vec![], true))).collect(); seen.entry(steps.join("\n")).or_insert((name.clone(), steps)); }
  println!("ring of {n}: {} plans", seen.len()); for (name, steps) in seen.values() { println!(" names {name:?}"); for s in steps { println!("   {s}") } } } }
/// Bodies past the budget: one plan whatever the order, and what it takes to make.
fn big(seed: u64) {
  for n in [12usize, 24, 48, 96, 192, 384, 768] { for shape in 0..6 { let (mut differ, mut bodies, mut best, mut worst, mut total) = (0, 0, f64::MAX, 0f64, 0u128);
    for i in 0..6u64 { let mut r = R((seed * 7919 + i * 101 + shape as u64 * 13 + n as u64).wrapping_mul(0x9E3779B97F4A7C15) | 1); for _ in 0..5 { r.n(2); }
      let mut b = vec![]; let rels = 1 + r.n(6); let mut nv = n;
      match shape {
        0 => for _ in 0..n { b.push(P::Read(r.n(rels), r.n(n), r.n(n))) },
        1 => for k in 0..n { b.push(P::Read(r.n(rels), 0, k + 1)); nv = n + 1 },
        2 => for k in 0..n / 2 { b.push(P::Read(0, 0, k + 1)); b.push(P::Read(1, k + 1, n / 2 + k + 1)); nv = n + 1 },
        3 => for k in 0..n { b.push(P::Read(0, k, if k % 6 == 5 || k + 1 == n { k - k % 6 } else { k + 1 })) },
        4 => for k in 0..n { let (x, y) = (r.n(6), 6 + r.n(n)); b.push(P::Read(r.n(rels), x, y)); nv = n + 6 },
        _ => { for k in 0..n / 2 { b.push(P::Read(r.n(rels), 0, k + 1)); } for _ in 0..n / 4 { b.push(P::Read(r.n(rels), 1 + r.n(n / 2), 1 + r.n(n / 2))) } for _ in 0..n / 4 { b.push(P::Cmp(["<", ">="][r.n(2)], 1 + r.n(n / 2), 1 + r.n(n / 2))) } }
      }
      let mut env = Environment::new(); let name: Vec<usize> = (0..nv + 1).collect(); if i % 2 == 1 { env.add("v00_"); }
      let mut plans = BTreeSet::new(); let mut costs = BTreeSet::new();
      for o in 0..5 { let mut order: Vec<usize> = (0..b.len()).collect(); if o > 0 { r.mix(&mut order) } let ps = premises(&b, &order, &name); let at = std::time::Instant::now(); let plan = Planner::from(ps).plan(&env); let ms = at.elapsed().as_secs_f64() * 1e3; best = best.min(ms); worst = worst.max(ms);
        let Ok(plan) = plan else { plans.insert("none".to_string()); continue }; let mut t = String::new(); let mut c = 0u128; for s in &plan.steps { t += &s.as_premise().to_string(); t += ";"; c += s.cost() as u128 } plans.insert(t); costs.insert(c); if o == 0 { total += c } }
      bodies += 1; differ += (plans.len() > 1) as usize; if costs.len() > 1 { println!("  COST DIFFERS n {n} shape {shape} i {i} {costs:?}") } }
    println!("n {n} shape {shape} bodies {bodies} plan differs {differ} ms {best:.1} to {worst:.1} cost {total}"); } } }
fn main() { let a: Vec<String> = std::env::args().skip(1).collect(); if a[0] == "show" { return show() } if a[0] == "big" { return big(a[1].parse().unwrap()) } let seed: u64 = a[0].parse().unwrap(); let count: usize = a[1].parse().unwrap(); let max: usize = a.get(2).map_or(99, |m| m.parse().unwrap());
  for shape in 0..5 { let mut tally = BTreeMap::new(); 
    for i in 0..count { let mut r = R((seed * 1_000_003 + (shape * 100_000 + i) as u64).wrapping_mul(0x9E3779B97F4A7C15) | 1); for _ in 0..5 { r.n(2); }
      let (b, nv, scope) = body(&mut r, shape); if b.len() > max { continue }
      let run = |r: &mut R, reorder: bool, rename: bool| -> Option<(String, u128, String, Vec<P>)> { let mut order: Vec<usize> = (0..b.len()).collect(); if reorder { r.mix(&mut order) } let mut name: Vec<usize> = (0..99).collect(); if rename { r.mix(&mut name) }
        let mut env = Environment::new(); for v in &scope { env.add(format!("v{:02}_", name[*v]).as_str()); } let back: BTreeMap<String, usize> = (0..nv).map(|v| (format!("v{:02}_", name[v]), v)).collect();
        let plan = Planner::from(premises(&b, &order, &name)).plan(&env).ok()?; let mut seen = vec![]; let (mut c, mut k) = (String::new(), String::new()); let mut total = 0u128; let mut took = vec![];
        for s in &plan.steps { let text = s.as_premise().to_string(); total += s.cost() as u128; { let short = canon(&text, &back, &scope, &mut vec![], true); let hit = b.iter().find(|p| if let P::Read(k, x, y) = p { let v = |v: &usize| if *v >= 900 { format!("e:{}", v - 900) } else { format!("?V{v}<") }; short.contains(&format!("\"r/a{k}\"")) && short.split("of: ").nth(1).is_some_and(|r| r.starts_with(&v(x)) && r.split("is: ").nth(1).is_some_and(|r| r.starts_with(&v(y)))) } else { false }); took.push(hit.cloned().unwrap_or(P::Cmp("?", 0, 0))) } c += &format!("{} {}\n", s.cost(), canon(&text, &back, &scope, &mut seen, false)); k += &format!("{} {}; ", s.cost(), canon(&text, &back, &scope, &mut vec![], true)) } Some((c, total, k, took)) };
      let Some(first) = run(&mut r, false, false) else { *tally.entry("no plan").or_insert(0) += 1; continue }; *tally.entry("bodies").or_insert(0) += 1;
      for (what, reorder, rename) in [("order", true, false), ("names", false, true)] { let mut plans = BTreeMap::new(); plans.insert(first.0.clone(), (first.1, first.3.clone())); let mut exact = BTreeSet::new(); exact.insert(first.2.clone());
        for _ in 0..14 { let p = run(&mut r, reorder, rename).unwrap(); plans.insert(p.0, (p.1, p.3.clone())); exact.insert(p.2); }
        let costs: BTreeSet<u128> = plans.values().map(|p| p.0).collect(); let k = |s: &str| Box::leak(format!("{what}: {s}").into_boxed_str()) as &'static str;
        if plans.len() > 1 { *tally.entry(k("plan differs")).or_insert(0) += 1 } if reorder && exact.len() > 1 { *tally.entry(k("plan differs, exactly")).or_insert(0) += 1 } if costs.len() > 1 { *tally.entry(k("cost differs")).or_insert(0) += 1 }
        if plans.len() > 1 && plans.values().all(|p| p.1.iter().all(|p| matches!(p, P::Read(..)))) { *tally.entry(k("reads only, differs")).or_insert(0) += 1; let mut worst = (1.0, vec![]); for seed in 0..3 { let n: Vec<u64> = plans.values().map(|p| rows(&p.1, &scope, seed + 1)).collect(); let (lo, hi) = (*n.iter().min().unwrap(), *n.iter().max().unwrap()); let f = hi as f64 / lo.max(1) as f64; if f > worst.0 && hi > 100 { worst = (f, n) } }
          if worst.0 >= 2.0 { *tally.entry(k("rows read differ 2x")).or_insert(0) += 1 } if worst.0 >= 10.0 { *tally.entry(k("rows read differ 10x")).or_insert(0) += 1 } if worst.0 >= 2.0 && b.len() <= 6 { println!("## {what} #{i} {} premises x{:.0} rows {:?} scope {scope:?} costs {costs:?}", b.len(), worst.0, worst.1); for p in plans.values() { println!("     {}", p.1.iter().map(|p| match p { P::Read(k, x, y) => format!("(?{x} :r{k} ?{y})"), _ => "-".into() }).collect::<Vec<_>>().join(" ")) } } } } }
    println!("shape {shape} {tally:?}"); } }
